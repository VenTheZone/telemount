#[cfg(target_os = "linux")]
mod drafts;
#[cfg(feature = "offline-test")]
mod fake;
mod index;
#[cfg(target_os = "linux")]
mod mount;

/// The mount needs FUSE and systemd.
#[cfg(not(target_os = "linux"))]
mod mount {
    const ONLY_LINUX: &str = "the mount works only on Linux; use `put`, `backup` and `get` here";
    pub const SERVE: &str = "serve-mount";

    pub fn mounted() -> bool {
        false
    }
    pub fn start() -> super::Result<()> {
        Err(ONLY_LINUX.into())
    }
    pub fn stop() -> super::Result<()> {
        Err(ONLY_LINUX.into())
    }
    pub fn waiting() -> super::Result<Vec<(String, u64, &'static str)>> {
        Err(ONLY_LINUX.into())
    }
    pub async fn serve(_: &super::Client, _: &std::path::Path) -> super::Result<()> {
        Err(ONLY_LINUX.into())
    }
}

use std::fs;
use std::collections::BTreeMap;
use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use futures_util::{StreamExt, stream};
use grammers_client::media::Media;
use grammers_client::message::{InputMessage, Message};
use grammers_client::peer::Peer;
use grammers_client::{Client, InvocationError, SignInError, tl};
use grammers_mtsender::{AutoSleep, ConnectionParams, RetryContext, RetryPolicy, SenderPool};
use grammers_session::storages::SqliteSession;
use grammers_session::types::PeerRef;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncSeekExt, AsyncWriteExt, ReadBuf};

use index::{File, Index, Item, Part, Target};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const CHUNK: u64 = 512 * 1024;
const PARALLEL_CHUNKS: usize = 4;
/// Longer than one rate-limit wait (600 s). grammers can retry forever when a session is revoked.
const CHUNK_TIMEOUT: Duration = Duration::from_secs(900);

const USAGE: &str = "\
telemount: use Telegram groups as disks

  telemount login                          sign in (once)
  telemount logout                         sign out and delete the session
  telemount disks                          list disks
  telemount used                           show space used on each disk
  telemount mkdisk NAME                    create a disk (a private group)
  telemount ls DISK[:PATH]                 list a folder
  telemount mkdir DISK:PATH                create a folder
  telemount put FILE|FOLDER... DISK[:DIR]  upload
  telemount backup FOLDER... DISK[:DIR]    upload only new and changed files
  telemount mount                          show the disks as a folder and print where it is (Linux)
  telemount unmount                        stop showing them
  telemount pending                        list files in the mount that are not on Telegram yet
  telemount get DISK[:PATH] [DEST]         download
  telemount mv DISK:PATH NEW_PATH          rename or move inside the disk
  telemount rm [-y] DISK:PATH              delete

Get the API ID and hash for `login` at https://my.telegram.org
";

/// Escapes control and text-direction characters, so a remote name cannot drive the terminal or disguise itself.
fn show(text: &str) -> String {
    let hidden = |c: char| c.is_control() || matches!(c, '\u{200e}' | '\u{200f}' | '\u{202a}'..='\u{202e}' | '\u{2066}'..='\u{2069}');
    text.chars()
        .flat_map(|c| if hidden(c) { c.escape_default().collect() } else { vec![c] })
        .collect()
}

fn human(size: u64) -> String {
    let mut value = size as f64;
    for unit in ["B", "KB", "MB", "GB"] {
        if value < 1024.0 {
            return if unit == "B" { format!("{size} B") } else { format!("{value:.1} {unit}") };
        }
        value /= 1024.0;
    }
    format!("{value:.1} TB")
}

fn ask(prompt: &str) -> Result<String> {
    eprint!("{prompt}");
    let mut line = String::new();
    io::stdin().read_line(&mut line)?;
    Ok(line.trim().to_string())
}

fn print(text: &str) -> Result<()> {
    match io::stdout().write_all(text.as_bytes()) {
        Err(e) if e.kind() == io::ErrorKind::BrokenPipe => Ok(()),
        other => Ok(other?),
    }
}

struct Progress {
    label: String,
    total: u64,
    done: u64,
    started: Instant,
    shown: Option<Instant>,
}

impl Progress {
    fn new(label: &str, total: u64) -> Self {
        Self { label: show(label), total, done: 0, started: Instant::now(), shown: None }
    }

    fn add(&mut self, bytes: u64) {
        self.done += bytes;
        if self.shown.is_none_or(|t| t.elapsed() > Duration::from_millis(200)) && io::stderr().is_terminal() {
            self.shown = Some(Instant::now());
            let line = self.line(self.started.elapsed().as_secs_f64());
            if cfg!(windows) {
                // The old Windows console shows escape codes as text.
                eprint!("\r{:<78}", line.chars().take(78).collect::<String>());
            } else {
                // Line wrap is off while drawing, so a long name cannot spill onto a second line.
                eprint!("\r\x1b[K\x1b[?7l{line}\x1b[?7h");
            }
        }
    }

    fn line(&self, seconds: f64) -> String {
        let part = (self.done as f64 / self.total.max(1) as f64).min(1.0);
        let filled = (part * 20.0) as usize;
        let speed = self.done as f64 / seconds.max(0.1);
        let left = (self.total.saturating_sub(self.done) as f64 / speed.max(1.0)) as u64;
        let left = match left {
            _ if seconds < 2.0 => "?".to_string(), // too early to tell
            0..60 => format!("{left}s"),
            60..3600 => format!("{}m {:02}s", left / 60, left % 60),
            _ => format!("{}h {:02}m", left / 3600, left / 60 % 60),
        };
        format!(
            "[{}{}] {:>3.0}% of {}  {}/s  {left} left  {}",
            "#".repeat(filled),
            "-".repeat(20 - filled),
            (part * 100.0).floor(),
            human(self.total),
            human(speed as u64),
            self.label
        )
    }

    fn clear(&mut self) {
        if self.shown.take().is_some() {
            if cfg!(windows) { eprint!("\r{:78}\r", "") } else { eprint!("\r\x1b[K") }
        }
    }
}

/// Counts the bytes the uploader reads.
struct Counted<'a, R> {
    inner: R,
    progress: &'a mut Progress,
}

impl<R: AsyncRead + Unpin> AsyncRead for Counted<'_, R> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let poll = Pin::new(&mut self.inner).poll_read(cx, buf);
        let read = buf.filled().len() - before;
        self.progress.add(read as u64);
        poll
    }
}

fn data_dir() -> Result<PathBuf> {
    let base = if cfg!(windows) { "LOCALAPPDATA" } else { "XDG_DATA_HOME" };
    let base = match std::env::var_os(base).filter(|v| !v.is_empty()) {
        Some(dir) => PathBuf::from(dir),
        None => PathBuf::from(std::env::var_os("HOME").ok_or("HOME is not set")?).join(".local/share"),
    };
    let dir = base.join("telemount");
    fs::create_dir_all(&dir)?;
    // The session file gives full access to the account. On Windows only the user can read this folder anyway.
    #[cfg(unix)]
    fs::set_permissions(&dir, std::os::unix::fs::PermissionsExt::from_mode(0o700))?;
    Ok(dir)
}

struct Disk {
    name: String,
    peer: PeerRef,
    owned: bool,
}

async fn disks(client: &Client) -> Result<Vec<Disk>> {
    #[cfg(feature = "offline-test")]
    if fake::dir().is_some() {
        return Ok(offline_disks());
    }
    let mut found = Vec::new();
    let mut dialogs = client.iter_dialogs();
    while let Some(dialog) = dialogs.next().await? {
        let raw = match dialog.peer() {
            Peer::Group(group) => &group.raw,
            Peer::Channel(channel) => {
                let title = channel.title();
                if let Some(name) = disk_name(title) {
                    found.push(Disk { name, peer: dialog.peer_ref(), owned: channel.raw.creator });
                }
                continue;
            }
            _ => continue,
        };
        let (title, owned) = match raw {
            tl::enums::Chat::Chat(c) if !c.left && !c.deactivated && c.migrated_to.is_none() => (&c.title, c.creator),
            tl::enums::Chat::Channel(c) if !c.left => (&c.title, c.creator),
            _ => continue,
        };
        if let Some(name) = disk_name(title) {
            found.push(Disk { name, peer: dialog.peer_ref(), owned });
        }
    }
    Ok(found)
}

/// Fake disk for testing the mount in a virtual machine, without an account.
#[cfg(feature = "offline-test")]
fn offline_disks() -> Vec<Disk> {
    use grammers_session::types::PeerId;
    vec![Disk { name: "fake".into(), peer: PeerRef { id: PeerId::chat_unchecked(1), auth: Default::default() }, owned: true }]
}

#[cfg(all(feature = "offline-test", target_os = "linux"))]
fn offline_index() -> Index {
    let item = |id, caption: &str| Item { id, caption: caption.into(), fallback: String::new(), is_folder: false, size: if id == 4 { 1 << 30 } else { 5 }, date: String::new(), time: 1 };
    let mut items = vec![item(1, "a.txt"), item(2, "docs/b.txt"), item(3, "docs/sub/c.txt"), item(4, "big.bin")];
    items.extend((0..50_000).map(|i| item(i + 10, &format!("many/{i}.txt"))));
    Index::build(items)
}

fn disk_name(title: &str) -> Option<String> {
    let name = title.strip_prefix('|')?.strip_suffix('|')?;
    (!name.is_empty()).then(|| name.to_string())
}

/// Splits `DISK:PATH` and finds the disk.
async fn open<'a>(client: &Client, spec: &'a str) -> Result<(PeerRef, &'a str)> {
    let (disk, path) = open_disk(client, spec).await?;
    Ok((disk.peer, path))
}

async fn open_disk<'a>(client: &Client, spec: &'a str) -> Result<(Disk, &'a str)> {
    let (name, path) = spec.split_once(':').unwrap_or((spec, ""));
    let mut matches = disks(client).await?.into_iter().filter(|d| d.name == name);
    let disk = matches.next().ok_or_else(|| format!("no disk named {name:?}; see `telemount disks`"))?;
    if matches.next().is_some() {
        return Err(format!("more than one disk is named {name:?}; rename one in Telegram").into());
    }
    Ok((disk, path))
}

fn to_item(message: &Message) -> Option<Item> {
    let id = message.id();
    let media = message.media()?;
    let (name, size) = match &media {
        Media::Photo(photo) => (format!("photo_{id}.jpg"), photo.size()?),
        Media::Document(_) | Media::Sticker(_) => {
            let doc = match &media {
                Media::Document(doc) => doc,
                Media::Sticker(sticker) => &sticker.document,
                _ => unreachable!(),
            };
            let size = doc.size()?; // None when the media has expired
            let name = doc.name().map(str::to_string).unwrap_or_else(|| {
                let kind = doc.mime_type().and_then(|m| m.split_once('/')).map_or("bin", |m| m.1);
                format!("file_{id}.{kind}")
            });
            (name, size)
        }
        _ => return None,
    };
    let caption = message.text().to_string();
    Some(Item {
        id,
        is_folder: name == "FOLDER" && caption.ends_with('/'),
        caption,
        fallback: name,
        size: size as u64,
        date: message.date().to_string().chars().take(16).collect::<String>().replace('T', " "),
        time: message.date().as_second(),
    })
}

async fn read_index(client: &Client, peer: PeerRef) -> Result<Index> {
    #[cfg(feature = "offline-test")]
    if fake::dir().is_some() {
        return Ok(Index::build(fake::items(None)?));
    }
    let mut items = Vec::new();
    let mut messages = client.iter_messages(peer);
    while let Some(message) = messages.next().await? {
        items.extend(to_item(&message));
    }
    Ok(Index::build(items))
}

async fn send(client: &Client, peer: PeerRef, data: &mut (impl AsyncRead + Unpin), size: u64, name: &str, caption: &str) -> Result<i32> {
    #[cfg(feature = "offline-test")]
    if fake::dir().is_some() {
        pace().await;
        return fake::send(data, caption).await;
    }
    let file = client.upload_stream(data, size as usize, name.to_string()).await?;
    // force_file stops Telegram from converting GIFs and similar files.
    let media = tl::types::InputMediaUploadedDocument {
        nosound_video: false,
        force_file: true,
        spoiler: false,
        file: file.raw,
        thumb: None,
        mime_type: mime_guess::from_path(name).first_or_octet_stream().essence_str().to_string(),
        attributes: vec![tl::types::DocumentAttributeFilename { file_name: name.to_string() }.into()],
        stickers: None,
        ttl_seconds: None,
        video_cover: None,
        video_timestamp: None,
    };
    pace().await;
    let sent = client.send_message(peer, InputMessage::new().text(caption).media(media)).await?;
    let stored = sent.media().and_then(|m| m.size()).ok_or("sent, but Telegram did not confirm it; check with `ls`")?;
    if stored as u64 != size {
        client.delete_messages(peer, &[sent.id()]).await?;
        return Err(format!("Telegram stored {stored} of {size} bytes; did the file change?").into());
    }
    Ok(sent.id())
}

async fn make_folder(client: &Client, peer: PeerRef, path: &str) -> Result<i32> {
    // Same marker as teleDisk: a three-byte document named FOLDER.
    send(client, peer, &mut &b"abc"[..], 3, "FOLDER", &format!("{path}/")).await
}

async fn upload(client: &Client, peer: PeerRef, local: &Path, remote: &str, progress: &mut Progress) -> Result<File> {
    let mut file = tokio::fs::File::open(local).await?;
    let before = file.metadata().await?;
    let size = before.len();
    if size == 0 {
        return Err("Telegram does not accept empty files".into());
    }
    let parts = index::split(size);
    let name = remote.rsplit('/').next().unwrap();
    let name = name.strip_suffix(NEW).unwrap_or(name); // the caption changes later, the file name cannot
    let mut result = Ok(());
    let mut sent = BTreeMap::new();
    for (i, (offset, len)) in parts.iter().enumerate() {
        let (name, caption) = if parts.len() == 1 {
            (name.to_string(), remote.to_string())
        } else {
            let (part, total) = (i as u32 + 1, parts.len() as u32);
            (index::part_caption(name, part, total), index::part_caption(remote, part, total))
        };
        file.seek(io::SeekFrom::Start(*offset)).await?;
        let mut data = Counted { inner: (&mut file).take(*len), progress: &mut *progress };
        match send(client, peer, &mut data, *len, &name, &caption).await {
            Ok(id) => {
                sent.insert(i as u32 + 1, Part { id, size: *len });
            }
            Err(e) => {
                result = Err(e);
                break;
            }
        }
    }
    progress.clear();
    if result.is_ok() {
        let after = file.metadata().await?;
        if after.len() != size || after.modified()? != before.modified()? {
            result = Err("the file changed during the upload; try again".into());
        }
    }
    let total = (parts.len() > 1).then_some(parts.len() as u32);
    let sent = File { path: remote.to_string(), parts: sent, total, size, date: String::new(), time: 0 };
    if let Err(e) = result {
        // Never leave a mixed or partial copy behind: a later backup could take it for a good one.
        // After a flood error only incomplete parts are left, which nothing takes for a good copy.
        if !sent.parts.is_empty() && !is_flood(&*e) {
            delete(client, peer, &ids(&sent)).await?;
        }
        return Err(e);
    }
    Ok(sent)
}

/// Collects `(local, remote)` files and empty folders. Links and special files are skipped.
fn walk(local: &Path, remote: String, files: &mut Vec<(PathBuf, String)>, empty: &mut Vec<String>) -> Result<()> {
    if !fs::metadata(local)?.is_dir() {
        files.push((local.to_path_buf(), remote));
        return Ok(());
    }
    let mut entries = fs::read_dir(local)?.collect::<io::Result<Vec<_>>>()?;
    entries.sort_by_key(|e| e.file_name());
    if entries.is_empty() {
        empty.push(remote);
        return Ok(());
    }
    for entry in entries {
        let kind = entry.file_type()?;
        if !kind.is_dir() && !kind.is_file() {
            eprintln!("skipped link or special file: {}", show(&entry.path().to_string_lossy()));
            continue;
        }
        let name = entry.file_name();
        let name = name.to_str().ok_or_else(|| format!("name is not UTF-8: {:?}", entry.path()))?;
        walk(&entry.path(), format!("{remote}/{name}"), files, empty)?;
    }
    Ok(())
}

/// Name for the new version of a changed file, until the old version is deleted.
const NEW: &str = ".telemount-new";

/// When the file last changed, in Unix seconds.
fn changed(meta: &fs::Metadata) -> Result<i64> {
    // ctime also catches an older file moved into place, which mtime misses. A chmod costs one extra upload.
    #[cfg(unix)]
    return Ok(std::os::unix::fs::MetadataExt::ctime(meta));
    // Windows has no ctime. The creation time catches a copied older file, but not a moved one.
    #[cfg(not(unix))]
    Ok(meta.modified()?.max(meta.created()?).duration_since(std::time::UNIX_EPOCH)?.as_secs() as i64)
}

/// Uploads one file for `backup`. Returns false when the disk already has this version.
/// `skew` is how far Telegram's clock is ahead of ours, in seconds.
async fn back_up(client: &Client, peer: PeerRef, index: &Index, skew: i64, local: &Path, remote: &str, progress: &mut Progress) -> Result<bool> {
    let meta = fs::metadata(local)?;
    let temp = format!("{remote}{NEW}");
    let (mut index, mut resumed) = (index, false);
    if let Some(new) = index.file(&temp) {
        // An earlier backup stopped halfway.
        let old = index.file(remote);
        if index::resume(index, new, remote) {
            // The disk has no other whole copy, so finish the swap before anything else.
            if let Some(old) = old.filter(|_| new.complete()) {
                discard(client, peer, old).await?;
            }
            relabel(client, peer, new, remote).await?;
            resumed = true;
        } else {
            discard(client, peer, new).await?;
        }
    }
    let after_resume;
    if resumed {
        after_resume = read_index(client, peer).await?;
        index = &after_resume;
    }
    let Some(old) = index.file(remote) else {
        upload(client, peer, local, remote, progress).await?;
        return Ok(true);
    };
    // The extra second covers the rounding of both clocks.
    if old.complete() && old.size == meta.len() && changed(&meta)? + skew + 1 < old.time {
        return Ok(resumed);
    }
    index::check_new(&temp)?;
    let new = upload(client, peer, local, &temp, progress).await?;
    if !unchanged(client, peer, &[&new]).await? {
        return Err("the new version did not arrive; kept the old one".into());
    }
    discard(client, peer, old).await?;
    relabel(client, peer, &new, remote).await?;
    Ok(true)
}

/// Deletes an old version. A long backup works from an old listing, so the file can have a new name by now.
async fn discard(client: &Client, peer: PeerRef, file: &File) -> Result<()> {
    if !unchanged(client, peer, &[file]).await? {
        return Err("changed on Telegram during the backup; deleted nothing, run the backup again".into());
    }
    delete(client, peer, &ids(file)).await
}

/// How far Telegram's clock is ahead of this computer, in seconds.
async fn clock_skew(client: &Client) -> Result<i64> {
    #[cfg(feature = "offline-test")]
    if fake::dir().is_some() {
        return Ok(0);
    }
    let tl::enums::Config::Config(config) = client.invoke(&tl::functions::help::GetConfig {}).await?;
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs();
    Ok(config.date as i64 - now as i64)
}

/// Whether the messages of `files` still hold those files. Another program may have renamed or replaced them.
async fn unchanged(client: &Client, peer: PeerRef, files: &[&File]) -> Result<bool> {
    let all: Vec<i32> = files.iter().flat_map(|f| ids(f)).collect();
    let mut items = std::collections::HashMap::new();
    #[cfg(feature = "offline-test")]
    if fake::dir().is_some() {
        let found = fake::items(Some(&all))?;
        items.extend(found.into_iter().map(|i| (i.id, i)));
        return Ok(files.iter().all(|file| holds(file, &mut items)));
    }
    for ids in all.chunks(100) {
        let messages = client.get_messages_by_id(peer, ids).await?;
        items.extend(messages.iter().flatten().filter_map(to_item).map(|i| (i.id, i)));
    }
    Ok(files.iter().all(|file| holds(file, &mut items)))
}

fn holds(file: &File, items: &mut std::collections::HashMap<i32, Item>) -> bool {
    let now = Index::build(ids(file).iter().filter_map(|id| items.remove(id)).collect());
    matches!(&now.files[..], [found] if same_name(file, &found.path) && found.parts == file.parts)
}

/// True when `file` is called `path`, or `path` with the `~id` that a duplicate gets.
fn same_name(file: &File, path: &str) -> bool {
    let own = |id: &str| file.parts.values().any(|p| p.id.to_string() == id);
    let rest = file.path.strip_prefix(path);
    rest.is_some_and(|rest| rest.is_empty() || rest.starts_with('~') && rest[1..].split('~').all(own))
}

fn ids(file: &File) -> Vec<i32> {
    file.parts.values().map(|p| p.id).collect()
}

/// `update` is the `backup` command: replace changed files and skip the ones already there.
async fn put(client: &Client, sources: &[String], spec: &str, update: bool) -> Result<()> {
    let (disk, dir) = open_disk(client, spec).await?;
    // Anyone can add you to a group with a disk-like title.
    let question = format!("Disk {} belongs to someone else, who will see these files. Upload? [y/N] ", show(&disk.name));
    if !disk.owned && !ask(&question)?.eq_ignore_ascii_case("y") {
        return Err("nothing uploaded".into());
    }
    let peer = disk.peer;
    let dir = index::clean(dir).ok_or("the path must not contain `..`")?;
    let (mut files, mut empty) = (Vec::new(), Vec::new());
    for source in sources {
        let path = fs::canonicalize(source).map_err(|e| format!("{source}: {e}"))?;
        // The name comes from the argument, so a link keeps its own name.
        let name = Path::new(source).file_name().or(path.file_name()).ok_or("cannot upload `/`")?;
        let name = name.to_str().ok_or("name is not UTF-8")?;
        let remote = if dir.is_empty() { name.to_string() } else { format!("{dir}/{name}") };
        walk(&path, remote, &mut files, &mut empty)?;
    }
    let index = read_index(client, peer).await?;
    let skew = if update { clock_skew(client).await? } else { 0 };
    let mut seen = std::collections::HashSet::new();
    let (mut failed, mut same) = (0, 0);
    let sizes: Vec<u64> = files.iter().map(|f| fs::metadata(&f.0).map_or(0, |m| m.len())).collect();
    let mut progress = Progress::new("", sizes.iter().sum());
    for (i, (local, remote)) in files.iter().enumerate() {
        progress.label = format!("[{}/{}] {}", i + 1, files.len(), show(remote));
        let before = progress.done;
        let result = match index::check_new(remote) {
            Err(e) => Err(e.into()),
            Ok(()) if !seen.insert(remote) => Err("two of the folders have a file with this path; upload them separately".into()),
            Ok(()) if update => match back_up(client, peer, &index, skew, local, remote, &mut progress).await {
                Ok(false) => {
                    same += 1;
                    progress.total -= sizes[i];
                    continue;
                }
                other => other.map(drop),
            },
            Ok(()) if index.file(remote).is_some() => Err("already on the disk; `rm` it first".into()),
            Ok(()) => upload(client, peer, local, remote, &mut progress).await.map(drop),
        };
        progress.clear();
        // Keep the total right when a file failed or needed no upload.
        progress.done = before + sizes[i];
        let flood = result.as_ref().is_err_and(|e| is_flood(&**e));
        failed += report("uploaded", remote, result);
        if flood {
            return Err("Telegram limits this account now. Stopped; wait some hours, then run it again to continue".into());
        }
    }
    for remote in &empty {
        let result = match index::check_new(remote) {
            Err(e) => Err(e.into()),
            Ok(()) if index.find(&format!("{remote}/")).is_some() => continue,
            Ok(()) => make_folder(client, peer, remote).await.map(drop),
        };
        failed += report("created", remote, result);
    }
    if update {
        let sent = files.len() - same - failed.min(files.len() - same);
        eprintln!("backup: {sent} uploaded, {same} already there, {failed} failed");
    }
    finish(failed)
}

fn report(verb: &str, path: &str, result: Result<()>) -> usize {
    match result {
        Ok(()) => {
            eprintln!("{verb} {}", show(path));
            0
        }
        Err(e) => {
            eprintln!("FAILED {}: {}", show(path), show(&e.to_string()));
            1
        }
    }
}

fn finish(failed: usize) -> Result<()> {
    if failed == 0 { Ok(()) } else { Err(format!("{failed} failed").into()) }
}

async fn fetch(client: &Client, peer: PeerRef, id: i32) -> Result<Media> {
    let message = client.get_messages_by_id(peer, &[id]).await?.pop().flatten();
    Ok(message.and_then(|m| m.media()).ok_or("the message is gone")?)
}

async fn download_message(client: &Client, peer: PeerRef, id: i32, out: &mut tokio::fs::File, progress: &mut Progress) -> Result<()> {
    #[cfg(feature = "offline-test")]
    if fake::dir().is_some() {
        let data = fake::read(id)?;
        out.write_all(&data).await?;
        progress.add(data.len() as u64);
        return Ok(());
    }
    let mut media = fetch(client, peer, id).await?;
    let size = media.size().ok_or("the message has no file")? as u64;
    let total = size.div_ceil(CHUNK);
    let (mut next, mut refreshed_at) = (0, None);
    while next < total {
        // The first chunk goes alone: it may have to sign in to another data center.
        let end = if next == 0 { 1 } else { total };
        let mut chunks = stream::iter(next..end)
            .map(|n| {
                let mut download = client.iter_download(&media).chunk_size(CHUNK as i32).skip_chunks(n as i32);
                async move { tokio::time::timeout(CHUNK_TIMEOUT, download.next()).await }
            })
            .buffered(PARALLEL_CHUNKS);
        let mut expired = false;
        while let Some(chunk) = chunks.next().await {
            let data = match chunk.map_err(|_| "Telegram stopped answering")? {
                Ok(data) => data.unwrap_or_default(),
                // File references expire during long downloads.
                Err(InvocationError::Rpc(e)) if e.name.starts_with("FILE_REFERENCE") && refreshed_at != Some(next) => {
                    expired = true;
                    break;
                }
                Err(e) => return Err(e.into()),
            };
            let expected = CHUNK.min(size - next * CHUNK);
            if data.len() as u64 != expected {
                return Err(format!("got {} bytes instead of {expected}", data.len()).into());
            }
            out.write_all(&data).await?;
            progress.add(expected);
            next += 1;
        }
        drop(chunks);
        if expired {
            refreshed_at = Some(next);
            media = fetch(client, peer, id).await?;
        }
    }
    Ok(())
}

async fn download(client: &Client, peer: PeerRef, file: &File, dest: &Path) -> Result<()> {
    if !file.complete() {
        return Err("incomplete upload, parts are missing".into());
    }
    if dest.symlink_metadata().is_ok() {
        return Err(format!("{} already exists", dest.display()).into());
    }
    if let Some(parent) = dest.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut temp = dest.as_os_str().to_owned();
    temp.push(format!(".{}.tgpart", std::process::id()));
    let mut out = tokio::fs::File::create_new(&temp).await?;
    let mut progress = Progress::new(&file.path, file.size);
    let mut result = Ok(());
    for part in file.parts.values() {
        result = download_message(client, peer, part.id, &mut out, &mut progress).await;
        if result.is_err() {
            break;
        }
    }
    progress.clear();
    if result.is_ok() {
        // `flush` reports a failed background write, such as a full disk; `sync_all` alone does not.
        result = async {
            out.flush().await?;
            out.sync_all().await?;
            if dest.symlink_metadata().is_ok() {
                return Err(format!("{} appeared during the download", dest.display()).into());
            }
            Ok(())
        }
        .await;
    }
    if result.is_err() {
        let _ = fs::remove_file(&temp);
        return result;
    }
    Ok(fs::rename(&temp, dest).inspect_err(|_| drop(fs::remove_file(&temp)))?)
}

/// Where a remote path goes on this computer.
fn local(root: &Path, path: &str) -> Result<PathBuf> {
    // On Windows a name such as `C:x` would leave the download folder.
    if cfg!(windows) && !path.split('/').all(|name| name.is_empty() || index::fits_windows(name)) {
        return Err("Windows cannot store this name; rename it with `mv` first".into());
    }
    Ok(root.join(path))
}

async fn get(client: &Client, spec: &str, dest: &str) -> Result<()> {
    let (peer, path) = open(client, spec).await?;
    let index = read_index(client, peer).await?;
    let dest = Path::new(dest);
    match index.find(path).ok_or("no such file or folder")? {
        Target::File(file) => {
            let name = file.path.rsplit('/').next().unwrap();
            let dest = if dest.is_dir() { local(dest, name)? } else { dest.to_path_buf() };
            finish(report("downloaded", &file.path, download(client, peer, file, &dest).await))
        }
        Target::Folder(files, marks) => {
            let dir = index::clean(path).unwrap();
            let name = dir.rsplit('/').next().unwrap();
            // The root of a disk has no folder name, so use the disk name.
            let name = if name.is_empty() { spec.split(':').next().unwrap().replace('/', "_") } else { name.to_string() };
            if name == ".." || name == "." {
                return Err("this disk name cannot be a folder name; download its folders one by one".into());
            }
            let root = local(dest, &name)?;
            fs::create_dir_all(&root)?;
            for (mark, _) in marks {
                fs::create_dir_all(local(&root, index::under(mark, &dir).unwrap_or(""))?)?;
            }
            let mut failed = 0;
            for file in files {
                let result = match local(&root, index::under(&file.path, &dir).unwrap()) {
                    Ok(to) => download(client, peer, file, &to).await,
                    Err(e) => Err(e),
                };
                failed += report("downloaded", &file.path, result);
            }
            finish(failed)
        }
    }
}

async fn ls(client: &Client, spec: &str) -> Result<()> {
    let (peer, path) = open(client, spec).await?;
    let index = read_index(client, peer).await?;
    let mut out = String::new();
    let mut line = |file: &File| {
        let name = show(file.path.rsplit('/').next().unwrap());
        let note = match file.total {
            Some(n) if !file.complete() => format!("  [incomplete: {} of {n} parts]", file.parts.len()),
            _ => String::new(),
        };
        out += &format!("{:>10}  {:16}  {name}{note}\n", human(file.size), file.date);
    };
    match index.find(path).ok_or("no such file or folder")? {
        Target::File(file) => line(file),
        Target::Folder(..) => {
            let dir = index::clean(path).unwrap();
            let (dirs, files) = index.list(&dir);
            files.into_iter().for_each(&mut line);
            let dirs: String = dirs.iter().map(|d| format!("{:>10}  {:16}  {}/\n", "", "", show(d))).collect();
            out = dirs + &out;
        }
    }
    print(&out)
}

/// Returns the message id, which changes when the file had to be sent again.
async fn set_caption(client: &Client, peer: PeerRef, id: i32, caption: &str) -> Result<i32> {
    pace().await;
    #[cfg(feature = "offline-test")]
    if fake::dir().is_some() {
        fake::lag().await;
        return fake::caption_of(id, caption).map(|()| id);
    }
    match client.edit_message(peer, id, InputMessage::new().text(caption)).await {
        // Basic groups refuse edits after 48 hours, so send the same file again and drop the old message.
        Err(InvocationError::Rpc(e)) if e.name == "MESSAGE_EDIT_TIME_EXPIRED" => {
            let media = fetch(client, peer, id).await?;
            pace().await;
            let sent = client.send_message(peer, InputMessage::new().text(caption).copy_media(&media)).await?;
            if sent.media().is_none() {
                return Err("Telegram did not confirm the new copy; kept the old one".into());
            }
            delete(client, peer, &[id]).await?;
            Ok(sent.id())
        }
        Err(InvocationError::Rpc(e)) if e.name == "MESSAGE_NOT_MODIFIED" => Ok(id),
        other => Ok(other.map(|()| id)?),
    }
}

/// Changes the path of a file on the disk. Returns its parts, whose ids can change.
async fn relabel(client: &Client, peer: PeerRef, file: &File, to: &str) -> Result<BTreeMap<u32, Part>> {
    let mut parts = file.parts.clone();
    for (n, part) in &mut parts {
        let caption = file.total.map_or(to.to_string(), |total| index::part_caption(to, *n, total));
        part.id = set_caption(client, peer, part.id, &caption).await?;
    }
    Ok(parts)
}

async fn delete(client: &Client, peer: PeerRef, ids: &[i32]) -> Result<()> {
    #[cfg(feature = "offline-test")]
    if fake::dir().is_some() {
        fake::lag().await;
        return fake::delete(ids);
    }
    let mut deleted = 0;
    for ids in ids.chunks(100) {
        deleted += client.delete_messages(peer, ids).await?;
    }
    if deleted < ids.len() {
        return Err(format!("Telegram deleted {deleted} of {} messages; check with `ls`", ids.len()).into());
    }
    Ok(())
}

async fn mv(client: &Client, spec: &str, new: &str) -> Result<()> {
    let (peer, path) = open(client, spec).await?;
    let new = new.trim_end_matches('/');
    index::check_new(new)?;
    let index = read_index(client, peer).await?;
    let old = index::clean(path).filter(|p| !p.is_empty()).ok_or("name a file or folder on the disk")?;
    match index.find(path).ok_or("no such file or folder")? {
        Target::File(file) => {
            if index.blocked(file, new) || index.find(&format!("{new}/")).is_some() {
                return Err("the new path already exists".into());
            }
            finish(report("moved", &file.path, relabel(client, peer, file, new).await.map(drop)))
        }
        Target::Folder(files, marks) => {
            if index::under(new, &old).is_some() {
                return Err("cannot move a folder into itself".into());
            }
            if index.files.iter().any(|f| f.path == new) {
                return Err("the new path already exists".into());
            }
            // Check everything first. An existing folder is fine, so an interrupted move can be run again.
            let target = |file: &File| format!("{new}/{}", index::under(&file.path, &old).unwrap());
            for file in &files {
                let to = target(file);
                index::check_new(&to)?;
                if index.blocked(file, &to) {
                    return Err(format!("already exists: {to}").into());
                }
            }
            let mut failed = 0;
            for file in files {
                let to = target(file);
                failed += report("moved", &file.path, relabel(client, peer, file, &to).await.map(drop));
            }
            for (mark, id) in marks {
                let to = match index::under(mark, &old) {
                    Some(rest) => format!("{new}/{rest}/"),
                    None => format!("{new}/"),
                };
                failed += report("moved", mark, set_caption(client, peer, *id, &to).await.map(drop));
            }
            finish(failed)
        }
    }
}

async fn rm(client: &Client, spec: &str, yes: bool) -> Result<()> {
    let (peer, path) = open(client, spec).await?;
    if index::clean(path).is_none_or(|p| p.is_empty()) {
        return Err("name a file or folder; delete a whole disk in Telegram itself".into());
    }
    let index = read_index(client, peer).await?;
    let (files, marks) = match index.find(path).ok_or("no such file or folder")? {
        Target::File(file) => (vec![file], vec![]),
        Target::Folder(files, marks) => (files, marks),
    };
    let size = files.iter().map(|f| f.size).sum();
    let question = format!("Delete {} ({} files, {}) for good? [y/N] ", show(path), files.len(), human(size));
    if !yes && !ask(&question)?.eq_ignore_ascii_case("y") {
        return Err("nothing deleted".into());
    }
    let ids: Vec<i32> = files.iter().flat_map(|f| ids(f)).chain(marks.iter().map(|m| m.1)).collect();
    delete(client, peer, &ids).await?;
    eprintln!("deleted {}", show(path));
    Ok(())
}

async fn used(client: &Client) -> Result<()> {
    let (mut out, mut total) = (String::new(), 0);
    for disk in disks(client).await? {
        let files = read_index(client, disk.peer).await?.files;
        let size: u64 = files.iter().map(|f| f.size).sum();
        total += size;
        out += &format!("{:>10}  {:>6} files  {}\n", human(size), files.len(), show(&disk.name));
    }
    print(&format!("{out}{:>10}  in total\n", human(total)))
}

async fn mkdir(client: &Client, spec: &str) -> Result<()> {
    let (peer, path) = open(client, spec).await?;
    let path = path.trim_end_matches('/');
    index::check_new(path)?;
    if read_index(client, peer).await?.find(path).is_some() {
        return Err("already exists".into());
    }
    make_folder(client, peer, path).await.map(drop)
}

async fn mkdisk(client: &Client, name: &str) -> Result<()> {
    if name.is_empty() || name.trim() != name || name.contains([':', '|', '/']) || name.chars().count() > 100 {
        return Err("a disk name is 1 to 100 characters, without `:`, `|` or `/`".into());
    }
    if disks(client).await?.iter().any(|d| d.name == name) {
        return Err("a disk with this name exists".into());
    }
    // A supergroup: its owner can edit captions forever, and it needs no second member.
    client
        .invoke(&tl::functions::channels::CreateChannel {
            broadcast: false,
            megagroup: true,
            for_import: false,
            forum: false,
            title: format!("|{name}|"),
            about: String::new(),
            geo_point: None,
            address: None,
            ttl_period: None,
        })
        .await?;
    eprintln!("created disk {name}");
    Ok(())
}

async fn login(client: &Client, api_hash: &str) -> Result<()> {
    let phone = ask("Phone number, with country code: ")?;
    let token = client.request_login_code(&phone, api_hash).await?;
    let code = ask("Code from your Telegram app: ")?;
    match client.sign_in(&token, &code).await {
        Err(SignInError::PasswordRequired(token)) => {
            let hint = token.hint().map(|h| format!(" (hint: {})", show(h))).unwrap_or_default();
            let password = rpassword::prompt_password(format!("Two-step password{hint}: "))?;
            client.check_password(token, password).await?;
        }
        other => {
            other?;
        }
    }
    eprintln!("signed in");
    Ok(())
}

/// Telegram allows one main connection per login and can revoke the login when there are more
/// (`tmp_sessions` in core.telegram.org/api/datacenter). The lock ends with the process.
fn only_connection(dir: &Path, command: &str) -> Result<fs::File> {
    let lock = fs::File::options().write(true).create(true).truncate(false).open(dir.join("lock"))?;
    if lock.try_lock().is_ok() {
        return Ok(lock);
    }
    if command == mount::SERVE {
        return Err("another telemount command is running; try again when it is done".into());
    }
    if mount::mounted() {
        return Err("the mount is using the connection; run `telemount unmount` first".into());
    }
    eprintln!("waiting for another telemount command to finish");
    lock.lock()?;
    Ok(lock)
}

/// Waits as long as Telegram asks, and says so. Longer waits end the command.
struct Polite(AutoSleep);

impl RetryPolicy for Polite {
    fn should_retry(&self, context: &RetryContext) -> std::ops::ControlFlow<(), Duration> {
        let wait = self.0.should_retry(context);
        if let (std::ops::ControlFlow::Continue(time), InvocationError::Rpc(_)) = (&wait, &context.error)
            && time.as_secs() >= 10
        {
            eprintln!("\nTelegram asks for a pause of {} seconds", time.as_secs());
        }
        wait
    }
}

/// True when Telegram told us to stop. Going on would make the limit worse.
fn is_flood(error: &dyn std::error::Error) -> bool {
    error.to_string().contains("FLOOD")
}

/// After a burst of messages, one every 3 seconds. Telegram does not publish its limit for users;
/// this is the 20 per minute that it documents for bots in a group.
const PACE: Duration = Duration::from_secs(3);
const BURST: u32 = 20;

/// How long to wait before the next message, and the new state.
fn pace_step(state: Option<Instant>, now: Instant) -> (Duration, Instant) {
    let state = state.map_or(now, |s| s.max(now));
    ((state + PACE).saturating_duration_since(now + PACE * BURST), state + PACE)
}

// ponytail: counts per process, so a script that runs `put` for each file is not slowed down.
async fn pace() {
    static STATE: std::sync::Mutex<Option<Instant>> = std::sync::Mutex::new(None);
    let wait = {
        let mut state = STATE.lock().unwrap();
        let (wait, next) = pace_step(*state, Instant::now());
        *state = Some(next);
        wait
    };
    tokio::time::sleep(wait).await;
}

async fn run(args: &[&str], owned: &[String]) -> Result<()> {
    let dir = data_dir()?;
    let id_file = dir.join("api_id");
    let session_file = dir.join("account.session");
    let command = args[0];
    let api_id: i32 = match std::env::var("TG_ID").ok().or_else(|| fs::read_to_string(&id_file).ok()) {
        Some(id) => id,
        None if command == "login" => ask("API ID: ")?,
        None => return Err("not signed in; run `telemount login`".into()),
    }
    .trim()
    .parse()
    .map_err(|_| "the API ID must be a number")?;

    let _only = only_connection(&dir, command)?;
    let session = Arc::new(SqliteSession::open(&session_file).await?);
    let params = ConnectionParams {
        retry_policy: Box::new(Polite(AutoSleep {
            tries: 10.try_into().unwrap(),
            threshold: Duration::from_secs(600),
            io_errors_as_flood_of: Some(Duration::from_secs(2)),
        })),
        ..Default::default()
    };
    let SenderPool { runner, handle, .. } = SenderPool::with_configuration(session, api_id, params);
    let client = Client::new(handle);
    let mut pool = tokio::spawn(runner.run());

    let mut forget = false;
    let result = async {
        #[cfg(feature = "offline-test")]
        if let [mount::SERVE, dir] = args {
            return mount::serve(&client, Path::new(dir)).await;
        }
        #[cfg(feature = "offline-test")]
        let signed_in = fake::dir().is_some() || client.is_authorized().await?;
        #[cfg(not(feature = "offline-test"))]
        let signed_in = client.is_authorized().await?;
        if command == "login" {
            if signed_in {
                eprintln!("already signed in");
                return Ok(());
            }
            let hash = match std::env::var("TG_HASH") {
                Ok(hash) => hash,
                Err(_) => rpassword::prompt_password("API hash (hidden): ")?,
            };
            login(&client, hash.trim()).await?;
            return Ok(fs::write(&id_file, api_id.to_string())?);
        }
        if !signed_in {
            forget = command == "logout";
            return Err("not signed in; run `telemount login`".into());
        }
        match args {
            ["logout"] => {
                client.sign_out().await?;
                forget = true;
                Ok(())
            }
            ["disks"] => {
                let list = disks(&client).await?;
                let line = |d: &Disk| format!("{}{}\n", show(&d.name), if d.owned { "" } else { "  [owned by someone else]" });
                print(&list.iter().map(line).collect::<String>())
            }
            ["used"] => used(&client).await,
            ["mkdisk", name] => mkdisk(&client, name).await,
            ["ls", spec] => ls(&client, spec).await,
            ["mkdir", spec] => mkdir(&client, spec).await,
            ["put", _, .., spec] => put(&client, &owned[1..owned.len() - 1], spec, false).await,
            ["backup", _, .., spec] => put(&client, &owned[1..owned.len() - 1], spec, true).await,
            [mount::SERVE, dir] => tokio::select! {
                result = mount::serve(&client, Path::new(dir)) => result,
                // Without its connection task the mount can never answer again. systemd restarts it.
                _ = &mut pool => std::process::abort(),
            },
            ["get", spec] => get(&client, spec, ".").await,
            ["get", spec, dest] => get(&client, spec, dest).await,
            ["mv", spec, new] => mv(&client, spec, new).await,
            ["rm", "-y", spec] => rm(&client, spec, true).await,
            ["rm", spec] => rm(&client, spec, false).await,
            _ => unreachable!("checked in main"),
        }
    }
    .await;
    drop(client);
    if tokio::time::timeout(Duration::from_secs(2), &mut pool).await.is_err() {
        pool.abort();
        let _ = pool.await;
    }
    if forget {
        fs::remove_file(&session_file)?; // now, because Windows does not delete an open file
    }
    result
}

fn main() {
    let args: std::result::Result<Vec<String>, _> = std::env::args_os().skip(1).map(|a| a.into_string()).collect();
    let Ok(owned) = args else {
        eprintln!("error: arguments must be UTF-8");
        std::process::exit(2);
    };
    let args: Vec<&str> = owned.iter().map(String::as_str).collect();
    match args[..] {
        ["login" | "logout" | "disks" | "used"]
        | ["mkdisk" | "ls" | "mkdir" | "get" | "rm" | mount::SERVE, _]
        | ["put" | "backup", _, _, ..]
        | ["get" | "mv", _, _]
        | ["rm", "-y", _] => {}
        ["mount"] | ["unmount"] => {
            let result = if args[0] == "mount" { mount::start() } else { mount::stop() };
            if let Err(e) = result {
                eprintln!("error: {}", show(&e.to_string()));
                std::process::exit(1);
            }
            return;
        }
        ["pending"] => {
            let line = |(path, size, why): (String, u64, &str)| format!("{:>10}  {}  [{why}]\n", human(size), show(&path));
            let result = mount::waiting().and_then(|list| print(&list.into_iter().map(line).collect::<String>()));
            if let Err(e) = result {
                eprintln!("error: {}", show(&e.to_string()));
                std::process::exit(1);
            }
            return;
        }
        ["help" | "--help" | "-h"] => {
            let _ = print(USAGE);
            return;
        }
        _ => {
            eprint!("{USAGE}");
            std::process::exit(2);
        }
    }
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    if let Err(e) = runtime.block_on(run(&args, &owned)) {
        eprintln!("error: {}", show(&e.to_string()));
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_duplicate_may_have_a_suffix() {
        let file = |path: &str| File { path: path.into(), parts: BTreeMap::from([(1, Part { id: 5, size: 1 })]), total: None, size: 1, date: String::new(), time: 0 };
        assert!(same_name(&file("a"), "a") && same_name(&file("a~5"), "a"));
        assert!(!same_name(&file("a~"), "a") && !same_name(&file("a~6"), "a") && !same_name(&file("ab"), "a"));
    }

    #[test]
    fn slows_down_after_a_burst() {
        let now = Instant::now();
        let (mut state, mut waits) = (None, Vec::new());
        for _ in 0..22 {
            let (wait, next) = pace_step(state, now);
            state = Some(next);
            waits.push(wait);
        }
        assert!(waits[..20].iter().all(Duration::is_zero));
        assert_eq!(waits[20..], [PACE, PACE * 2]);
        assert!(pace_step(state, now + PACE * 40).0.is_zero());
    }

    #[test]
    fn finds_flood_errors_inside_others() {
        let flood = grammers_mtsender::RpcError { code: 420, name: "FLOOD_WAIT".into(), value: Some(9000), caused_by: None };
        assert!(is_flood(&io::Error::other(InvocationError::Rpc(flood))));
        assert!(!is_flood(&io::Error::other("no space")));
    }

    #[test]
    fn progress_line() {
        let mut progress = Progress::new("[1/2] a", 4096);
        progress.done = 1024;
        assert_eq!(progress.line(2.0), "[#####---------------]  25% of 4.0 KB  512 B/s  6s left  [1/2] a");
        progress.done = 9999;
        assert!(progress.line(1.0).starts_with("[####################] 100%"));
        Progress::new("", 0).line(0.0);
    }
}
