//! Shows the disks as a folder through FUSE. Renames and deletes go to Telegram at once. Written files
//! are drafts: they stay on this PC (see `drafts`) and a background task uploads them after they are closed.
//! The FUSE thread sends each request as a job to the main thread, so the state needs no locks.
//!
//! A mount that stops answering freezes every program that looks at it. So it runs as a systemd
//! service outside the home folder, every job has a time limit, and systemd kills the service when
//! its main loop stops. systemd then removes the mount, however the service ended, and restarts it.
//!
//! Never touch the mounted folder from this process. A thread that waits for our own answer cannot
//! be killed, so the process could not die and the mount would stay stuck until a reboot.
use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::ffi::OsStr;
use std::fs;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::{Command, Stdio};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use fuser::{
    Config, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation, INodeNo, LockOwner, Mode,
    MountOption, OpenAccMode, OpenFlags, Owner, RenameFlags, ReplyAttr, ReplyCreate, ReplyData, ReplyDirectory,
    InitFlags, KernelConfig, ReplyEmpty, ReplyEntry, ReplyOpen, ReplyStatfs, ReplyWrite, Request, RequestId, SecurityContext, SetAttr,
    TimeOrNow, WriteFlags,
};
use grammers_client::media::Media;
use grammers_client::{Client, InvocationError};
use grammers_session::types::PeerRef;
use tokio::signal::unix::{SignalKind, signal};
use tokio::sync::{Mutex, Notify, OnceCell, Semaphore, mpsc};

#[cfg(not(feature = "offline-test"))]
use super::disks;
use super::{NEW, delete, fetch, ids, make_folder, read_index, relabel, set_caption, show, unchanged, upload};
use crate::drafts;
pub use crate::drafts::waiting;
use crate::index::{self, File, Index, Part, under};

/// The largest piece Telegram sends. A preview of a file costs at least one piece.
const CHUNK: u64 = 512 * 1024;
const CACHED_CHUNKS: usize = 24;
const READ_AHEAD: u64 = 8;
const PARALLEL: usize = 4;
const TTL: Duration = Duration::from_secs(1);
/// How old a listing may be when a folder is opened.
/// A refresh reads the whole disk, so it must be rare. Changes made here show at once anyway.
const FRESH: Duration = Duration::from_secs(600);
/// How long a program waits for a newer listing before it gets the old one.
const REFRESH_WAIT: Duration = Duration::from_secs(3);
/// Pause after a failed refresh, so an offline mount answers at once from the old listing.
const RETRY: Duration = Duration::from_secs(15);
/// The shortest pause after Telegram told us to slow down.
const FLOOD: Duration = Duration::from_secs(3600);
const REFRESH_LIMIT: Duration = Duration::from_secs(300);
const CHUNK_LIMIT: Duration = Duration::from_secs(30);
/// Time limits for one request. After that the program gets an I/O error.
const LOOK: Duration = Duration::from_secs(20);
const READ: Duration = Duration::from_secs(60);
const CHANGE: Duration = Duration::from_secs(30);
/// A change goes on after its program got an error, because half a renamed folder is worse.
const CHANGE_LIMIT: Duration = Duration::from_secs(4 * 3600);
/// The kernel cuts the mount off when even an error does not arrive in this time (Linux 6.14).
const KERNEL_LIMIT: Duration = Duration::from_secs(120);
const WATCHDOG: Duration = Duration::from_secs(10);
/// Pause between closing a file and its upload, so an editor that saves again costs one upload.
const SETTLE: Duration = Duration::from_secs(5);
/// Changing a part of a file on Telegram means downloading all of it first.
const EDIT_LIMIT: u64 = 100 * 1024 * 1024;
/// Failed uploads of one file before it waits for the next mount.
const TRIES: u32 = 12;

/// Hidden command that the systemd service runs.
pub const SERVE: &str = "serve-mount";
const UNIT: &str = "telemount.service";

type Job = Box<dyn FnOnce(Rc<Drive>) -> Pin<Box<dyn Future<Output = ()>>> + Send>;
type Chunk = Rc<OnceCell<Vec<u8>>>;
type Entry = (u64, FileType, String);
type ChunkKey = (usize, Part, u64);
type Res<T> = Result<T, Errno>;

/// The root has no disk. `id` is the first message of a file, 0 for a folder and negative for a draft.
/// A file that was replaced on Telegram gets a new inode, so the kernel does not serve old content.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Node {
    disk: Option<usize>,
    path: String,
    id: i32,
}

/// A file on this PC that Telegram does not have yet. It hides a file with the same path on Telegram,
/// which is the old version.
struct Draft {
    path: String,
    /// Changes with every new writer, so an upload knows that it is out of date.
    version: u64,
    writers: u32,
    /// Being written, or cut off by a crash. Never uploaded.
    held: bool,
    /// Writes that did not succeed. The content is wrong then, so it must not replace a good copy.
    unsure: u32,
    due: Instant,
    fails: u32,
}

/// A file that a program has open. `file` is empty for a file on Telegram, until the first write.
struct Handle {
    disk: usize,
    file: Option<Arc<fs::File>>,
    /// The draft that this handle writes to.
    writes: Option<i32>,
    writable: bool,
}

struct Mounted {
    name: String,
    /// Writes go only to our own disks. Others would see the files.
    owned: bool,
    /// Where the drafts are.
    local: PathBuf,
    drafts: RefCell<HashMap<i32, Draft>>,
    /// Held while an upload replaces the old version. Always taken after `busy`.
    finishing: Mutex<()>,
    peer: PeerRef,
    index: RefCell<Index>,
    /// Path to file id, or 0 for a folder. Folders win over files with the same name.
    by_path: RefCell<HashMap<String, i32>>,
    /// File id to its place in `index.files`.
    by_id: RefCell<HashMap<i32, usize>>,
    loaded: Cell<bool>,
    /// When the next refresh is due.
    due: Cell<Option<Instant>>,
    refreshing: Cell<bool>,
    refreshed: Notify,
    /// Something failed halfway, so Telegram can differ from `index`. Uploads wait for a new listing.
    stale: Cell<bool>,
    /// Folders that lost their last file. They stay until unmount, as in a normal file system.
    kept: RefCell<BTreeSet<String>>,
    /// Held while the disk is read or changed, so an old listing cannot undo a change.
    busy: Mutex<()>,
}

struct Drive {
    client: Client,
    disks: Vec<Mounted>,
    // ponytail: inodes are never freed; drop them in `forget` if long mounts grow.
    nodes: RefCell<HashMap<u64, Node>>,
    inodes: RefCell<HashMap<Node, u64>>,
    listings: RefCell<HashMap<u64, Vec<Entry>>>,
    next: Cell<u64>,
    media: RefCell<HashMap<(usize, i32), Rc<Media>>>,
    chunks: RefCell<VecDeque<(ChunkKey, Chunk)>>,
    slots: Semaphore,
    handles: RefCell<HashMap<u64, Handle>>,
    next_draft: Cell<i32>,
    /// Closed files that are not safe on the local disk yet.
    syncing: Cell<usize>,
    wake: Notify,
    owner: (u32, u32),
    started: SystemTime,
}

fn join(dir: &str, name: &str) -> String {
    if dir.is_empty() { name.to_string() } else { format!("{dir}/{name}") }
}

thread_local! {
    /// Telegram told us to slow down: no uploads and no refreshes before this time.
    static QUIET: Cell<Option<Instant>> = const { Cell::new(None) };
}

fn quiet() -> Duration {
    QUIET.get().map_or(Duration::ZERO, |t| t.saturating_duration_since(Instant::now()))
}

/// How long to be quiet after this error: what Telegram asks for, and at least an hour.
fn flood_pause(error: &str) -> Option<Duration> {
    let asked = error.rsplit_once("value: ").and_then(|(_, n)| n.trim_end_matches(')').parse().ok());
    error.contains("FLOOD").then(|| Duration::from_secs(asked.unwrap_or(0)).max(FLOOD))
}

/// Every error of the mount goes through here.
fn failed(what: &str, error: impl std::fmt::Display) -> Errno {
    let error = error.to_string();
    eprintln!("{}: {}", show(what), show(&error));
    if let Some(pause) = flood_pause(&error) {
        QUIET.set(QUIET.get().max(Some(Instant::now() + pause)));
    }
    Errno::EIO
}

/// Which part holds `offset`, and where that part starts.
fn locate(parts: &[Part], offset: u64) -> Option<(Part, u64)> {
    let mut start = 0;
    for part in parts {
        if offset < start + part.size {
            return Some((*part, start));
        }
        start += part.size;
    }
    None
}

/// The path of `path` after `old` is renamed to `new`.
fn moved(path: &str, old: &str, new: &str) -> Option<String> {
    if path == old { Some(new.to_string()) } else { under(path, old).map(|rest| format!("{new}/{rest}")) }
}

impl Mounted {
    /// Call after every change of `index`.
    fn rebuild(&self) {
        let index = self.index.borrow();
        let (mut by_path, mut by_id) = (HashMap::new(), HashMap::new());
        for (i, file) in index.files.iter().enumerate() {
            by_id.insert(file.id(), i);
            by_path.insert(file.path.clone(), file.id());
        }
        let drafts = self.drafts.borrow();
        by_path.extend(drafts.iter().map(|(id, d)| (d.path.clone(), *id)));
        by_path.insert(String::new(), 0);
        let paths = index.files.iter().map(|f| &f.path).chain(drafts.values().map(|d| &d.path));
        let parents = paths.filter_map(|p| p.rsplit_once('/')).map(|p| p.0);
        for mut path in index.folders.iter().map(|f| f.0.as_str()).chain(parents) {
            while by_path.get(path) != Some(&0) {
                by_path.insert(path.to_string(), 0);
                path = path.rsplit_once('/').map_or("", |p| p.0);
            }
        }
        drop((index, drafts));
        self.by_path.replace(by_path);
        self.by_id.replace(by_id);
    }

    fn distrust(&self) {
        self.stale.set(true);
        self.due.set(None);
    }

    fn is_folder(&self, path: &str) -> bool {
        self.by_path.borrow().get(path) == Some(&0)
    }

    /// The version of `path` on Telegram, also when a draft hides it.
    fn remote(&self, path: &str) -> Option<File> {
        self.index.borrow().file(path).map(copy)
    }

    fn draft_at(&self, path: &str) -> Option<i32> {
        self.by_path.borrow().get(path).copied().filter(|id| *id < 0)
    }

    /// Drops a draft and its file.
    fn drop_draft(&self, id: i32) -> Res<()> {
        let Some(draft) = self.drafts.borrow_mut().remove(&id) else { return Ok(()) };
        drafts::remove(&self.local, &draft.path).map_err(|e| failed(&draft.path, e))
    }

    /// Moves a draft, over another draft if there is one.
    fn move_draft(&self, id: i32, to: &str) -> Res<()> {
        let mut drafts = self.drafts.borrow_mut();
        let from = drafts.get(&id).ok_or(Errno::ENOENT)?.path.clone();
        drafts::rename(&self.local, &from, to).map_err(|e| failed(&from, e))?;
        drafts.retain(|other, d| *other == id || d.path != to);
        drafts.get_mut(&id).unwrap().path = to.to_string();
        Ok(())
    }
}

impl Drive {
    fn node(&self, ino: INodeNo) -> Res<Node> {
        self.nodes.borrow().get(&ino.0).cloned().ok_or(Errno::ENOENT)
    }

    fn inode(&self, node: Node) -> u64 {
        *self.inodes.borrow_mut().entry(node).or_insert_with_key(|node| {
            let ino = self.next.replace(self.next.get() + 1);
            self.nodes.borrow_mut().insert(ino, node.clone());
            ino
        })
    }

    /// The disk and path of a node inside a disk.
    fn inside(&self, node: &Node) -> Res<(usize, &Mounted)> {
        let disk = node.disk.ok_or(Errno::EPERM)?;
        Ok((disk, &self.disks[disk]))
    }

    /// Makes sure there is a listing, and a fresh one if Telegram answers quickly.
    async fn load(self: &Rc<Self>, disk: usize) -> Res<()> {
        let mounted = &self.disks[disk];
        let wait = mounted.loaded.get() && !quiet().is_zero();
        if !wait && mounted.due.get().is_none_or(|t| t <= Instant::now()) {
            let done = mounted.refreshed.notified();
            let started = self.start_refresh(disk);
            if !mounted.loaded.get() {
                done.await; // the time limit of the job ends this wait
            } else if started {
                let _ = tokio::time::timeout(REFRESH_WAIT, done).await;
            }
        }
        if mounted.loaded.get() { Ok(()) } else { Err(Errno::EIO) }
    }

    /// False when a refresh runs already.
    fn start_refresh(self: &Rc<Self>, disk: usize) -> bool {
        let started = !self.disks[disk].refreshing.replace(true);
        if started {
            let drive = self.clone();
            tokio::task::spawn_local(async move {
                let work = drive.clone();
                // A task of its own, so a panic in it cannot block later refreshes.
                let result = tokio::task::spawn_local(async move { work.refresh(disk).await }).await;
                drive.refreshed(disk, result.unwrap_or_else(|e| Err(e.to_string().into())));
            });
        }
        started
    }

    async fn refresh(&self, disk: usize) -> super::Result<()> {
        let mounted = &self.disks[disk];
        tokio::time::timeout(REFRESH_LIMIT, async {
            let _busy = mounted.busy.lock().await;
            mounted.stale.set(false); // a failure from now on makes this listing stale again
            #[cfg(feature = "offline-test")]
            if std::env::var_os("TD_LATE").is_some() {
                if self.started.elapsed()? < Duration::from_secs(5) {
                    return Err("test: no connection yet".into());
                }
                mounted.index.replace(super::offline_index());
                mounted.rebuild();
                return Ok(());
            }
            let mut index = read_index(&self.client, mounted.peer).await?;
            index.folders.extend(mounted.kept.borrow().iter().map(|p| (p.clone(), 0)));
            mounted.index.replace(index);
            mounted.rebuild();
            self.media.borrow_mut().retain(|k, _| k.0 != disk);
            super::Result::Ok(())
        })
        .await
        .unwrap_or_else(|_| Err("Telegram stopped answering".into()))
    }

    fn refreshed(&self, disk: usize, result: super::Result<()>) {
        let mounted = &self.disks[disk];
        let pause = match result {
            Ok(()) => {
                mounted.loaded.set(true);
                self.wake.notify_one(); // drafts from before a restart wait for the listing
                FRESH
            }
            Err(e) => {
                mounted.stale.set(true);
                failed(&mounted.name, e);
                RETRY.max(quiet())
            }
        };
        // Something went wrong during a good refresh: read again soon.
        let pause = if mounted.stale.get() { pause.min(RETRY.max(quiet())) } else { pause };
        mounted.due.set(Some(Instant::now() + pause));
        mounted.refreshing.set(false);
        mounted.refreshed.notify_waiters();
    }

    fn attr(&self, node: &Node) -> Res<FileAttr> {
        let ino = self.inode(node.clone());
        let mut attr = FileAttr {
            ino: INodeNo(ino),
            size: 0,
            blocks: 0,
            atime: self.started,
            mtime: self.started,
            ctime: self.started,
            crtime: self.started,
            kind: FileType::Directory,
            perm: 0o755,
            nlink: 1,
            uid: self.owner.0,
            gid: self.owner.1,
            rdev: 0,
            blksize: CHUNK as u32,
            flags: 0,
        };
        let Some(disk) = node.disk else { return Ok(attr) };
        let mounted = &self.disks[disk];
        if node.id == 0 {
            // The disk itself exists even when its listing did not arrive yet. Opening it tries again.
            return if node.path.is_empty() || mounted.is_folder(&node.path) { Ok(attr) } else { Err(Errno::ENOENT) };
        }
        if node.id < 0 {
            let drafts = mounted.drafts.borrow();
            let draft = drafts.get(&node.id).ok_or(Errno::ENOENT)?;
            return Ok(local_attr(attr, &fs::metadata(mounted.local.join(&draft.path))?));
        }
        let index = mounted.index.borrow();
        let file = &index.files[*mounted.by_id.borrow().get(&node.id).ok_or(Errno::ENOENT)?];
        let time = SystemTime::UNIX_EPOCH + Duration::from_secs(file.time.max(0) as u64);
        (attr.atime, attr.mtime, attr.ctime, attr.crtime) = (time, time, time, time);
        (attr.kind, attr.perm, attr.size, attr.blocks) = (FileType::RegularFile, 0o644, file.size, file.size.div_ceil(512));
        Ok(attr)
    }

    /// Also answers for an open file that was deleted.
    fn attr_of(&self, ino: INodeNo, handle: Option<FileHandle>) -> Res<FileAttr> {
        let result = self.node(ino).and_then(|n| self.attr(&n));
        let handles = self.handles.borrow();
        let open = handle.and_then(|h| handles.get(&h.0)).and_then(|h| h.file.as_ref());
        match (result, open) {
            (Err(_), Some(file)) => {
                let root = Node { disk: None, path: String::new(), id: 0 };
                Ok(FileAttr { ino, ..local_attr(self.attr(&root)?, &file.metadata()?) })
            }
            (result, _) => result,
        }
    }

    fn child(&self, dir: &Node, name: &OsStr) -> Res<Node> {
        let name = name.to_str().ok_or(Errno::ENOENT)?;
        let Some(disk) = dir.disk else {
            let disk = self.disks.iter().position(|d| d.name == name).ok_or(Errno::ENOENT)?;
            return Ok(Node { disk: Some(disk), path: String::new(), id: 0 });
        };
        let path = join(&dir.path, name);
        let id = *self.disks[disk].by_path.borrow().get(&path).ok_or(Errno::ENOENT)?;
        Ok(Node { disk: Some(disk), path, id })
    }

    async fn lookup(self: Rc<Self>, dir: INodeNo, name: &OsStr) -> Res<FileAttr> {
        let dir = self.node(dir)?;
        if let Some(disk) = dir.disk {
            self.load(disk).await?;
        }
        self.attr(&self.child(&dir, name)?)
    }

    async fn list(self: Rc<Self>, ino: INodeNo) -> Res<u64> {
        let node = self.node(ino)?;
        let mut names: Vec<(FileType, String)> = Vec::new();
        if let Some(disk) = node.disk {
            self.load(disk).await?;
            let index = self.disks[disk].index.borrow();
            let (dirs, files) = index.list(&node.path);
            let mut dirs: BTreeSet<String> = dirs.into_iter().map(str::to_string).collect();
            let mut files: BTreeSet<String> = files.iter().map(|f| f.path.rsplit('/').next().unwrap().to_string()).collect();
            for draft in self.disks[disk].drafts.borrow().values() {
                match under(&draft.path, &node.path).map(|rest| rest.split_once('/').ok_or(rest)) {
                    Some(Ok((folder, _))) => drop(dirs.insert(folder.to_string())),
                    Some(Err(name)) => drop(files.insert(name.to_string())),
                    None => {}
                }
            }
            // A folder hides a file with the same name.
            files.retain(|n| !dirs.contains(n));
            names.extend(dirs.into_iter().map(|d| (FileType::Directory, d)));
            names.extend(files.into_iter().map(|f| (FileType::RegularFile, f)));
            names.retain(|n| n.1.len() <= 255); // the longest name Linux allows
        } else {
            names.extend(self.disks.iter().map(|d| (FileType::Directory, d.name.clone())));
        }
        let mut entries = vec![(ino.0, FileType::Directory, ".".into()), (ino.0, FileType::Directory, "..".into())];
        for (kind, name) in names {
            if let Ok(child) = self.child(&node, OsStr::new(&name)) {
                entries.push((self.inode(child), kind, name));
            }
        }
        let handle = self.next.replace(self.next.get() + 1);
        self.listings.borrow_mut().insert(handle, entries);
        Ok(handle)
    }

    /// The parts of a complete file.
    fn parts(&self, node: &Node) -> Res<(usize, Vec<Part>)> {
        let (disk, mounted) = self.inside(node)?;
        let index = mounted.index.borrow();
        let file = &index.files[*mounted.by_id.borrow().get(&node.id).ok_or(Errno::ENOENT)?];
        if !file.complete() {
            return Err(failed(&file.path, "incomplete upload, parts are missing"));
        }
        Ok((disk, file.parts.values().copied().collect()))
    }

    async fn download(&self, disk: usize, part: Part, n: u64) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
        #[cfg(feature = "offline-test")]
        if std::env::var_os("TD_DATA").is_some() {
            assert!(part.id != 2, "test panic");
            tokio::time::sleep(Duration::from_millis(5)).await;
            return Ok(vec![n as u8; CHUNK.min(part.size - n * CHUNK) as usize]);
        }
        #[cfg(feature = "offline-test")]
        if let Some(dir) = crate::fake::dir() {
            let file = fs::File::open(dir.join(part.id.to_string()))?;
            return Ok(drafts::read(&file, n * CHUNK, CHUNK as usize)?);
        }
        let mut retried = false;
        loop {
            let cached = self.media.borrow().get(&(disk, part.id)).cloned();
            let media = match cached {
                Some(media) => media,
                None => {
                    let media = Rc::new(fetch(&self.client, self.disks[disk].peer, part.id).await?);
                    self.media.borrow_mut().insert((disk, part.id), media.clone());
                    media
                }
            };
            let mut download = self.client.iter_download(&*media).chunk_size(CHUNK as i32).skip_chunks(n as i32);
            let data = match download.next().await {
                Err(InvocationError::Rpc(e)) if e.name.starts_with("FILE_REFERENCE") && !retried => {
                    retried = true;
                    self.media.borrow_mut().remove(&(disk, part.id));
                    continue;
                }
                other => other?.unwrap_or_default(),
            };
            let expected = CHUNK.min(part.size - n * CHUNK);
            if data.len() as u64 != expected {
                return Err(format!("got {} bytes instead of {expected}", data.len()).into());
            }
            return Ok(data);
        }
    }

    async fn chunk(&self, disk: usize, part: Part, n: u64) -> Res<Chunk> {
        let key = (disk, part, n);
        let chunk = {
            let mut chunks = self.chunks.borrow_mut();
            let found = chunks.iter().position(|c| c.0 == key).and_then(|i| chunks.remove(i));
            let entry = found.unwrap_or_else(|| (key, Chunk::default()));
            let chunk = entry.1.clone();
            chunks.push_back(entry);
            if chunks.len() > CACHED_CHUNKS {
                chunks.pop_front();
            }
            chunk
        };
        let load = || async {
            // Waiting for a slot does not count: a slow connection is not a dead one.
            let _slot = self.slots.acquire().await.map_err(|_| Errno::EIO)?;
            match tokio::time::timeout(CHUNK_LIMIT, self.download(disk, part, n)).await {
                Ok(result) => result.map_err(|e| failed("read", e)),
                Err(_) => Err(failed("read", "Telegram stopped answering")),
            }
        };
        chunk.get_or_try_init(load).await?;
        Ok(chunk)
    }

    async fn read(self: Rc<Self>, ino: INodeNo, handle: FileHandle, offset: u64, size: u32) -> Res<Vec<u8>> {
        let mut file = self.handles.borrow().get(&handle.0).and_then(|h| h.file.clone());
        let node = self.node(ino);
        if let (None, Ok(Node { disk: Some(disk), id: ..0, .. })) = (&file, &node) {
            // Opened while it was on Telegram, and changed since.
            let mounted = &self.disks[*disk];
            let path = mounted.drafts.borrow().get(&node.as_ref().unwrap().id).ok_or(Errno::ENOENT)?.path.clone();
            file = Some(Arc::new(drafts::open(&mounted.local.join(path), false)?));
        }
        match file {
            Some(file) => blocking(move || drafts::read(&file, offset, size as usize)).await,
            None => self.read_remote(&node?, offset, size).await,
        }
    }

    async fn read_remote(self: &Rc<Self>, node: &Node, offset: u64, size: u32) -> Res<Vec<u8>> {
        let (disk, parts) = self.parts(node)?;
        let mut out = Vec::with_capacity(size as usize);
        while out.len() < size as usize {
            let position = offset + out.len() as u64;
            let Some((part, start)) = locate(&parts, position) else { break };
            let (n, skip) = ((position - start) / CHUNK, ((position - start) % CHUNK) as usize);
            // Read ahead only when the file is read in order, so previews stay small.
            if n > 0 && self.chunks.borrow().iter().any(|c| c.0 == (disk, part, n - 1)) {
                for ahead in (n + 1..part.size.div_ceil(CHUNK)).take(READ_AHEAD as usize) {
                    if !self.chunks.borrow().iter().any(|c| c.0 == (disk, part, ahead)) {
                        let drive = self.clone();
                        tokio::task::spawn_local(async move { drive.chunk(disk, part, ahead).await.map(drop) });
                    }
                }
            }
            let chunk = self.chunk(disk, part, n).await?;
            let data = &chunk.get().unwrap()[skip..];
            out.extend_from_slice(&data[..data.len().min(size as usize - out.len())]);
        }
        Ok(out)
    }

    /// Keeps a folder visible after its last entry is gone.
    fn keep(&self, disk: usize, path: &str) {
        let mounted = &self.disks[disk];
        mounted.rebuild();
        if !path.is_empty() && !mounted.is_folder(path) {
            mounted.kept.borrow_mut().insert(path.to_string());
            mounted.index.borrow_mut().folders.push((path.to_string(), 0));
            mounted.rebuild();
        }
    }

    /// The listing can be a minute old. Never touch a message that has become another file.
    async fn confirm(&self, mounted: &Mounted, files: &[&File]) -> Res<()> {
        match unchanged(&self.client, mounted.peer, files).await {
            Ok(true) => Ok(()),
            result => {
                mounted.distrust();
                let error = result.err().unwrap_or("changed on Telegram meanwhile; try again".into());
                Err(failed(&mounted.name, error))
            }
        }
    }

    async fn remove(self: Rc<Self>, dir: INodeNo, name: &OsStr, folder: bool) -> Res<()> {
        let (disk, mounted) = self.inside(&self.node(dir)?)?;
        self.load(disk).await?;
        // A file that never reached Telegram needs no connection.
        let only_here = || {
            let dir = self.node(dir).ok()?;
            let node = self.child(&dir, name).ok()?;
            (!folder && node.id < 0 && mounted.remote(&node.path).is_none()).then_some((dir, node))
        };
        if only_here().is_some() {
            let _finishing = mounted.finishing.lock().await;
            if let Some((dir, node)) = only_here() {
                mounted.drop_draft(node.id)?;
                self.keep(disk, &dir.path);
                return Ok(());
            }
        }
        let _busy = mounted.busy.lock().await;
        let dir = self.node(dir)?; // after the wait: a rename can have changed its path
        let node = self.child(&dir, name)?;
        let file = if folder { None } else { mounted.remote(&node.path) };
        let draft = mounted.draft_at(&node.path); // not one that a program makes while we wait below
        let ids: Vec<i32> = {
            let index = mounted.index.borrow();
            match (folder, node.id) {
                (true, 0) => {
                    let (dirs, files) = index.list(&node.path);
                    let drafts = mounted.drafts.borrow().values().any(|d| under(&d.path, &node.path).is_some());
                    if drafts || !dirs.is_empty() || !files.is_empty() {
                        return Err(Errno::ENOTEMPTY);
                    }
                    index.folders.iter().filter(|f| f.0 == node.path && f.1 != 0).map(|f| f.1).collect()
                }
                (true, _) => return Err(Errno::ENOTDIR),
                (false, 0) => return Err(Errno::EISDIR),
                (false, _) => file.as_ref().map(ids).unwrap_or_default(),
            }
        };
        if let Some(file) = &file {
            self.confirm(mounted, &[file]).await?;
        }
        if !ids.is_empty()
            && let Err(e) = delete(&self.client, mounted.peer, &ids).await
        {
            mounted.distrust();
            return Err(failed(&node.path, e));
        }
        if folder {
            mounted.kept.borrow_mut().remove(&node.path);
            mounted.index.borrow_mut().folders.retain(|f| f.0 != node.path);
        } else {
            mounted.index.borrow_mut().files.retain(|f| f.path != node.path);
            if let Some(draft) = draft {
                mounted.drop_draft(draft)?;
            }
        }
        self.keep(disk, &dir.path);
        Ok(())
    }

    async fn make(self: Rc<Self>, dir: INodeNo, name: &OsStr) -> Res<FileAttr> {
        let (disk, mounted) = self.inside(&self.node(dir)?)?;
        self.load(disk).await?;
        let _busy = mounted.busy.lock().await;
        let dir = self.node(dir)?; // after the wait: a rename can have changed its path
        if self.child(&dir, name).is_ok() {
            return Err(Errno::EEXIST);
        }
        let path = join(&dir.path, name.to_str().ok_or(Errno::EINVAL)?);
        index::check_new(&path).map_err(|_| Errno::EINVAL)?;
        let id = make_folder(&self.client, mounted.peer, &path).await.map_err(|e| failed(&path, e))?;
        mounted.index.borrow_mut().folders.push((path.clone(), id));
        mounted.rebuild();
        self.attr(&Node { disk: Some(disk), path, id: 0 })
    }

    async fn rename(self: Rc<Self>, from: (INodeNo, &OsStr), to: (INodeNo, &OsStr), replace: bool) -> Res<()> {
        let (disk, mounted) = self.inside(&self.node(from.0)?)?;
        if self.node(to.0)?.disk != Some(disk) {
            return Err(Errno::EXDEV);
        }
        self.load(disk).await?;
        // Editors save to a new file and rename it over the old one. That must work without a connection.
        let only_here = || {
            let (from_dir, to_dir) = (self.node(from.0).ok()?, self.node(to.0).ok()?);
            let node = self.child(&from_dir, from.1).ok()?;
            (node.id < 0 && mounted.remote(&node.path).is_none()).then_some((from_dir, to_dir, node))
        };
        if only_here().is_some() {
            let _finishing = mounted.finishing.lock().await;
            if let Some((from_dir, to_dir, node)) = only_here() {
                match self.child(&to_dir, to.1) {
                    Ok(target) if target.id == 0 => return Err(Errno::EISDIR),
                    Ok(_) if !replace => return Err(Errno::EEXIST),
                    _ => {}
                }
                let new = join(&to_dir.path, to.1.to_str().ok_or(Errno::EINVAL)?);
                writable_name(&new)?;
                mounted.move_draft(node.id, &new)?;
                self.release_held(mounted, node.id);
                self.repath(disk, &node, &new);
                self.keep(disk, &from_dir.path);
                return Ok(());
            }
        }
        let _busy = mounted.busy.lock().await;
        let (from_dir, to_dir) = (self.node(from.0)?, self.node(to.0)?); // after the wait, as above
        let node = self.child(&from_dir, from.1)?;
        // Never replace: the old file would be gone from Telegram for good.
        if self.child(&to_dir, to.1).is_ok() {
            return Err(Errno::EEXIST);
        }
        let new = join(&to_dir.path, to.1.to_str().ok_or(Errno::EINVAL)?);
        index::check_new(&new).map_err(|_| Errno::EINVAL)?;
        let folder = node.id == 0;
        let remote = mounted.remote(&node.path).map(|f| f.id());
        if folder && under(&new, &node.path).is_some() {
            return Err(Errno::EINVAL);
        }
        let target = |f: &File| if folder { under(&f.path, &node.path).map(|r| format!("{new}/{r}")) } else { (Some(f.id()) == remote).then(|| new.clone()) };
        // Take the index out, so nothing is borrowed while Telegram answers. `busy` keeps others away.
        let (files, marks) = {
            let index = mounted.index.borrow();
            let files: Vec<_> = index.files.iter().filter_map(|f| Some((copy(f), target(f)?))).collect();
            let marks: Vec<_> = index.folders.iter().filter(|_| folder).filter_map(|m| Some((m.clone(), moved(&m.0, &node.path, &new)?))).collect();
            (files, marks)
        };
        let drafts = || {
            let drafts = mounted.drafts.borrow();
            drafts.iter().filter_map(|(id, d)| Some((*id, moved(&d.path, &node.path, &new)?))).collect::<Vec<_>>()
        };
        if files.iter().map(|f| &f.1).chain(drafts().iter().map(|d| &d.1)).any(|to| index::check_new(to).is_err()) {
            return Err(Errno::ENAMETOOLONG);
        }
        self.confirm(mounted, &files.iter().map(|f| &f.0).collect::<Vec<_>>()).await?;
        let result: super::Result<()> = async {
            for (file, to) in &files {
                let parts = relabel(&self.client, mounted.peer, file, to).await?;
                let new_id = parts.values().next().map_or(0, |p| p.id);
                if let Some(f) = mounted.index.borrow_mut().files.iter_mut().find(|f| f.id() == file.id()) {
                    (f.path, f.parts) = (to.clone(), parts);
                }
                self.renumber(disk, file.id(), new_id);
                mounted.rebuild(); // others can look between two files
            }
            for ((_, id), to) in marks.iter().filter(|m| m.0.1 != 0) {
                let new_id = set_caption(&self.client, mounted.peer, *id, &format!("{to}/")).await?;
                mounted.index.borrow_mut().folders.iter_mut().filter(|f| f.1 == *id).for_each(|f| f.1 = new_id);
            }
            Ok(())
        }
        .await;
        if let Err(e) = result {
            mounted.rebuild();
            mounted.distrust();
            return Err(failed(&node.path, e));
        }
        if folder {
            for (path, _) in &mut mounted.index.borrow_mut().folders {
                *path = moved(path, &node.path, &new).unwrap_or_else(|| std::mem::take(path));
            }
            let kept = mounted.kept.take();
            mounted.kept.replace(kept.into_iter().map(|p| moved(&p, &node.path, &new).unwrap_or(p)).collect());
        }
        for (id, to) in drafts() {
            mounted.move_draft(id, &to)?;
            if !folder {
                self.release_held(mounted, id);
            }
        }
        self.repath(disk, &node, &new);
        self.keep(disk, &from_dir.path);
        Ok(())
    }

    /// Open files and folders keep their inode under the new path.
    fn repath(&self, disk: usize, node: &Node, new: &str) {
        let folder = node.id == 0;
        let old = |n: &Node| n.disk == Some(disk) && (if folder { moved(&n.path, &node.path, new).is_some() } else { n.path == node.path && n.id != 0 });
        let stale: Vec<(u64, Node)> = self.nodes.borrow().iter().filter(|(_, n)| old(n)).map(|(i, n)| (*i, n.clone())).collect();
        for (ino, mut n) in stale {
            self.inodes.borrow_mut().remove(&n);
            n.path = moved(&n.path, &node.path, new).unwrap_or(n.path);
            self.inodes.borrow_mut().insert(n.clone(), ino);
            self.nodes.borrow_mut().insert(ino, n);
        }
    }

    fn add_draft(&self, disk: usize, path: &str, held: bool) -> i32 {
        let mounted = &self.disks[disk];
        let id = self.next_draft.replace(self.next_draft.get() - 1);
        let draft = Draft { path: path.to_string(), version: 0, writers: 0, held, unsure: 0, due: Instant::now() + SETTLE, fails: 0 };
        mounted.drafts.borrow_mut().insert(id, draft);
        mounted.by_path.borrow_mut().insert(path.to_string(), id);
        id
    }

    /// Opens a draft for writing.
    fn begin(&self, disk: usize, id: i32) -> Res<Arc<fs::File>> {
        let mounted = &self.disks[disk];
        let mut drafts = mounted.drafts.borrow_mut();
        let draft = drafts.get_mut(&id).ok_or(Errno::ENOENT)?;
        let local = mounted.local.join(&draft.path);
        let file = drafts::open(&local, true)?;
        drafts::mark(&local, true)?;
        (draft.writers, draft.version, draft.held) = (draft.writers + 1, draft.version + 1, true);
        Ok(Arc::new(file))
    }

    /// A writer is done. The draft can go to Telegram when it is safe on the local disk.
    fn end(self: &Rc<Self>, disk: usize, id: i32, file: Arc<fs::File>) {
        let (version, unsure) = {
            let mut drafts = self.disks[disk].drafts.borrow_mut();
            let Some(draft) = drafts.get_mut(&id) else { return };
            draft.writers -= 1;
            if draft.writers > 0 {
                return;
            }
            (draft.version, draft.unsure > 0)
        };
        if unsure {
            self.set_aside(disk, id);
            return;
        }
        self.syncing.set(self.syncing.get() + 1);
        let drive = self.clone();
        tokio::task::spawn_local(async move {
            let result = blocking(move || file.sync_all()).await;
            drive.syncing.set(drive.syncing.get() - 1);
            let mounted = &drive.disks[disk];
            let same = mounted.drafts.borrow().get(&id).is_some_and(|d| d.version == version && d.writers == 0);
            match result {
                Ok(()) if same => drive.release_held(mounted, id),
                Err(e) => drop(failed("save", std::io::Error::from_raw_os_error(e.code()))),
                _ => {}
            }
        });
    }

    /// Moves a cut-off draft out of the way, so the good copy on Telegram shows again.
    fn set_aside(&self, disk: usize, id: i32) {
        let mounted = &self.disks[disk];
        let Some(path) = mounted.drafts.borrow().get(&id).map(|d| d.path.clone()) else { return };
        let to = drafts::aside(&mounted.local, &path);
        failed(&path, format!("a write failed; what arrived is in {to}"));
        if mounted.move_draft(id, &to).is_ok() {
            self.repath(disk, &Node { disk: Some(disk), path, id }, &to);
        }
        mounted.rebuild();
    }

    /// The draft is whole. A cut-off file gets here when the user renames it.
    fn release_held(&self, mounted: &Mounted, id: i32) {
        let mut drafts = mounted.drafts.borrow_mut();
        let Some(draft) = drafts.get_mut(&id).filter(|d| d.writers == 0) else { return };
        if let Err(e) = drafts::mark(&mounted.local.join(&draft.path), false) {
            failed(&draft.path, e);
            return;
        }
        (draft.held, draft.due, draft.fails) = (false, Instant::now() + SETTLE, 0);
        self.wake.notify_one();
    }

    fn open_handle(&self, handle: Handle) -> FileHandle {
        let number = self.next.replace(self.next.get() + 1);
        self.handles.borrow_mut().insert(number, handle);
        FileHandle(number)
    }

    async fn create(self: Rc<Self>, dir: INodeNo, name: &OsStr, flags: OpenFlags) -> Res<(FileAttr, FileHandle)> {
        let (disk, mounted) = self.inside(&self.node(dir)?)?;
        self.load(disk).await?;
        let dir = self.node(dir)?;
        if let Ok(node) = self.child(&dir, name) {
            let handle = self.open(INodeNo(self.inode(node.clone())), flags)?;
            return Ok((self.attr(&self.child(&dir, name)?)?, handle));
        }
        if !mounted.owned {
            return Err(Errno::EPERM);
        }
        let path = join(&dir.path, name.to_str().ok_or(Errno::EINVAL)?);
        writable_name(&path)?;
        drafts::create(&mounted.local.join(&path))?;
        let id = self.add_draft(disk, &path, true);
        let file = Some(self.begin(disk, id)?);
        let attr = self.attr(&Node { disk: Some(disk), path, id })?;
        Ok((attr, self.open_handle(Handle { disk, file, writes: Some(id), writable: true })))
    }

    fn open(self: &Rc<Self>, ino: INodeNo, flags: OpenFlags) -> Res<FileHandle> {
        let mut node = self.node(ino)?;
        let (disk, mounted) = self.inside(&node)?;
        let writable = flags.acc_mode() != OpenAccMode::O_RDONLY;
        if writable && !mounted.owned {
            return Err(Errno::EPERM);
        }
        if node.id > 0 && writable && flags.0 & O_TRUNC != 0 {
            node.id = self.replace(ino, None)?;
        }
        let mut handle = Handle { disk, file: None, writes: None, writable };
        match node.id {
            0 => return Err(Errno::EISDIR),
            1.. if writable => {} // copied at the first write, so `touch` downloads nothing
            1.. => drop(self.parts(&node)?),
            _ if writable => {
                let file = self.begin(disk, node.id)?;
                if flags.0 & O_TRUNC != 0 {
                    file.set_len(0)?;
                }
                (handle.file, handle.writes) = (Some(file), Some(node.id));
            }
            _ => {
                let path = mounted.drafts.borrow().get(&node.id).ok_or(Errno::ENOENT)?.path.clone();
                handle.file = Some(Arc::new(drafts::open(&mounted.local.join(path), false)?));
            }
        }
        Ok(self.open_handle(handle))
    }

    /// Puts a draft in the place of a file on Telegram: `copy`, or an empty file.
    fn replace(&self, ino: INodeNo, copy: Option<&Path>) -> Res<i32> {
        let node = self.node(ino)?;
        let (disk, mounted) = self.inside(&node)?;
        writable_name(&node.path)?;
        let local = mounted.local.join(&node.path);
        drafts::create(&local)?;
        if let Some(copy) = copy {
            drafts::mark(copy, true)?;
            fs::rename(copy, &local)?;
        }
        let id = self.add_draft(disk, &node.path, true);
        self.renumber(disk, node.id, id);
        Ok(id)
    }

    /// The draft for a file, with the content from Telegram if there was none.
    async fn draft(self: &Rc<Self>, ino: INodeNo) -> Res<i32> {
        let node = self.node(ino)?;
        if node.id <= 0 {
            return if node.id < 0 { Ok(node.id) } else { Err(Errno::EISDIR) };
        }
        let (_, mounted) = self.inside(&node)?;
        let size = self.attr(&node)?.size;
        if size > EDIT_LIMIT {
            failed(&node.path, "too big to change a part of it; replace the whole file");
            return Err(Errno::EFBIG);
        }
        let number = self.next.replace(self.next.get() + 1);
        let temp = mounted.local.with_extension(format!("copy{number}"));
        let file = Arc::new(drafts::create(&temp)?);
        let result = async {
            let mut offset = 0;
            while offset < size {
                let data = self.read_remote(&node, offset, CHUNK as u32).await?;
                if data.is_empty() {
                    return Err(Errno::EIO);
                }
                let (file, dir, start) = (file.clone(), mounted.local.clone(), offset);
                offset += data.len() as u64;
                blocking(move || drafts::write(&file, &dir, &data, start)).await?;
            }
            // Another program can have been faster.
            let now = self.node(ino)?.id;
            if now == node.id { self.replace(ino, Some(&temp)) } else if now < 0 { Ok(now) } else { Err(Errno::EIO) }
        }
        .await;
        let _ = fs::remove_file(&temp);
        result
    }

    async fn write(self: Rc<Self>, ino: INodeNo, handle: FileHandle, offset: u64, data: Vec<u8>) -> Res<()> {
        let (disk, file) = {
            let handles = self.handles.borrow();
            let open = handles.get(&handle.0).filter(|h| h.writable).ok_or(Errno::EBADF)?;
            (open.disk, open.file.clone())
        };
        let file = match file {
            Some(file) => file,
            None => {
                let id = self.draft(ino).await?;
                let mut handles = self.handles.borrow_mut();
                let open = handles.get_mut(&handle.0).ok_or(Errno::EBADF)?;
                if open.file.is_none() {
                    // Not done by another write of the same handle meanwhile.
                    (open.file, open.writes) = (Some(self.begin(disk, id)?), Some(id));
                }
                open.file.clone().unwrap()
            }
        };
        let dir = self.disks[disk].local.clone();
        // Counted first: this job can be cancelled while it waits.
        self.count_unsure(handle, 1);
        blocking(move || drafts::write(&file, &dir, &data, offset)).await?;
        self.count_unsure(handle, -1);
        Ok(())
    }

    fn count_unsure(&self, handle: FileHandle, change: i32) {
        let handles = self.handles.borrow();
        let Some(Handle { disk, writes: Some(id), .. }) = handles.get(&handle.0) else { return };
        if let Some(draft) = self.disks[*disk].drafts.borrow_mut().get_mut(id) {
            draft.unsure = draft.unsure.saturating_add_signed(change);
        }
    }

    fn release(self: &Rc<Self>, handle: FileHandle) {
        let handle = self.handles.borrow_mut().remove(&handle.0);
        if let Some(Handle { disk, file: Some(file), writes: Some(id), .. }) = handle {
            self.end(disk, id, file);
        }
    }

    /// Size and times. Owner and permissions do not exist on Telegram, so they are ignored.
    async fn set(self: Rc<Self>, ino: INodeNo, changes: SetAttr, handle: Option<FileHandle>) -> Res<FileAttr> {
        let open = handle.and_then(|h| self.handles.borrow().get(&h.0).filter(|h| h.writes.is_some()).and_then(|h| h.file.clone()));
        if let Some(size) = changes.size {
            if let Some(file) = &open {
                file.set_len(size)?;
            } else if self.attr_of(ino, handle)?.size != size {
                let node = self.node(ino)?;
                let (disk, mounted) = self.inside(&node)?;
                if !mounted.owned {
                    return Err(Errno::EPERM);
                }
                let id = if size == 0 && node.id > 0 { self.replace(ino, None)? } else { self.draft(ino).await? };
                let file = self.begin(disk, id)?;
                let result = file.set_len(size);
                let mut handles = self.handles.borrow_mut();
                match handle.and_then(|h| handles.get_mut(&h.0)).filter(|h| h.writable && h.file.is_none()) {
                    // The program is not done with the file: `release` ends this.
                    Some(open) => (open.file, open.writes) = (Some(file), Some(id)),
                    None => self.end(disk, id, file),
                }
                result?;
            }
        }
        if let (Some(time), Ok(Node { disk: Some(disk), id: id @ ..0, .. })) = (changes.mtime, self.node(ino)) {
            let time = match time {
                TimeOrNow::SpecificTime(time) => time,
                TimeOrNow::Now => SystemTime::now(),
            };
            let mounted = &self.disks[disk];
            let path = mounted.drafts.borrow().get(&id).ok_or(Errno::ENOENT)?.path.clone();
            drafts::open(&mounted.local.join(path), true)?.set_modified(time)?;
        }
        self.attr_of(ino, handle)
    }

    /// Uploads drafts one by one, for as long as the mount runs.
    async fn uploads(self: Rc<Self>) {
        loop {
            let next = self.disks.iter().enumerate().filter(|(_, m)| m.loaded.get()).flat_map(|(disk, m)| {
                let drafts = m.drafts.borrow();
                let ready = drafts.iter().filter(|(_, d)| !d.held && d.fails < TRIES);
                // An empty file waits for content: Telegram does not accept it.
                let ready = ready.filter(|(_, d)| fs::metadata(m.local.join(&d.path)).is_ok_and(|m| m.len() > 0));
                let listing = m.due.get().filter(|_| m.stale.get());
                ready.map(|(id, d)| (listing.map_or(d.due, |t| t.max(d.due)), disk, *id)).collect::<Vec<_>>()
            });
            let next = next.min();
            let wait = next.map_or(Duration::from_secs(60), |n| n.0.saturating_duration_since(Instant::now())).max(quiet());
            if !wait.is_zero() {
                let _ = tokio::time::timeout(wait.min(Duration::from_secs(60)), self.wake.notified()).await;
                continue;
            }
            let (_, disk, id) = next.unwrap();
            if self.disks[disk].stale.get() || self.disks[disk].refreshing.get() {
                let done = self.disks[disk].refreshed.notified();
                self.start_refresh(disk);
                done.await;
                continue;
            }
            let drive = self.clone();
            // A task of its own, so a panic in it cannot end this loop.
            let result = tokio::task::spawn_local(async move { drive.send(disk, id).await }).await;
            let error = match result {
                Ok(Ok(())) => continue,
                Ok(Err(e)) => e,
                Err(e) => e.to_string().into(),
            };
            let mounted = &self.disks[disk];
            mounted.distrust();
            let mut drafts = mounted.drafts.borrow_mut();
            let Some(draft) = drafts.get_mut(&id) else { continue };
            failed(&draft.path, format!("upload failed, the file is safe on this PC: {error}"));
            if quiet().is_zero() {
                draft.fails += 1;
                draft.due = Instant::now() + Duration::from_secs(15 << draft.fails.min(8));
            }
        }
    }

    async fn send(&self, disk: usize, id: i32) -> super::Result<()> {
        let mounted = &self.disks[disk];
        let now = || mounted.drafts.borrow().get(&id).filter(|d| !d.held).map(|d| (d.path.clone(), d.version));
        let Some((path, version)) = now() else { return Ok(()) };
        let temp = format!("{path}{NEW}");
        let local = mounted.local.join(&path);
        let size = fs::metadata(&local)?.len();
        let to = if mounted.remote(&path).is_some() || mounted.remote(&temp).is_some() { &temp } else { &path };
        let limit = Duration::from_secs(600 + size / 50_000);
        // ponytail: a file that changes or is deleted meanwhile is still sent to the end, and then dropped.
        let mut progress = super::Progress::new("", size);
        let sent = tokio::time::timeout(limit, upload(&self.client, mounted.peer, &local, to, &mut progress)).await;
        let mut sent = sent.map_err(|_| "Telegram stopped answering")??;

        let _busy = mounted.busy.lock().await;
        let _finishing = mounted.finishing.lock().await;
        let Some((path, _)) = now().filter(|n| n.1 == version) else {
            return delete(&self.client, mounted.peer, &ids(&sent)).await;
        };
        if !unchanged(&self.client, mounted.peer, &[&sent]).await? {
            let _ = delete(&self.client, mounted.peer, &ids(&sent)).await;
            return Err("Telegram did not keep the name".into());
        }
        // A listing from before must not lose the new file.
        let ours: HashSet<i32> = ids(&sent).into_iter().collect();
        mounted.index.borrow_mut().files.retain(|f| f.parts.values().all(|p| !ours.contains(&p.id)));
        mounted.rebuild(); // others can look during every wait below
        for old in [mounted.remote(&path), mounted.remote(&format!("{path}{NEW}"))].into_iter().flatten() {
            // If somebody else changed it meanwhile, keep both.
            if unchanged(&self.client, mounted.peer, &[&old]).await? {
                delete(&self.client, mounted.peer, &ids(&old)).await?;
            }
            mounted.index.borrow_mut().files.retain(|f| f.id() != old.id());
            mounted.rebuild();
        }
        if sent.path != path {
            sent.parts = relabel(&self.client, mounted.peer, &sent, &path).await?;
            sent.path = path.clone();
        }
        sent.time = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?.as_secs() as i64;
        let new_id = sent.id();
        mounted.index.borrow_mut().files.push(sent);
        // Nothing waits from here on, so nobody can write to the draft between the check and the delete.
        if now().is_some_and(|n| n.1 == version) {
            self.renumber(disk, id, new_id);
            mounted.drop_draft(id).map_err(|e| std::io::Error::from_raw_os_error(e.code()))?;
            eprintln!("uploaded {}:{}", show(&mounted.name), show(&path));
        }
        mounted.rebuild();
        Ok(())
    }

    /// A file that was sent again has the same content, so it keeps its inode.
    fn renumber(&self, disk: usize, old: i32, new: i32) {
        if old == new {
            return;
        }
        for (ino, node) in self.nodes.borrow_mut().iter_mut().filter(|(_, n)| n.disk == Some(disk) && n.id == old) {
            self.inodes.borrow_mut().remove(node);
            node.id = new;
            self.inodes.borrow_mut().insert(node.clone(), *ino);
        }
    }
}

const O_TRUNC: i32 = 0o1000;

/// Runs file work on another thread: a slow local disk must not stop the main loop.
async fn blocking<T: Send + 'static>(work: impl FnOnce() -> std::io::Result<T> + Send + 'static) -> Res<T> {
    Ok(tokio::task::spawn_blocking(work).await.map_err(|_| Errno::EIO)??)
}

fn local_attr(attr: FileAttr, info: &fs::Metadata) -> FileAttr {
    let time = info.modified().unwrap_or(attr.mtime);
    FileAttr { kind: FileType::RegularFile, perm: 0o644, size: info.len(), blocks: info.blocks(), atime: time, mtime: time, ctime: time, ..attr }
}

/// Checks a path before a draft gets it. It must still fit when the upload adds its suffix.
fn writable_name(path: &str) -> Res<()> {
    if path.chars().any(char::is_control) {
        return Err(Errno::EINVAL); // Telegram changes these
    }
    index::check_new(path).map_err(|_| Errno::EINVAL)?;
    index::check_new(&format!("{path}{NEW}")).map_err(|_| Errno::ENAMETOOLONG)
}

fn copy(f: &File) -> File {
    File { path: f.path.clone(), parts: f.parts.clone(), total: f.total, size: f.size, date: f.date.clone(), time: f.time }
}

/// A request that is not answered yet: the thread that waits for it, and how to cancel it.
type Waiting = Arc<std::sync::Mutex<HashMap<u64, (u32, Arc<Notify>)>>>;

struct Fs {
    jobs: mpsc::UnboundedSender<Job>,
    waiting: Waiting,
}

impl Fs {
    /// Runs `job` for at most `limit`. A dropped job drops its reply, which answers with an I/O error.
    fn run<F: Future<Output = ()> + 'static>(&self, request: &Request, limit: Duration, job: impl FnOnce(Rc<Drive>) -> F + Send + 'static) {
        let (id, cancel, waiting) = (request.request_id().0, Arc::new(Notify::new()), self.waiting.clone());
        waiting.lock().unwrap().insert(id, (request.pid(), cancel.clone()));
        let _ = self.jobs.send(Box::new(move |drive| {
            Box::pin(async move {
                tokio::select! {
                    _ = tokio::time::timeout(limit, job(drive)) => {}
                    _ = cancel.notified() => {}
                }
                waiting.lock().unwrap().remove(&id);
            })
        }));
    }
}

impl Fs {
    /// Runs a change to the disk. When it takes long, the program gets an error and the change goes on.
    fn change<T: 'static, F: Future<Output = Res<T>> + 'static>(
        &self,
        request: &Request,
        work: impl FnOnce(Rc<Drive>) -> F + Send + 'static,
        answer: impl FnOnce(Res<T>) + Send + 'static,
    ) {
        self.run(request, LOOK + CHANGE, move |drive| async move {
            let task = tokio::task::spawn_local(async move {
                let change = tokio::task::spawn_local(tokio::time::timeout(CHANGE_LIMIT, work(drive.clone())));
                if let Ok(Ok(result)) = change.await {
                    return result;
                }
                // Stopped halfway, by the limit or a panic. Read the disks again.
                drive.disks.iter().for_each(Mounted::distrust);
                Err(Errno::EIO)
            });
            answer(match tokio::time::timeout(CHANGE, task).await {
                Ok(result) => result.unwrap_or(Err(Errno::EIO)),
                Err(_) => Err(Errno::ETIMEDOUT),
            });
        });
    }
}

/// True when the thread was told to die, for example by Ctrl-C. It cannot die before we answer.
fn dying(thread: u32) -> bool {
    let status = fs::read_to_string(format!("/proc/{thread}/status")).unwrap_or_default();
    let pending = status.lines().find_map(|l| l.strip_prefix("SigPnd:")).unwrap_or("");
    u64::from_str_radix(pending.trim(), 16).is_ok_and(|set| set & 1 << (9 - 1) != 0)
}

impl Filesystem for Fs {
    fn init(&mut self, _: &Request, config: &mut KernelConfig) -> std::io::Result<()> {
        let _ = config.set_request_timeout(KERNEL_LIMIT); // older kernels do not have it
        let _ = config.add_capabilities(InitFlags::FUSE_ATOMIC_O_TRUNC); // `open` sees O_TRUNC
        Ok(())
    }

    fn interrupt(&self, _: &Request, id: RequestId) -> Result<(), Errno> {
        let waiting = self.waiting.lock().unwrap();
        let Some((thread, cancel)) = waiting.get(&id.0) else { return Ok(()) };
        // Harmless signals arrive here too, such as a resized window. fuser asks again after EAGAIN.
        if !dying(*thread) {
            return Err(Errno::EAGAIN);
        }
        cancel.notify_one();
        Ok(())
    }

    fn lookup(&self, request: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let name = name.to_owned();
        self.run(request, LOOK, move |d| async move {
            match d.lookup(parent, &name).await {
                Ok(attr) => reply.entry(&TTL, &attr, Generation(0)),
                Err(e) => reply.error(e),
            }
        });
    }

    fn getattr(&self, request: &Request, ino: INodeNo, handle: Option<FileHandle>, reply: ReplyAttr) {
        self.run(request, LOOK, move |d| async move {
            match d.attr_of(ino, handle) {
                Ok(attr) => reply.attr(&TTL, &attr),
                Err(e) => reply.error(e),
            }
        });
    }

    fn opendir(&self, request: &Request, ino: INodeNo, _: OpenFlags, reply: ReplyOpen) {
        self.run(request, LOOK, move |d| async move {
            match d.list(ino).await {
                Ok(handle) => reply.opened(FileHandle(handle), FopenFlags::empty()),
                Err(e) => reply.error(e),
            }
        });
    }

    fn readdir(&self, request: &Request, _: INodeNo, handle: FileHandle, offset: u64, mut reply: ReplyDirectory) {
        self.run(request, LOOK, move |d| async move {
            if let Some(entries) = d.listings.borrow().get(&handle.0) {
                for (i, (ino, kind, name)) in entries.iter().enumerate().skip(offset as usize) {
                    if reply.add(INodeNo(*ino), i as u64 + 1, *kind, name) {
                        break;
                    }
                }
            }
            reply.ok();
        });
    }

    fn releasedir(&self, request: &Request, _: INodeNo, handle: FileHandle, _: OpenFlags, reply: ReplyEmpty) {
        self.run(request, LOOK, move |d| async move {
            d.listings.borrow_mut().remove(&handle.0);
            reply.ok();
        });
    }

    fn open(&self, request: &Request, ino: INodeNo, flags: OpenFlags, _: bool, reply: ReplyOpen) {
        self.run(request, LOOK, move |d| async move {
            let cached = flags.acc_mode() == OpenAccMode::O_RDONLY && d.node(ino).is_ok_and(|n| n.id > 0);
            match d.open(ino, flags) {
                Ok(handle) => reply.opened(handle, if cached { FopenFlags::FOPEN_KEEP_CACHE } else { FopenFlags::empty() }),
                Err(e) => reply.error(e),
            }
        });
    }

    fn read(&self, request: &Request, ino: INodeNo, handle: FileHandle, offset: u64, size: u32, _: OpenFlags, _: Option<LockOwner>, reply: ReplyData) {
        self.run(request, READ, move |d| async move {
            match d.read(ino, handle, offset, size).await {
                Ok(data) => reply.data(&data),
                Err(e) => reply.error(e),
            }
        });
    }

    fn mkdir(&self, request: &Request, parent: INodeNo, name: &OsStr, _: Mode, _: Mode, _: Owner, _: &[SecurityContext<'_>], reply: ReplyEntry) {
        let name = name.to_owned();
        self.change(request, move |d| async move { d.make(parent, &name).await }, move |result| match result {
            Ok(attr) => reply.entry(&TTL, &attr, Generation(0)),
            Err(e) => reply.error(e),
        });
    }

    fn unlink(&self, request: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        self.delete(request, parent, name, false, reply);
    }

    fn rmdir(&self, request: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        self.delete(request, parent, name, true, reply);
    }

    fn rename(&self, request: &Request, parent: INodeNo, name: &OsStr, newparent: INodeNo, newname: &OsStr, flags: RenameFlags, _: Option<Owner>, reply: ReplyEmpty) {
        if !(flags - RenameFlags::RENAME_NOREPLACE).is_empty() {
            return reply.error(Errno::EINVAL);
        }
        let replace = !flags.contains(RenameFlags::RENAME_NOREPLACE);
        let (name, newname) = (name.to_owned(), newname.to_owned());
        let work = move |d: Rc<Drive>| async move { d.rename((parent, &name), (newparent, &newname), replace).await };
        self.change(request, work, move |result| match result {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(e),
        });
    }

    fn create(&self, request: &Request, parent: INodeNo, name: &OsStr, _: Mode, _: Mode, flags: OpenFlags, _: bool, _: Owner, _: &[SecurityContext<'_>], reply: ReplyCreate) {
        let name = name.to_owned();
        self.run(request, LOOK, move |d| async move {
            match d.create(parent, &name, flags).await {
                Ok((attr, handle)) => reply.created(&TTL, &attr, Generation(0), handle, FopenFlags::empty()),
                Err(e) => reply.error(e),
            }
        });
    }

    fn write(&self, request: &Request, ino: INodeNo, handle: FileHandle, offset: u64, data: &[u8], _: WriteFlags, _: OpenFlags, _: Option<LockOwner>, reply: ReplyWrite) {
        let data = data.to_vec();
        self.run(request, READ, move |d| async move {
            let size = data.len() as u32;
            match d.write(ino, handle, offset, data).await {
                Ok(()) => reply.written(size),
                Err(e) => reply.error(e),
            }
        });
    }

    fn release(&self, request: &Request, _: INodeNo, handle: FileHandle, _: OpenFlags, _: Option<LockOwner>, _: bool, reply: ReplyEmpty) {
        self.run(request, LOOK, move |d| async move {
            d.release(handle);
            reply.ok();
        });
    }

    fn fsync(&self, request: &Request, _: INodeNo, handle: FileHandle, _: bool, reply: ReplyEmpty) {
        self.run(request, READ, move |d| async move {
            let file = d.handles.borrow().get(&handle.0).and_then(|h| h.file.clone());
            let result = match file {
                Some(file) => blocking(move || file.sync_all()).await,
                None => Ok(()),
            };
            match result {
                Ok(()) => reply.ok(),
                Err(e) => {
                    d.count_unsure(handle, 1); // Linux reports this only once
                    reply.error(e);
                }
            }
        });
    }

    fn setattr(&self, request: &Request, ino: INodeNo, changes: SetAttr, handle: Option<FileHandle>, _: bool, reply: ReplyAttr) {
        self.run(request, READ, move |d| async move {
            match d.set(ino, changes, handle).await {
                Ok(attr) => reply.attr(&TTL, &attr),
                Err(e) => reply.error(e),
            }
        });
    }

    /// Telegram has no size limit. The local disk has one, and files go there first.
    fn statfs(&self, request: &Request, _: INodeNo, reply: ReplyStatfs) {
        self.run(request, LOOK, move |_| async move {
            let free = drafts::root().ok().and_then(|r| drafts::free(&r).ok()).unwrap_or(0) / 4096;
            reply.statfs(free, free, free, 0, 0, 4096, 255, 4096);
        });
    }

    // Links and devices do not exist on Telegram.
    fn mknod(&self, _: &Request, _: INodeNo, _: &OsStr, _: FileType, _: Mode, _: Mode, _: u32, _: Owner, _: &[SecurityContext<'_>], reply: ReplyEntry) {
        reply.error(Errno::EOPNOTSUPP);
    }
}

impl Fs {
    fn delete(&self, request: &Request, parent: INodeNo, name: &OsStr, folder: bool, reply: ReplyEmpty) {
        let name = name.to_owned();
        self.change(request, move |d| async move { d.remove(parent, &name, folder).await }, move |result| match result {
            Ok(()) => reply.ok(),
            Err(e) => reply.error(e),
        });
    }
}

/// Outside the home folder: `ls` there asks every entry for details, so a stuck mount would block it.
fn folder() -> super::Result<PathBuf> {
    let base = std::env::var_os("XDG_RUNTIME_DIR").ok_or("XDG_RUNTIME_DIR is not set; mount needs a systemd login session")?;
    Ok(PathBuf::from(base).join("telemount"))
}

fn fusermount() -> &'static str {
    // On NixOS the fusermount3 in PATH can be a copy without the right to mount.
    let wrapper = "/run/wrappers/bin/fusermount3";
    if Path::new(wrapper).exists() { wrapper } else { "fusermount3" }
}

pub fn mounted() -> bool {
    fs::read_to_string("/proc/self/mountinfo").is_ok_and(|m| m.contains(" - fuse.telemount "))
}

fn active() -> bool {
    mounted() && Command::new("systemctl").args(["--user", "--quiet", "is-active", UNIT]).status().is_ok_and(|s| s.success())
}

/// The `mount` command. Prints the folder, so `yazi "$(telemount mount)"` works.
pub fn start() -> super::Result<()> {
    let dir = folder()?;
    // One start at a time, so two terminals cannot stop each other's mount.
    let lock = fs::File::create(dir.with_extension("lock"))?;
    lock.lock()?;
    if !active() {
        // After a crash the old service can still be cleaning up. `stop` waits for that.
        for action in ["stop", "reset-failed"] {
            let _ = Command::new("systemctl").args(["--user", "--quiet", action, UNIT]).stderr(Stdio::null()).status();
        }
        // Remove what a crash without systemd left behind.
        let _ = Command::new(fusermount()).args(["-u", "-z"]).arg(&dir).stderr(Stdio::null()).status();
        fs::create_dir_all(&dir)?;
        // systemd wants a full path here.
        let which = Command::new("sh").args(["-c", "command -v \"$0\"", fusermount()]).output()?.stdout;
        let which = String::from_utf8(which)?;
        if which.trim().is_empty() {
            return Err("fusermount3 is missing; install fuse3".into());
        }
        let mut run = Command::new("systemd-run");
        run.args(["--user", "--quiet", "--collect", "--unit", UNIT, "--description", "telemount mount"]);
        run.args(["-p", "Type=notify", "-p", "TimeoutStartSec=90", "-p", "TimeoutStopSec=60"]);
        // Come back after a crash, but not after an error such as "not signed in", and not forever.
        run.args(["-p", "Restart=on-abnormal", "-p", "RestartSec=1"]);
        run.args(["-p", "StartLimitIntervalSec=300", "-p", "StartLimitBurst=5"]);
        // A stopped process ignores every signal except SIGKILL.
        run.args(["-p", &format!("WatchdogSec={}", WATCHDOG.as_secs()), "-p", "WatchdogSignal=SIGKILL"]);
        run.args(["-p", &format!("ExecStopPost=-{} -u -z -q {}", which.trim(), dir.display())]);
        run.arg(format!("--setenv=FUSERMOUNT_PATH={}", which.trim()));
        for name in ["XDG_DATA_HOME", "TG_ID"] {
            if std::env::var_os(name).is_some() {
                run.arg(format!("--setenv={name}"));
            }
        }
        if !run.arg("--").arg(std::env::current_exe()?).arg(SERVE).arg(&dir).stdout(Stdio::null()).status()?.success() {
            return Err(format!("the mount did not start; see `journalctl --user -u {UNIT} -n 20`").into());
        }
    }
    super::print(&format!("{}\n", dir.display()))
}

/// The `unmount` command.
pub fn stop() -> super::Result<()> {
    // Fails when the service does not exist, which is fine.
    let _ = Command::new("systemctl").args(["--user", "stop", UNIT]).stderr(Stdio::null()).status()?;
    if mounted() {
        return Err("the mount is still there".into());
    }
    let left = drafts::waiting()?.iter().filter(|f| f.1 > 0).count();
    if left > 0 {
        eprintln!("{left} files are not on Telegram yet. They are safe on this PC; `telemount mount` goes on. See `telemount pending`");
    }
    Ok(())
}

/// Tells systemd about our state. Does nothing outside a service.
fn notify(state: &str) {
    if let Some(socket) = std::env::var_os("NOTIFY_SOCKET")
        && let Ok(sender) = std::os::unix::net::UnixDatagram::unbound()
    {
        let _ = sender.send_to(state.as_bytes(), socket);
    }
}

pub async fn serve(client: &Client, dir: &Path) -> super::Result<()> {
    if std::env::var_os("NOTIFY_SOCKET").is_none() {
        return Err("use `telemount mount`".into());
    }
    let me = fs::metadata("/proc/self")?;

    // ponytail: disks made while mounted appear after a remount.
    let mut mounted: Vec<Mounted> = Vec::new();
    #[cfg(feature = "offline-test")]
    let mut found = super::offline_disks();
    #[cfg(not(feature = "offline-test"))]
    let mut found = disks(client).await?;
    let root = drafts::root()?;
    fs::create_dir_all(&root)?;
    for entry in fs::read_dir(&root)? {
        let path = entry?.path();
        // Unfinished downloads for a change; the file is still on Telegram.
        if path.extension().is_some_and(|e| e.to_string_lossy().starts_with("copy")) {
            fs::remove_file(path)?;
        }
    }
    // Anyone can add you to a group with a disk-like title. It must not take the name of your own disk.
    found.sort_by_key(|d| !d.owned);
    for disk in found {
        let mut name = disk.name.replace('/', "_");
        if !disk.owned {
            name += " (not yours)";
        }
        while name == "." || name == ".." || mounted.iter().any(|d| d.name == name) {
            name.push('~');
        }
        let local = root.join(disk.peer.id.bot_api_dialog_id_unchecked().to_string());
        fs::write(local.with_extension("name"), &disk.name)?;
        drafts::recover(&local)?;
        mounted.push(Mounted {
            name,
            owned: disk.owned,
            local,
            drafts: RefCell::default(),
            finishing: Mutex::new(()),
            peer: disk.peer,
            index: RefCell::default(),
            by_path: RefCell::default(),
            by_id: RefCell::default(),
            loaded: Cell::new(false),
            due: Cell::new(None),
            refreshing: Cell::new(false),
            refreshed: Notify::new(),
            stale: Cell::new(false),
            kept: RefCell::default(),
            busy: Mutex::new(()),
        });
    }
    #[cfg(feature = "offline-test")]
    for disk in mounted.iter().filter(|_| std::env::var_os("TD_LATE").is_none() && crate::fake::dir().is_none()) {
        disk.index.replace(super::offline_index());
        disk.rebuild();
        disk.loaded.set(true);
        // With TD_STALE the mount refreshes from Telegram, which never answers in the test.
        if std::env::var_os("TD_STALE").is_none() {
            disk.due.set(Some(Instant::now() + Duration::from_secs(86400)));
        }
    }
    let root = Node { disk: None, path: String::new(), id: 0 };
    let drive = Rc::new(Drive {
        client: client.clone(),
        disks: mounted,
        nodes: RefCell::new(HashMap::from([(1, root.clone())])),
        inodes: RefCell::new(HashMap::from([(root, 1)])),
        listings: RefCell::default(),
        next: Cell::new(2),
        media: RefCell::default(),
        chunks: RefCell::default(),
        slots: Semaphore::new(PARALLEL),
        handles: RefCell::default(),
        next_draft: Cell::new(-1),
        syncing: Cell::new(0),
        wake: Notify::new(),
        owner: (me.uid(), me.gid()),
        started: SystemTime::now(),
    });

    for (disk, mounted) in drive.disks.iter().enumerate() {
        for path in drafts::walk(&mounted.local)? {
            let held = drafts::is_marked(&mounted.local.join(&path));
            drive.add_draft(disk, &path, held);
        }
        mounted.rebuild();
    }

    let mut config = Config::default();
    config.mount_options = vec![
        MountOption::FSName("telemount".into()),
        MountOption::Subtype("telemount".into()),
        MountOption::DefaultPermissions,
        MountOption::NoSuid,
        MountOption::NoDev,
        MountOption::NoExec,
        MountOption::NoAtime,
    ];
    let (jobs, mut queue) = mpsc::unbounded_channel();
    let (mut interrupt, mut terminate) = (signal(SignalKind::interrupt())?, signal(SignalKind::terminate())?);
    let _session = fuser::spawn_mount(Fs { jobs, waiting: Waiting::default() }, dir, &config)?;
    notify("READY=1");
    let mut alive = tokio::time::interval(WATCHDOG / 4);
    tokio::task::LocalSet::new()
        .run_until(async {
            // Read every disk now, so the first `ls` is quick.
            for disk in 0..drive.disks.len() {
                let drive = drive.clone();
                tokio::task::spawn_local(async move { drive.load(disk).await.map(drop) });
            }
            tokio::task::spawn_local(drive.clone().uploads());
            let mut stopping: Option<Instant> = None;
            loop {
                if let Some(since) = stopping {
                    // Let a change finish, but not for long. Closed files get more time to reach the disk.
                    let changing = drive.disks.iter().any(|d| d.busy.try_lock().is_err());
                    let (changing, saving) = (changing && since.elapsed().as_secs() < 5, drive.syncing.get() > 0 && since.elapsed().as_secs() < 45);
                    if !changing && !saving {
                        break;
                    }
                }
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_millis(50)), if stopping.is_some() => {}
                    // The queue closes when somebody else unmounts the folder.
                    job = queue.recv() => match job {
                        Some(job) => drop(tokio::task::spawn_local(job(drive.clone()))),
                        None => break,
                    },
                    _ = alive.tick() => notify("WATCHDOG=1"),
                    _ = interrupt.recv() => stopping = stopping.or(Some(Instant::now())),
                    _ = terminate.recv() => stopping = stopping.or(Some(Instant::now())),
                }
            }
        })
        .await;
    // Exit at once: a busy folder cannot be unmounted normally, and systemd detaches it after us.
    std::process::exit(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn locates_offsets_across_parts() {
        let (a, b) = (Part { id: 1, size: 10 }, Part { id: 2, size: 5 });
        assert_eq!(locate(&[a, b], 9), Some((a, 0)));
        assert_eq!(locate(&[a, b], 10), Some((b, 10)));
        assert_eq!(locate(&[a, b], 14), Some((b, 10)));
        assert_eq!(locate(&[a, b], 15), None);
    }

    #[test]
    fn waits_as_long_as_telegram_asks() {
        assert_eq!(flood_pause("rpc error 420: FLOOD_WAIT caused by x (value: 9000)"), Some(Duration::from_secs(9000)));
        assert_eq!(flood_pause("rpc error 420: FLOOD_WAIT (value: 5)"), Some(FLOOD));
        assert_eq!(flood_pause("rpc error 400: PEER_FLOOD"), Some(FLOOD));
        assert_eq!(flood_pause("no connection"), None);
    }

    #[test]
    fn moves_only_paths_inside() {
        assert_eq!(moved("a", "a", "b/c").as_deref(), Some("b/c"));
        assert_eq!(moved("a/x/y", "a", "b").as_deref(), Some("b/x/y"));
        assert_eq!(moved("ab/x", "a", "b"), None);
    }
}
