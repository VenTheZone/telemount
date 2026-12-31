//! Files written in the mount wait here until Telegram has them: `pending/<disk>/<path>` in the data
//! folder. The tree has the real names, so the files can be rescued by hand.
//!
//! A file that is being written has the execute bit. If it still has it at the next start, the write
//! was cut off: it gets the name `*.unfinished` and is not uploaded, so it cannot replace a good copy.
use std::fs::{self, File, OpenOptions, Permissions};
use std::io;
use std::os::unix::fs::{FileExt, PermissionsExt};
use std::path::{Path, PathBuf};

pub const UNFINISHED: &str = ".unfinished";
/// Free space that writes to the mount never use up.
pub const RESERVE: u64 = 1024 * 1024 * 1024;

pub fn root() -> super::Result<PathBuf> {
    Ok(super::data_dir()?.join("pending"))
}

pub fn mark(path: &Path, writing: bool) -> io::Result<()> {
    fs::set_permissions(path, Permissions::from_mode(if writing { 0o700 } else { 0o600 }))
}

pub fn is_marked(path: &Path) -> bool {
    fs::metadata(path).is_ok_and(|m| m.permissions().mode() & 0o100 != 0)
}

pub fn open(path: &Path, write: bool) -> io::Result<File> {
    OpenOptions::new().read(true).write(write).open(path)
}

/// A new empty file that is marked as being written.
pub fn create(path: &Path) -> io::Result<File> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let file = OpenOptions::new().read(true).write(true).create_new(true).open(path)?;
    mark(path, true)?;
    Ok(file)
}

pub fn free(dir: &Path) -> io::Result<u64> {
    let info = nix::sys::statvfs::statvfs(dir)?;
    Ok((info.blocks_available() as u64 * info.fragment_size() as u64).saturating_sub(RESERVE))
}

pub fn write(file: &File, dir: &Path, data: &[u8], offset: u64) -> io::Result<()> {
    if free(dir)? < data.len() as u64 {
        return Err(io::ErrorKind::StorageFull.into());
    }
    file.write_all_at(data, offset)
}

pub fn read(file: &File, offset: u64, size: usize) -> io::Result<Vec<u8>> {
    let (mut data, mut done) = (vec![0; size], 0);
    while done < size {
        match file.read_at(&mut data[done..], offset + done as u64)? {
            0 => break,
            n => done += n,
        }
    }
    data.truncate(done);
    Ok(data)
}

pub fn rename(root: &Path, from: &str, to: &str) -> io::Result<()> {
    let target = root.join(to);
    if let Some(parent) = target.parent() {
        fs::create_dir_all(parent)?;
    }
    fs::rename(root.join(from), target)?;
    prune(root, from);
    Ok(())
}

pub fn remove(root: &Path, path: &str) -> io::Result<()> {
    match fs::remove_file(root.join(path)) {
        Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
        _ => {}
    }
    prune(root, path);
    Ok(())
}

/// Removes the folders above `path` that are empty now.
fn prune(root: &Path, path: &str) {
    let mut path = path;
    while let Some((parent, _)) = path.rsplit_once('/') {
        if fs::remove_dir(root.join(parent)).is_err() {
            return;
        }
        path = parent;
    }
}

/// Paths of all files below `root`.
pub fn walk(root: &Path) -> io::Result<Vec<String>> {
    let (mut found, mut folders) = (Vec::new(), vec![String::new()]);
    while let Some(folder) = folders.pop() {
        let entries = match fs::read_dir(root.join(&folder)) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => continue,
            other => other?,
        };
        for entry in entries {
            let entry = entry?;
            let Ok(name) = entry.file_name().into_string() else { continue };
            let path = if folder.is_empty() { name } else { format!("{folder}/{name}") };
            if entry.file_type()?.is_dir() { folders.push(path) } else { found.push(path) }
        }
    }
    found.sort();
    Ok(found)
}

/// A free name for a cut-off file, short enough for Linux.
pub fn aside(root: &Path, path: &str) -> String {
    let (folder, name) = path.rsplit_once('/').map_or(("", path), |(f, n)| (f, n));
    let mut end = name.len().min(230);
    while !name.is_char_boundary(end) {
        end -= 1;
    }
    let slash = if folder.is_empty() { "" } else { "/" };
    let mut to = format!("{folder}{slash}{}{UNFINISHED}", &name[..end]);
    let mut n = 1;
    while root.join(&to).exists() {
        n += 1;
        to = format!("{folder}{slash}{}{UNFINISHED}{n}", &name[..end]);
    }
    to
}

/// Gives cut-off files their new name. Call before anything writes.
pub fn recover(root: &Path) -> io::Result<()> {
    for path in walk(root)? {
        if is_marked(&root.join(&path)) && !path.contains(UNFINISHED) {
            rename(root, &path, &aside(root, &path))?;
        }
    }
    Ok(())
}

/// Files that are not on Telegram yet: disk name and path, size, and why.
pub fn waiting() -> super::Result<Vec<(String, u64, &'static str)>> {
    let (root, mut list) = (root()?, Vec::new());
    let Ok(entries) = fs::read_dir(&root) else { return Ok(list) };
    for entry in entries {
        let dir = entry?.path();
        if !dir.is_dir() {
            continue;
        }
        let name = fs::read_to_string(dir.with_extension("name")).unwrap_or_else(|_| "?".into());
        for path in walk(&dir)? {
            let local = dir.join(&path);
            let size = fs::metadata(&local).map_or(0, |m| m.len());
            let why = match () {
                _ if is_marked(&local) && path.contains(UNFINISHED) => "cut off; rename it to upload it anyway, or delete it",
                _ if is_marked(&local) => "being written",
                _ if size == 0 => "empty; stays on this PC",
                _ => "waiting for upload",
            };
            list.push((format!("{name}:{path}"), size, why));
        }
    }
    list.sort();
    Ok(list)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keeps_cut_off_files_apart() {
        let root = std::env::temp_dir().join(format!("telemount-test-{}", std::process::id()));
        let file = create(&root.join("a/b/cut.txt")).unwrap();
        file.write_all_at(b"half", 0).unwrap();
        create(&root.join("a/whole.txt")).unwrap();
        mark(&root.join("a/whole.txt"), false).unwrap();
        recover(&root).unwrap();
        recover(&root).unwrap(); // a second start changes nothing
        assert_eq!(walk(&root).unwrap(), ["a/b/cut.txt.unfinished", "a/whole.txt"]);
        assert!(is_marked(&root.join("a/b/cut.txt.unfinished")));
        assert_eq!(read(&file, 1, 100).unwrap(), b"alf");
        rename(&root, "a/b/cut.txt.unfinished", "c").unwrap();
        assert!(!root.join("a/b").exists() && root.join("a").exists());
        remove(&root, "a/whole.txt").unwrap();
        assert!(!root.join("a").exists());
        remove(&root, "c").unwrap();
        let long = "é".repeat(127);
        create(&root.join(&long)).unwrap();
        create(&root.join(aside(&root, &long))).unwrap();
        recover(&root).unwrap();
        let names = walk(&root).unwrap();
        assert!(names.iter().filter(|n| n.contains(UNFINISHED)).count() == 2 && !names.contains(&long));
        fs::remove_dir_all(&root).unwrap();
    }
}
