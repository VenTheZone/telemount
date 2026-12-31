//! Turns the messages of a disk into a file tree. The caption is the path, as in teleDisk.
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

pub const MIB: u64 = 1024 * 1024;
/// Files above this are split, because Telegram rejects single files over 2000 MiB.
pub const SPLIT_ABOVE: u64 = 1920 * MIB;
pub const PART_SIZE: u64 = 1024 * MIB;
const MAX_CAPTION: usize = 1024;

/// One message that carries media.
pub struct Item {
    pub id: i32,
    pub caption: String,
    /// Used when the caption is not a usable path, for example files sent from a phone.
    pub fallback: String,
    pub is_folder: bool,
    pub size: u64,
    pub date: String,
    /// Upload time in Unix seconds.
    pub time: i64,
}

/// One Telegram message of a file.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Part {
    pub id: i32,
    pub size: u64,
}

#[derive(Debug)]
pub struct File {
    pub path: String,
    pub parts: BTreeMap<u32, Part>,
    pub total: Option<u32>,
    pub size: u64,
    pub date: String,
    pub time: i64,
}

impl File {
    /// Message id of the first part.
    #[cfg(target_os = "linux")]
    pub fn id(&self) -> i32 {
        self.parts.values().next().map_or(0, |p| p.id)
    }

    pub fn complete(&self) -> bool {
        self.total.is_none_or(|n| self.parts.len() == n as usize)
    }
}

// ponytail: every command reads the whole disk into memory; add a local cache if disks get huge.
#[derive(Default)]
pub struct Index {
    pub files: Vec<File>,
    /// Folder marker messages: path and message id.
    pub folders: Vec<(String, i32)>,
}

pub enum Target<'a> {
    File(&'a File),
    Folder(Vec<&'a File>, Vec<&'a (String, i32)>),
}

/// Normalises a remote path. `None` means it could escape the download folder.
pub fn clean(path: &str) -> Option<String> {
    let path = path.replace('\\', "/");
    let mut out = Vec::new();
    for part in path.split('/') {
        match part {
            "" | "." => {}
            ".." => return None,
            p if p.contains('\0') => return None,
            p => out.push(p),
        }
    }
    Some(out.join("/"))
}

/// Whether Windows can store a file or folder with this name.
pub fn fits_windows(name: &str) -> bool {
    let device = name.split('.').next().unwrap().trim_end().to_uppercase();
    let numbered = device.strip_prefix("COM").or(device.strip_prefix("LPT"));
    let device = matches!(&*device, "CON" | "PRN" | "AUX" | "NUL" | "CONIN$" | "CONOUT$")
        || numbered.is_some_and(|n| n.chars().count() == 1 && n.chars().all(|c| c.is_ascii_digit() || "¹²³".contains(c)));
    !device && !name.ends_with(['.', ' ']) && !name.contains(|c: char| c < ' ' || r#"<>:"|?*\/"#.contains(c))
}

pub fn part_caption(path: &str, part: u32, total: u32) -> String {
    format!("{path}._part_({part}-{total})")
}

pub fn parse_part(caption: &str) -> Option<(&str, u32, u32)> {
    let (base, rest) = caption.strip_suffix(')')?.rsplit_once("._part_(")?;
    let (part, total) = rest.split_once('-')?;
    let (part, total) = (part.parse().ok()?, total.parse().ok()?);
    (!base.is_empty() && part >= 1 && part <= total).then_some((base, part, total))
}

/// Checks that a path we are about to write will read back as the same path.
pub fn check_new(path: &str) -> Result<(), String> {
    if path.is_empty() || path.contains('\\') || clean(path).as_deref() != Some(path) {
        return Err(format!("unsupported name: {path:?}"));
    }
    if path.trim() != path {
        return Err(format!("name starts or ends with a space: {path:?}"));
    }
    if parse_part(path).is_some() {
        return Err(format!("name looks like a split part: {path:?}"));
    }
    if part_caption(path, 9999, 9999).encode_utf16().count() > MAX_CAPTION {
        return Err(format!("path is too long for Telegram: {path:?}"));
    }
    Ok(())
}

/// Byte ranges to upload: `(offset, length)`.
pub fn split(size: u64) -> Vec<(u64, u64)> {
    if size <= SPLIT_ABOVE {
        return vec![(0, size)];
    }
    (0..size.div_ceil(PART_SIZE))
        .map(|i| (i * PART_SIZE, PART_SIZE.min(size - i * PART_SIZE)))
        .collect()
}

/// After an interrupted backup: true when `new` must become `path`, because the disk has no
/// other whole copy. False when the old version is still whole and `new` can be dropped.
pub fn resume(index: &Index, new: &File, path: &str) -> bool {
    match index.file(path) {
        None => true,
        Some(old) if old.complete() => false,
        Some(_) => new.complete() || !index.blocked(new, path),
    }
}

pub fn under<'a>(path: &'a str, dir: &str) -> Option<&'a str> {
    if dir.is_empty() {
        return Some(path);
    }
    path.strip_prefix(dir)?.strip_prefix('/')
}

impl Index {
    pub fn build(mut items: Vec<Item>) -> Self {
        // Oldest first, so an existing name does not change when a duplicate arrives.
        items.sort_by_key(|i| i.id);
        let mut index = Index::default();
        let mut open: HashMap<(String, u32), usize> = HashMap::new();
        let mut names = HashSet::new();
        for item in items {
            let path = clean(&item.caption)
                .filter(|p| !p.is_empty())
                .or_else(|| clean(&item.fallback).filter(|p| !p.is_empty()))
                .unwrap_or_else(|| format!("file_{}", item.id));
            if item.is_folder {
                index.folders.push((path, item.id));
                continue;
            }
            let message = Part { id: item.id, size: item.size };
            let (base, part, total) = match parse_part(&path) {
                Some((b, p, n)) => (b.to_string(), p, Some(n)),
                None => (path, 1, None),
            };
            if let Some(n) = total
                && let Some(&i) = open.get(&(base.clone(), n))
                && !index.files[i].parts.contains_key(&part)
            {
                let file = &mut index.files[i];
                file.parts.insert(part, message);
                file.size += item.size;
                continue;
            }
            let mut name = base.clone();
            while !names.insert(name.clone()) {
                name = format!("{name}~{}", item.id);
            }
            if let Some(n) = total {
                open.insert((base, n), index.files.len());
            }
            index.files.push(File {
                path: name,
                parts: BTreeMap::from([(part, message)]),
                total,
                size: item.size,
                date: item.date,
                time: item.time,
            });
        }
        index
    }

    pub fn file(&self, path: &str) -> Option<&File> {
        self.files.iter().find(|f| f.path == path)
    }

    /// True when moving `file` to `to` would collide. Missing parts of the same split file
    /// do not collide, so an interrupted move can be run again.
    pub fn blocked(&self, file: &File, to: &str) -> bool {
        self.files.iter().filter(|f| f.path == to).any(|f| {
            file.total.is_none() || f.total != file.total || f.parts.keys().any(|p| file.parts.contains_key(p))
        })
    }

    /// A trailing slash asks for the folder when a file has the same name.
    pub fn find(&self, path: &str) -> Option<Target<'_>> {
        let clean = clean(path)?;
        if !path.ends_with('/')
            && let Some(f) = self.files.iter().find(|f| f.path == clean)
        {
            return Some(Target::File(f));
        }
        let files: Vec<_> = self.files.iter().filter(|f| under(&f.path, &clean).is_some()).collect();
        let marks: Vec<_> = self
            .folders
            .iter()
            .filter(|(p, _)| *p == clean || under(p, &clean).is_some())
            .collect();
        (clean.is_empty() || !files.is_empty() || !marks.is_empty())
            .then_some(Target::Folder(files, marks))
    }

    /// Direct children of a folder: subfolder names and files.
    pub fn list(&self, dir: &str) -> (BTreeSet<&str>, Vec<&File>) {
        let mut dirs = BTreeSet::new();
        let mut files = Vec::new();
        for (path, _) in &self.folders {
            if let Some(rest) = under(path, dir) {
                dirs.insert(rest.split('/').next().unwrap());
            }
        }
        for file in &self.files {
            match under(&file.path, dir).map(|rest| rest.split_once('/')) {
                Some(Some((sub, _))) => {
                    dirs.insert(sub);
                }
                Some(None) => files.push(file),
                None => {}
            }
        }
        files.sort_by(|a, b| a.path.cmp(&b.path));
        (dirs, files)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(id: i32, caption: &str) -> Item {
        Item {
            id,
            caption: caption.into(),
            fallback: "fallback.bin".into(),
            is_folder: caption.ends_with('/'),
            size: 10,
            date: String::new(),
            time: 0,
        }
    }

    #[test]
    fn paths_cannot_escape() {
        assert_eq!(clean("/a//./b\\c").as_deref(), Some("a/b/c"));
        assert_eq!(clean(".bashrc").as_deref(), Some(".bashrc"));
        assert_eq!(clean("a/../../etc/passwd"), None);
        assert_eq!(clean("..\\x"), None);
        let index = Index::build(vec![item(1, "../../evil"), item(2, "")]);
        assert_eq!(index.files[0].path, "fallback.bin");
        assert_eq!(index.files[1].path, "fallback.bin~2");
    }

    #[test]
    fn knows_windows_names() {
        for good in ["a.txt", "console.log", "COM10", ".bashrc", "ünï 日本", "nullable"] {
            assert!(fits_windows(good), "{good}");
        }
        for bad in ["C:", "C:evil.exe", "a.txt:stream", "nul", "Con.txt", "aux .x", "com1.log", "LPT¹", "a.", "a ", "a\\b", "a?", "a\nb"] {
            assert!(!fits_windows(bad), "{bad:?}");
        }
    }

    #[test]
    fn names_round_trip() {
        assert!(check_new("a/b.txt").is_ok());
        for bad in ["", "a\\b", "../a", "a//b", " a", "x._part_(1-2)"] {
            assert!(check_new(bad).is_err(), "{bad:?}");
        }
        assert!(check_new(&"x".repeat(1100)).is_err());
        assert_eq!(parse_part(&part_caption("d/f.iso", 2, 3)), Some(("d/f.iso", 2, 3)));
        assert_eq!(parse_part("f._part_(4-3)"), None);
        assert_eq!(parse_part("f._part_(0-3)"), None);
    }

    #[test]
    fn splits_cover_the_file() {
        assert_eq!(split(SPLIT_ABOVE).len(), 1);
        for size in [SPLIT_ABOVE + 1, 2 * PART_SIZE, 3 * PART_SIZE + 7] {
            let parts = split(size);
            let mut end = 0;
            for (offset, len) in &parts {
                assert_eq!(*offset, end);
                assert!(*len > 0 && *len <= PART_SIZE);
                end += len;
            }
            assert_eq!(end, size);
        }
    }

    #[test]
    fn groups_parts_and_duplicates() {
        // Newest first, as Telegram returns them; the parts were sent twice.
        let index = Index::build(vec![
            item(6, "d/f._part_(2-2)"),
            item(5, "d/f._part_(1-2)"),
            item(4, "d/f._part_(2-2)"),
            item(3, "d/f._part_(1-2)"),
            item(2, "g._part_(1-3)"),
        ]);
        let parts = |a, b| BTreeMap::from([(1, Part { id: a, size: 10 }), (2, Part { id: b, size: 10 })]);
        assert_eq!(index.files.len(), 3);
        assert!(!index.files[0].complete());
        assert_eq!(index.files[1].parts, parts(3, 4));
        assert_eq!(index.files[2].parts, parts(5, 6));
        assert_eq!(index.files[2].path, "d/f~5");
        assert!(index.files[1].complete() && index.files[2].complete());
    }

    #[test]
    fn interrupted_move_can_resume() {
        let index = Index::build(vec![item(1, "new._part_(1-3)"), item(2, "old._part_(2-3)"), item(3, "old._part_(3-3)"), item(4, "x")]);
        let old = index.files.iter().find(|f| f.path == "old").unwrap();
        assert!(!index.blocked(old, "new"));
        assert!(!index.blocked(old, "free"));
        assert!(index.blocked(old, "x"));
        assert!(index.blocked(old, "old"));
    }

    #[test]
    fn interrupted_backup_keeps_the_whole_copy() {
        let check = |captions: &[&str]| {
            let index = Index::build(captions.iter().enumerate().map(|(i, c)| item(i as i32 + 1, c)).collect());
            resume(&index, index.file("n").unwrap(), "f")
        };
        assert!(check(&["n"])); // old deleted, new not renamed yet
        assert!(!check(&["f", "n"])); // old still whole
        assert!(!check(&["f", "n._part_(1-2)"])); // upload stopped
        assert!(check(&["f._part_(1-2)", "n._part_(2-2)"])); // rename stopped
        assert!(check(&["f._part_(2-2)", "n"])); // delete stopped
    }

    #[test]
    fn finds_and_lists() {
        let index = Index::build(vec![item(1, "a/x"), item(2, "ab/y"), item(3, "a/s/z"), item(4, "e/"), item(5, "a")]);
        let Some(Target::Folder(files, _)) = index.find("a/") else { panic!() };
        assert_eq!(files.iter().map(|f| f.path.as_str()).collect::<Vec<_>>(), ["a/x", "a/s/z"]);
        assert!(matches!(index.find("a"), Some(Target::File(_))));
        assert!(matches!(index.find("e"), Some(Target::Folder(..))));
        assert!(index.find("nope").is_none());
        let (dirs, files) = index.list("");
        assert_eq!(dirs.into_iter().collect::<Vec<_>>(), ["a", "ab", "e"]);
        assert_eq!(files.len(), 1);
    }
}
