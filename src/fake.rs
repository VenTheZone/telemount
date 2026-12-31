//! A folder that plays Telegram, for crash tests in a virtual machine. `<id>` has the data and
//! `<id>.cap` the caption. The files `fail`, `flood`, `slow`
//! and `lost` (the message arrives but the answer does not) in it make trouble.
use std::fs;
use std::path::PathBuf;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt};

use crate::index::Item;

pub fn dir() -> Option<PathBuf> {
    std::env::var_os("TD_FAKE").map(PathBuf::from)
}

fn trouble() -> super::Result<()> {
    let dir = dir().unwrap();
    if dir.join("flood").exists() {
        return Err("rpc error 420: FLOOD_WAIT (value: 9000)".into());
    }
    if dir.join("fail").exists() { Err("test: no connection".into()) } else { Ok(()) }
}

pub fn items(only: Option<&[i32]>) -> super::Result<Vec<Item>> {
    trouble()?;
    let dir = dir().unwrap();
    let mut items = Vec::new();
    for entry in fs::read_dir(&dir)? {
        let path = entry?.path();
        if path.extension().is_none_or(|e| e != "cap") {
            continue;
        }
        let id: i32 = path.file_stem().unwrap().to_str().unwrap().parse()?;
        if only.is_some_and(|ids| !ids.contains(&id)) {
            continue;
        }
        let caption = fs::read_to_string(&path)?;
        let size = fs::metadata(path.with_extension(""))?.len();
        let time = fs::metadata(&path)?.modified()?.duration_since(std::time::UNIX_EPOCH)?.as_secs() as i64;
        items.push(Item { id, is_folder: caption.ends_with('/'), caption, fallback: "?".into(), size, date: String::new(), time });
    }
    Ok(items)
}

pub async fn send(data: &mut (impl AsyncRead + Unpin), caption: &str) -> super::Result<i32> {
    trouble()?;
    let dir = dir().unwrap();
    let mut id = 1;
    let mut out = loop {
        match fs::File::create_new(dir.join(id.to_string())) {
            Ok(file) => break file,
            Err(_) => id += 1,
        }
    };
    let mut buffer = vec![0; 1 << 20];
    loop {
        let n = data.read(&mut buffer).await?;
        if n == 0 {
            break;
        }
        std::io::Write::write_all(&mut out, &buffer[..n])?;
        tokio::time::sleep(Duration::from_millis(if dir.join("slow").exists() { 100 } else { 1 })).await;
    }
    trouble()?;
    caption_of(id, caption)?;
    if fs::remove_file(dir.join("lost")).is_ok() {
        return Err("test: the answer got lost".into());
    }
    Ok(id)
}

pub fn read(id: i32) -> super::Result<Vec<u8>> {
    trouble()?;
    Ok(fs::read(dir().unwrap().join(id.to_string()))?)
}

pub async fn lag() {
    if dir().unwrap().join("slow").exists() {
        tokio::time::sleep(Duration::from_secs(2)).await;
    }
}

pub fn caption_of(id: i32, caption: &str) -> super::Result<()> {
    trouble()?;
    let dir = dir().unwrap();
    fs::write(dir.join("new"), caption)?;
    Ok(fs::rename(dir.join("new"), dir.join(format!("{id}.cap")))?)
}

pub fn delete(ids: &[i32]) -> super::Result<()> {
    trouble()?;
    for id in ids {
        fs::remove_file(dir().unwrap().join(format!("{id}.cap")))?;
        fs::remove_file(dir().unwrap().join(id.to_string()))?;
    }
    Ok(())
}
