//! A .torrent of a file or a folder, naming the hash of its description, which the network keeps (info.bdx.d).
use anyhow::{ensure, Context, Result};
use bdx_index::bencode::B;
use sha1::{Digest, Sha1};
use std::io::Read;
use std::path::{Path, PathBuf};

pub fn walk(dir: &Path, pre: &[String], out: &mut Vec<(PathBuf, Vec<String>)>) -> Result<()> {
    let mut v: Vec<_> = std::fs::read_dir(dir)?.collect::<std::io::Result<_>>()?;
    v.sort_by_key(|e| e.file_name());
    for e in v {
        let t = e.file_type()?;
        let name = e.file_name().into_string().ok().context("a name that is not Unicode")?;
        // hidden files of the system are nobody's business; links could lead anywhere
        if name.starts_with('.') || t.is_symlink() { continue; }
        let p = [pre, &[name]].concat();
        if t.is_dir() { walk(&e.path(), &p, out)?; } else { out.push((e.path(), p)); }
    }
    Ok(())
}

/// Pieces so large that there are at most two thousand of them.
fn piece(size: u64) -> u64 { let mut p = 1 << 18; while size / p > 2000 && p < 16 << 20 { p *= 2; } p }

/// The bytes of the .torrent, its hash and size.
pub fn make(path: &Path, text: Option<&str>, trackers: &[String]) -> Result<(Vec<u8>, [u8; 20], u64)> {
    let name = path.canonicalize()?.file_name().and_then(|n| n.to_str()).context("no name")?.to_string();
    let one = path.is_file();
    let mut files = vec![];
    if one { files.push((path.to_path_buf(), vec![name.clone()])); } else { walk(path, &[], &mut files)?; }
    let sizes = files.iter().map(|f| Ok(std::fs::metadata(&f.0)?.len())).collect::<Result<Vec<_>>>()?;
    let size: u64 = sizes.iter().sum();
    ensure!(size > 0, "nothing to share");
    let len = piece(size);
    let (mut pieces, mut buf, mut n) = (vec![], vec![0; len as usize], 0);
    for (f, size) in files.iter().zip(&sizes) {
        // no more than the size that goes into the list, even if the file grows meanwhile
        let mut r = std::fs::File::open(&f.0)?.take(*size);
        let mut had = 0;
        loop {
            let k = r.read(&mut buf[n..])?;
            if k == 0 { break; }
            (n, had) = (n + k, had + k as u64);
            if n == buf.len() { pieces.extend(Sha1::digest(&buf)); n = 0; }
        }
        ensure!(had == *size, "{} is changing", f.0.display());
    }
    if n > 0 { pieces.extend(Sha1::digest(&buf[..n])); }
    let mut info = B::dict([("name", B::str(&name)), ("piece length", B::Int(len as i64)), ("pieces", B::Bytes(pieces))]);
    if one { info.set("length", B::Int(size as i64)); } else { info.set("files", B::List(files.iter().zip(&sizes).map(|(f, s)| B::dict([("length", B::Int(*s as i64)), ("path", B::List(f.1.iter().map(B::str).collect()))])).collect())); }
    if let Some(t) = text {
        ensure!(!t.trim().is_empty() && t.len() <= bdx_node::docs::ABOUT_MAX, "a description is up to 64 KB");
        info.set("bdx", B::dict([("d", B::str(sha2::Sha256::digest(t)))]));
    }
    let ih = Sha1::digest(info.encode()).into();
    let mut b = B::dict([("info", info)]);
    if let Some(t) = trackers.first() { b.set("announce", B::str(t)); b.set("announce-list", B::List(trackers.iter().map(|t| B::List(vec![B::str(t)])).collect())); }
    Ok((b.encode(), ih, size))
}

#[cfg(test)]
mod tests {
    #[test]
    fn pieces() { assert_eq!((super::piece(1), super::piece(1 << 30), super::piece(1 << 50)), (1 << 18, 1 << 20, 16 << 20)); }
}
