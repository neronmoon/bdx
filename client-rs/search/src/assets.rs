//! Files that a client keeps whole: the dictionary and the table of titles. assets.json of the copy names them with their
//! hashes; they are fetched beside the search, and one a few days old is good enough.

use anyhow::{bail, Result};
use bdx_cdn::Cdn;
use serde_json::Value;
use sha2::Digest;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

const FRESH: Duration = Duration::from_secs(7 * 86400);

type Cell<T> = Arc<(Mutex<Option<Option<Arc<T>>>>, Condvar)>;

/// Something that may still be on its way.
pub(crate) struct Asset<T>(Cell<T>);

impl<T: Send + Sync + 'static> Asset<T> {
    fn ready(v: Option<T>) -> Asset<T> { Asset(Arc::new((Mutex::new(Some(v.map(Arc::new))), Condvar::new()))) }

    /// The thing itself, waiting for it at most this long; None: there is none, or not yet.
    pub fn get(&self, wait: Duration) -> Option<Arc<T>> {
        let end = Instant::now() + wait;
        let mut g = self.0 .0.lock().unwrap();
        while g.is_none() {
            let left = end.saturating_duration_since(Instant::now());
            if left.is_zero() { return None; }
            g = self.0 .1.wait_timeout(g, left).unwrap().0;
        }
        g.clone().unwrap()
    }

    /// kind: its name in assets.json. $BDX_<KIND>: a local file instead of it (empty: none).
    pub fn start(kind: &'static str, cdn: Arc<Cdn>, open: fn(&Path) -> Result<T>) -> Asset<T> {
        if let Some(p) = std::env::var_os(format!("BDX_{}", kind.to_uppercase())) {
            if p.is_empty() { return Self::ready(None); }
            return Self::ready(open(Path::new(&p)).map_err(|e| eprintln!("bdx: {kind}: {e}")).ok());
        }
        let dir = dir();
        let old = have(&dir, kind);
        if let Some(v) = old.iter().filter(|p| p.metadata().and_then(|m| m.modified()).is_ok_and(|t| t.elapsed().is_ok_and(|a| a < FRESH))).find_map(|p| open(p).ok()) { return Self::ready(Some(v)); }
        let me = Asset(Cell::<T>::default());
        let cell = me.0.clone();
        std::thread::spawn(move || {
            let new = (|| {
                let list: Value = serde_json::from_slice(&get(&cdn, "assets.json")?)?;
                let e = &list[kind];
                let (Some(file), Some(sha)) = (e["file"].as_str(), e["sha256"].as_str().filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit()))) else { bail!("no {kind} in this copy") };
                let path = dir.join(format!("{kind}-{}", &sha[..24]));
                if open(&path).is_err() { fetch(&cdn, file, sha, &path)?; } else { let _ = std::fs::File::options().append(true).open(&path).and_then(|f| f.set_modified(std::time::SystemTime::now())); }
                Ok((open(&path)?, path))
            })();
            let v = match new {
                Ok((v, path)) => { for p in old.iter().filter(|p| **p != path) { let _ = std::fs::remove_file(p); } Some(v) }
                Err(_) => old.iter().find_map(|p| open(p).ok()),
            };
            *cell.0.lock().unwrap() = Some(v.map(Arc::new));
            cell.1.notify_all();
        });
        me
    }
}

fn dir() -> PathBuf {
    match std::env::var_os("BDX_ASSETS").filter(|v| !v.is_empty()) {
        Some(v) => v.into(),
        None => bt::os::home().join(".cache/bdx/words"),
    }
}

/// Versions on the disk, the newest first.
fn have(dir: &Path, kind: &str) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(dir).into_iter().flatten().flatten().map(|e| e.path())
        .filter(|p| p.extension().is_none() && p.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with(&format!("{kind}-")))).collect();
    v.sort_by_key(|p| std::cmp::Reverse(p.metadata().and_then(|m| m.modified()).ok()));
    v
}

fn get(cdn: &Cdn, file: &str) -> Result<Vec<u8>> {
    let mut n = 0;
    loop { match cdn.file(file) { Err(_) if n < 3 => { n += 1; std::thread::sleep(Duration::from_millis(300 << n)); } r => return r } }
}

fn fetch(cdn: &Cdn, file: &str, sha: &str, to: &Path) -> Result<()> {
    let z = get(cdn, file)?;
    if crate::hex(&sha2::Sha256::digest(&z)) != sha { bail!("{file}: content does not match its hash"); }
    let b = zstd::decode_all(&z[..])?;
    std::fs::create_dir_all(to.parent().unwrap())?;
    let tmp = to.with_extension(format!("tmp{}", std::process::id()));
    std::fs::write(&tmp, b).and_then(|_| std::fs::rename(&tmp, to)).inspect_err(|_| { let _ = std::fs::remove_file(&tmp); })?;
    Ok(())
}
