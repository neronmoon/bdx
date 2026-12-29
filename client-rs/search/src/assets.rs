//! Files of the index that a client keeps whole: the dictionary and the table of titles. The manifest names them with
//! their hashes; they are fetched beside the search, and one a few days old is good enough.

use crate::http::{Counters, Remote, Req};
use anyhow::{anyhow, Result};
use serde_json::Value;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

const FRESH: Duration = Duration::from_secs(7 * 86400);
const PIECE: u64 = 1 << 20;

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

    /// kind: its name in the manifest. $BDX_<KIND>: a local file instead of it (empty: none).
    pub fn start(kind: &'static str, mf: &Value, rem: Option<Remote>, open: fn(&Path) -> Result<T>) -> Asset<T> {
        if let Some(p) = std::env::var_os(format!("BDX_{}", kind.to_uppercase())) {
            if p.is_empty() { return Self::ready(None); }
            return Self::ready(open(Path::new(&p)).map_err(|e| eprintln!("bdx: {kind}: {e}")).ok());
        }
        let e = &mf[kind];
        let (Some(file), Some(sha), Some(bytes), Some(rem)) = (e["file"].as_str(), e["sha256"].as_str().filter(|s| s.len() == 64 && s.bytes().all(|b| b.is_ascii_hexdigit())), e["bytes"].as_u64(), rem) else { return Self::ready(None) };
        let dir = dir();
        let path = dir.join(format!("{kind}-{}", &sha[..24]));
        if let Ok(v) = open(&path) { return Self::ready(Some(v)); }
        let old = others(&dir, kind, &path);
        if let Some(v) = old.iter().filter(|p| p.metadata().and_then(|m| m.modified()).is_ok_and(|t| t.elapsed().is_ok_and(|a| a < FRESH))).find_map(|p| open(p).ok()) { return Self::ready(Some(v)); }
        let me = Asset(Cell::<T>::default());
        let (cell, file, sha) = (me.0.clone(), file.to_string(), sha.to_string());
        std::thread::spawn(move || {
            let v = fetch(&rem, &file, &sha, bytes, &path).and_then(|_| open(&path));
            let v = match v {
                Ok(v) => { for p in others(&dir, kind, &path) { let _ = std::fs::remove_file(p); } Some(v) }
                Err(_) => old.iter().find_map(|p| open(p).ok()),
            };
            *cell.0.lock().unwrap() = Some(v.map(Arc::new));
            cell.1.notify_all();
        });
        me
    }
}

fn dir() -> PathBuf {
    match std::env::var_os("BDX_ROOTS_CACHE").filter(|v| !v.is_empty()) {
        Some(v) => v.into(),
        None => std::env::var_os("HOME").map(PathBuf::from).unwrap_or_else(std::env::temp_dir).join(".cache/bdx/words"),
    }
}

/// Earlier versions, the newest first.
fn others(dir: &Path, kind: &str, but: &Path) -> Vec<PathBuf> {
    let mut v: Vec<PathBuf> = std::fs::read_dir(dir).into_iter().flatten().flatten().map(|e| e.path())
        .filter(|p| p != but && p.extension().is_none() && p.file_name().and_then(|n| n.to_str()).is_some_and(|n| n.starts_with(&format!("{kind}-")))).collect();
    v.sort_by_key(|p| std::cmp::Reverse(p.metadata().and_then(|m| m.modified()).ok()));
    v
}

fn fetch(rem: &Remote, file: &str, sha: &str, bytes: u64, to: &Path) -> Result<()> {
    if bytes > 200 << 20 { return Err(anyhow!("{file}: too big")); }
    let reqs: Vec<Req> = (0..bytes.div_ceil(PIECE)).map(|i| (file.to_string(), i * PIECE, Some(PIECE.min(bytes - i * PIECE)))).collect();
    let z = rem.round(&reqs, &mut Counters::default())?.concat();
    if crate::sha256_hex(&z) != sha { return Err(anyhow!("{file}: content does not match its hash")); }
    let b = zstd::decode_all(&z[..])?;
    std::fs::create_dir_all(to.parent().unwrap())?;
    let tmp = to.with_extension(format!("tmp{}", std::process::id()));
    std::fs::write(&tmp, b).and_then(|_| std::fs::rename(&tmp, to)).inspect_err(|_| { let _ = std::fs::remove_file(&tmp); })?;
    Ok(())
}
