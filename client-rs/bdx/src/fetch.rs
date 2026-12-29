//! Playing and downloading a found file with bdx-bt. The same file in other torrents joins in as extra swarms.

use bdx_search::{Hit, Index};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Swarms of one file at most.
const MAX_SWARMS: usize = 32;
/// The index is asked for more copies (same size) of files from this size on: smaller sizes coincide by chance.
const MIN_COPIES: u64 = 50 << 20;

pub struct Net {
    pub rt: tokio::runtime::Handle,
    pub bt: Arc<bt::Session>,
    pub port: u16,
    pub cache: PathBuf,
}

impl Net {
    pub fn torrent(&self, ih: &str) -> Option<Arc<bt::Torrent>> {
        let _g = self.rt.enter();
        bt::unhex(ih).map(|h| self.bt.torrent(h))
    }

    /// Joins the file's swarms and returns its local stream URL. Asks the index (one or two round trips): not for the UI thread.
    pub fn open(&self, idx: Option<&Index>, h: &Hit) -> Option<String> {
        let (ih, fi) = h.torrents.first()?;
        let t = self.torrent(ih)?;
        let mut alts: Vec<(String, u32)> = h.torrents[1..].to_vec();
        if h.size >= 1 << 20 {
            for c in idx.and_then(|i| i.same_size(h.size, 2 * MAX_SWARMS).ok()).unwrap_or_default() {
                let mine = h.torrents.iter().any(|x| x.0 == c.ih);
                if !mine && h.size < MIN_COPIES { continue; }
                if c.ih == *ih { t.add_peers(c.peers.iter().copied()); continue; }
                if !alts.iter().any(|a| a.0 == c.ih) { if alts.len() + 1 >= MAX_SWARMS { continue; } alts.push((c.ih.clone(), c.fi)); }
                if let Some(o) = self.torrent(&c.ih) { o.add_peers(c.peers.iter().copied()); }
            }
        }
        alts.truncate(MAX_SWARMS - 1);
        let q = alts.iter().map(|(a, f)| format!("{a}:{f}")).collect::<Vec<_>>().join(",");
        Some(format!("http://127.0.0.1:{}/stream/{ih}/{fi}{}", self.port, if q.is_empty() { String::new() } else { format!("?alt={q}") }))
    }
}

#[derive(Clone, PartialEq, Debug)]
pub enum State { Running, Saving, Done(PathBuf), Failed(String) }

pub struct Download {
    pub hit: Hit,
    pub state: Mutex<State>,
    pub have: AtomicU64,
    pub rate: AtomicU64,
    pub peers: AtomicU64,
    pub cancel: AtomicBool,
}

impl Download {
    pub fn active(&self) -> bool { matches!(*self.state.lock().unwrap(), State::Running | State::Saving) }
    fn set(&self, s: State) { *self.state.lock().unwrap() = s; }
}

/// A name from a stranger's torrent as a safe file name: no path separators, control characters or leading dots.
pub fn safe_name(n: &str) -> String {
    let s: String = n.rsplit('/').next().unwrap_or("").chars().map(|c| if c.is_control() || "/\\:*?\"<>|".contains(c) { '_' } else { c }).collect();
    let s = s.trim().trim_start_matches('.');
    // file systems allow 255 bytes; keep the extension
    let (stem, ext) = match s.rsplit_once('.') { Some((a, e)) if e.len() <= 10 => (a, format!(".{e}")), _ => (s, String::new()) };
    let mut stem = stem.to_string();
    while stem.len() + ext.len() > 230 { stem.pop(); }
    if stem.is_empty() { "file".to_string() + &ext } else { stem + &ext }
}

pub fn downloads_dir() -> PathBuf {
    let home = PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| ".".into()));
    std::env::var("BDX_DOWNLOADS").ok().or_else(|| {
        let o = std::process::Command::new("xdg-user-dir").arg("DOWNLOAD").output().ok()?;
        Some(String::from_utf8_lossy(&o.stdout).trim().to_string())
    }).filter(|s| !s.is_empty()).map(PathBuf::from).unwrap_or_else(|| home.join("Downloads"))
}

/// Free bytes of the file system holding dir.
pub fn free(dir: &Path) -> Option<u64> {
    let o = std::process::Command::new("df").args(["-P", "-k"]).arg(dir).output().ok()?;
    String::from_utf8_lossy(&o.stdout).lines().nth(1)?.split_whitespace().nth(3)?.parse::<u64>().ok().map(|k| k * 1024)
}

/// dir/name, or dir/name (2) ... when another file has the name.
fn free_path(dir: &Path, name: &str) -> PathBuf {
    let (stem, ext) = match name.rsplit_once('.') { Some((a, e)) => (a.to_string(), format!(".{e}")), None => (name.to_string(), String::new()) };
    (1..).map(|i| if i == 1 { dir.join(name) } else { dir.join(format!("{stem} ({i}){ext}")) }).find(|p| !p.exists()).unwrap()
}

/// Reads the stream to nowhere: that is what makes every swarm of the file work on it.
fn pump(url: &str, size: u64, stop: &AtomicBool) -> std::io::Result<()> {
    let rest = url.strip_prefix("http://").unwrap_or(url);
    let (host, path) = rest.split_once('/').unwrap_or((rest, ""));
    let mut c = std::net::TcpStream::connect(host)?;
    c.set_read_timeout(Some(Duration::from_secs(1)))?;
    write!(c, "GET /{path} HTTP/1.1\r\nHost: {host}\r\nRange: bytes=0-{}\r\nConnection: close\r\n\r\n", size.saturating_sub(1))?;
    let mut buf = vec![0u8; 256 << 10];
    let (mut got, mut head) = (0u64, false);
    while !stop.load(Relaxed) && got < size {
        match c.read(&mut buf) {
            Ok(0) => break,
            Ok(n) if head => got += n as u64,
            // the response head is short and comes in one write
            Ok(n) => { head = true; got += buf[..n].windows(4).position(|w| w == b"\r\n\r\n").map_or(0, |i| n - i - 4) as u64; }
            Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// Downloads a file into dir in the background: every piece is checked against the torrent's hashes before it is saved.
pub fn download(net: Arc<Net>, idx: Option<Arc<Index>>, hit: Hit, dir: PathBuf) -> Arc<Download> {
    let d = Arc::new(Download { hit, state: Mutex::new(State::Running), have: 0.into(), rate: 0.into(), peers: 0.into(), cancel: AtomicBool::new(false) });
    let x = d.clone();
    std::thread::spawn(move || {
        let r = run(&net, idx.as_deref(), &x, &dir);
        x.set(match r { Ok(p) => State::Done(p), Err(e) => State::Failed(e) });
    });
    d
}

fn run(net: &Net, idx: Option<&Index>, d: &Download, dir: &Path) -> Result<PathBuf, String> {
    let (ih, fi) = d.hit.torrents.first().cloned().ok_or("no torrent")?;
    let fi = fi as usize;
    std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    // blocks are kept in the cache until the file is complete, then copied: both need room
    let need = 2 * d.hit.size + (512 << 20);
    if free(dir).is_some_and(|f| f < need) { return Err(format!("needs {} free, not enough space", crate::human(need))); }
    let url = net.open(idx, &d.hit).ok_or("bad infohash")?;
    if d.cancel.load(Relaxed) { return Err("cancelled".to_string()); }
    let t = net.torrent(&ih).ok_or("bad infohash")?;
    let stop = Arc::new(AtomicBool::new(false));
    let size = d.hit.size;
    {
        let stop = stop.clone();
        std::thread::spawn(move || while !stop.load(Relaxed) { let _ = pump(&url, size, &stop); std::thread::sleep(Duration::from_secs(1)); });
    }
    let mut at = (t.clone(), fi);
    let mut last = (0u64, Instant::now());
    let r = loop {
        std::thread::sleep(Duration::from_millis(300));
        if d.cancel.load(Relaxed) { break Err("cancelled".to_string()); }
        // the copy is kept by the swarm that answered first
        if let Some(x) = net.bt.holder(&t.ih, fi) { at = x; }
        let s = at.0.status(Some(at.1));
        d.have.store(s.have, Relaxed);
        d.rate.store(s.rate as u64, Relaxed);
        d.peers.store(s.peers as u64, Relaxed);
        if s.have > last.0 { last = (s.have, Instant::now()); }
        if s.meta {
            if s.size != size { break Err("the torrent has another file at this place".to_string()); }
            // verified pieces only
            if s.have >= size { break Ok(()); }
        }
        if last.1.elapsed() > Duration::from_secs(900) { break Err("no peer has sent anything for 15 min".to_string()); }
    };
    stop.store(true, Relaxed);
    r?;
    d.set(State::Saving);
    let part = dir.join(format!(".{}.bdx-part", safe_name(&d.hit.name)));
    let copied = (|| -> std::io::Result<()> {
        let mut f = std::fs::File::create(&part)?;
        let mut buf = vec![0u8; 1 << 20];
        let mut pos = 0u64;
        while pos < size {
            let n = at.0.read_cached(at.1, pos, &mut buf);
            if n == 0 { return Err(std::io::Error::other("cached data is gone")); }
            f.write_all(&buf[..n])?;
            pos += n as u64;
        }
        f.sync_all()
    })();
    if let Err(e) = copied { let _ = std::fs::remove_file(&part); return Err(e.to_string()); }
    let to = free_path(dir, &safe_name(&d.hit.name));
    std::fs::rename(&part, &to).map_err(|e| e.to_string())?;
    Ok(to)
}

/// Drops cached torrents not touched for a week.
pub fn clean_cache(cache: &Path) {
    for e in std::fs::read_dir(cache).into_iter().flatten().flatten() {
        let old = e.metadata().and_then(|m| m.modified()).ok().and_then(|t| t.elapsed().ok()).is_some_and(|a| a > Duration::from_secs(7 * 86400));
        if old && e.file_name().to_str().is_some_and(|n| n.len() == 40) { let _ = std::fs::remove_dir_all(e.path()); }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn names_are_safe() {
        assert_eq!(safe_name("../../etc/passwd"), "passwd");
        assert_eq!(safe_name(".bashrc"), "bashrc");
        assert_eq!(safe_name("a\u{1b}[31m:b.mkv"), "a_[31m_b.mkv");
        assert_eq!(safe_name(".."), "file");
        assert!(safe_name(&("я".repeat(300) + ".flac")).len() <= 230);
        assert!(safe_name(&("я".repeat(300) + ".flac")).ends_with(".flac"));
    }
}
