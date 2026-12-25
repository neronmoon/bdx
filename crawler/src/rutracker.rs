//! RuTracker as a source of infohashes and peers; neither needs an account.
//! Its public API has a static file per forum with every topic's infohash and seeder count, and its HTTP tracker gives
//! peers for any of them. Measured 2026-12-25: 2.77 M topics, we had metadata of 23 %, and 88 % of a sample gave it.
//! A few forums are in memory at a time; the forums done are kept in a file, so a restart goes on from there.

use std::collections::HashSet;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::Duration;

const API: &str = "https://api.rutracker.cc/v1/static/";
const ANN: &str = "http://bt.t-ru.org/ann?magnet";
/// failed announces in a row before a long break
const LOST_MAX: u64 = 20;
pub const BREAK: Duration = Duration::from_secs(300);

#[derive(Default)]
pub struct Stats { pub forums: AtomicU64, pub topics: AtomicU64, pub wanted: AtomicU64, pub announces: AtomicU64, pub empty: AtomicU64, pub peers: AtomicU64, pub errors: AtomicU64, lost: AtomicU64 }

pub struct Rt { http: reqwest::Client, peer_id: [u8; 20], done_path: String,
    /// asked for in the forums being worked on (<done_path>.tried): a restart does not ask for them again
    tried: Mutex<(HashSet<[u8; 20]>, std::fs::File)>,
    pub stats: Stats }

fn hex20(s: &str) -> Option<[u8; 20]> {
    if s.len() != 40 || !s.is_ascii() { return None; }
    let mut h = [0u8; 20];
    for (i, b) in h.iter_mut().enumerate() { *b = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).ok()?; }
    Some(h)
}

/// Infohashes of a forum file whose topics have seeders; the columns are named in the file itself.
fn parse_forum(b: &[u8]) -> Option<(usize, Vec<[u8; 20]>)> {
    let v: serde_json::Value = serde_json::from_slice(b).ok()?;
    let cols = v["format"]["topic_id"].as_array()?;
    let col = |n: &str| cols.iter().position(|c| c.as_str() == Some(n));
    let (h, s) = (col("info_hash")?, col("seeders")?);
    let t = v["result"].as_object()?;
    Some((t.len(), t.values().filter(|r| r[s].as_i64().unwrap_or(0) > 0).filter_map(|r| hex20(r[h].as_str()?)).collect()))
}

/// Peers of an announce reply (compact), None if it isn't one.
pub fn parse_peers(b: &[u8]) -> Option<Vec<SocketAddr>> {
    let i = b.windows(7).position(|w| w == b"5:peers")? + 7;
    let c = i + b[i..].iter().take(8).position(|x| *x == b':')?;
    let n: usize = std::str::from_utf8(&b[i..c]).ok()?.parse().ok()?;
    let p = b.get(c + 1..(c + 1).checked_add(n)?)?;
    // port 1 is what we announce ourselves
    Some(p.chunks_exact(6).map(|c| SocketAddr::from(([c[0], c[1], c[2], c[3]], u16::from_be_bytes([c[4], c[5]])))).filter(|a| a.port() > 1 && crate::public(a.ip())).collect())
}

impl Rt {
    pub fn new(peer_id: [u8; 20], done_path: String) -> std::io::Result<Rt> {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(20)).user_agent("dht-crawler").build().map_err(std::io::Error::other)?;
        let path = format!("{done_path}.tried");
        let old = std::fs::read(&path).unwrap_or_default();
        let f = std::fs::OpenOptions::new().create(true).append(true).open(&path)?;
        // a record cut by a kill
        f.set_len((old.len() / 20 * 20) as u64)?;
        let set = old.chunks_exact(20).map(|c| c.try_into().unwrap()).collect();
        Ok(Rt { http, peer_id, done_path, tried: Mutex::new((set, f)), stats: Stats::default() })
    }

    /// Marks a hash as asked for; false if it was already.
    pub fn first_try(&self, ih: &[u8; 20]) -> bool {
        use std::io::Write;
        let mut t = self.tried.lock().unwrap();
        let new = t.0.insert(*ih);
        if new { let _ = t.1.write_all(ih); }
        new
    }

    /// The forums at hand are finished.
    pub fn next_forums(&self) { let mut t = self.tried.lock().unwrap(); t.0.clear(); let _ = t.1.set_len(0); }

    async fn get(&self, url: &str) -> Option<Vec<u8>> {
        let r = self.http.get(url).send().await.ok()?;
        if !r.status().is_success() { return None; }
        r.bytes().await.ok().map(|b| b.to_vec())
    }

    /// Forums not done yet in this pass; when all are done, a new pass over all of them starts (fresh = true).
    pub async fn forums(&self) -> Option<(bool, Vec<String>)> {
        let v: serde_json::Value = serde_json::from_slice(&self.get(&format!("{API}forum_size")).await?).ok()?;
        let all: Vec<String> = v["result"].as_object()?.iter().filter(|(k, x)| x[0].as_u64().unwrap_or(0) > 0 && k.bytes().all(|c| c.is_ascii_digit())).map(|(k, _)| k.clone()).collect();
        let text = std::fs::read_to_string(&self.done_path).unwrap_or_default();
        let done: HashSet<&str> = text.lines().collect();
        let left: Vec<String> = all.iter().filter(|k| !done.contains(k.as_str())).cloned().collect();
        if !left.is_empty() { return Some((false, left)); }
        let _ = std::fs::remove_file(&self.done_path);
        Some((true, all))
    }

    pub async fn forum(&self, id: &str) -> Option<Vec<[u8; 20]>> {
        let (n, v) = parse_forum(&self.get(&format!("{API}pvc/f/{id}")).await?)?;
        self.stats.topics.fetch_add(n as u64, Relaxed);
        Some(v)
    }

    pub fn done(&self, id: &str) {
        use std::io::Write;
        self.stats.forums.fetch_add(1, Relaxed);
        if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(&self.done_path) { let _ = writeln!(f, "{id}"); }
    }

    /// Peers of one hash. We are taken off the tracker's list right after; port 1, as it refuses 0.
    pub async fn peers(&self, ih: &[u8; 20]) -> Option<Vec<SocketAddr>> {
        let pct = |b: &[u8]| b.iter().map(|x| format!("%{x:02X}")).collect::<String>();
        let url = format!("{ANN}&info_hash={}&peer_id={}&port=1&uploaded=0&downloaded=0&left=1048576&compact=1&numwant=50", pct(ih), pct(&self.peer_id));
        self.stats.announces.fetch_add(1, Relaxed);
        let mut r = self.get(&url).await.and_then(|b| parse_peers(&b));
        let bye = self.get(&format!("{url}&event=stopped")).await.and_then(|b| parse_peers(&b));
        // every reply has a made-up peer; the one to "stopped" has nothing else
        if let (Some(v), Some(b)) = (&mut r, bye) { if b.len() == 1 { v.retain(|a| a.ip() != b[0].ip()); } }
        match &r {
            Some(v) => { self.stats.lost.store(0, Relaxed); self.stats.peers.fetch_add(v.len() as u64, Relaxed); if v.is_empty() { self.stats.empty.fetch_add(1, Relaxed); } }
            None => { self.stats.lost.fetch_add(1, Relaxed); self.stats.errors.fetch_add(1, Relaxed); }
        }
        r
    }

    /// The tracker refuses us or is down: leave it alone for BREAK.
    pub fn gone(&self) -> bool {
        let g = self.stats.lost.load(Relaxed) >= LOST_MAX;
        if g { self.stats.lost.store(0, Relaxed); }
        g
    }

    pub fn report(&self) -> String {
        let g = |a: &AtomicU64| a.load(Relaxed);
        let s = &self.stats;
        format!("forums={} topics={} wanted={} announces={} empty={} peers={} errors={}", g(&s.forums), g(&s.topics), g(&s.wanted), g(&s.announces), g(&s.empty), g(&s.peers), g(&s.errors))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remembers_what_was_asked() {
        let p = std::env::temp_dir().join(format!("bdx-rt-{}", std::process::id())).to_string_lossy().into_owned();
        let f = format!("{p}.tried");
        let _ = std::fs::remove_file(&f);
        let r = Rt::new([0; 20], p.clone()).unwrap();
        assert!(r.first_try(&[1; 20]) && !r.first_try(&[1; 20]));
        std::fs::OpenOptions::new().append(true).open(&f).unwrap().set_len(33).unwrap();
        let r = Rt::new([0; 20], p.clone()).unwrap();
        assert!(!r.first_try(&[1; 20]) && r.first_try(&[2; 20]));
        r.next_forums();
        assert!(Rt::new([0; 20], p).unwrap().first_try(&[1; 20]));
        let _ = std::fs::remove_file(&f);
    }

    #[test]
    fn reads_forum_and_peers() {
        let h = "ab".repeat(20).to_uppercase();
        let f = format!(r#"{{"format":{{"topic_id":["tor_status","seeders","info_hash"]}},"result":{{"1":[2,3,"{h}"],"2":[2,0,"{h}"],"3":[2,1,"zz"],"4":null}}}}"#);
        assert_eq!(parse_forum(f.as_bytes()), Some((4, vec![[0xab; 20]])));
        assert_eq!(parse_forum(b"{}"), None);
        let mut b = b"d8:intervali3339e5:peers18:".to_vec();
        b.extend_from_slice(&[8, 8, 8, 8, 1, 0, 9, 9, 9, 9, 0, 1, 10, 0, 0, 1, 9, 9]);
        b.push(b'e');
        assert_eq!(parse_peers(&b), Some(vec!["8.8.8.8:256".parse().unwrap()]));
        assert_eq!(parse_peers(b"d5:peers99:abce"), None);
        assert_eq!(parse_peers(b"<html>"), None);
    }
}
