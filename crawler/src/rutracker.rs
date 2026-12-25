//! RuTracker as a source of infohashes (source.rs does the rest); no account is needed.
//! Its public API has a static file per forum with every topic's infohash and seeder count, and its HTTP tracker gives
//! peers for any of them. Measured 2026-12-25: 2.77 M topics, we had metadata of 23 %, and 88 % of a sample gave it.
//! A few forums are in memory at a time; the forums done are kept in a file, so a restart goes on from there.

use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::Duration;

const API: &str = "https://api.rutracker.cc/v1/static/";
/// its tracker, as in its magnet links: refuses port 0 and adds a made-up peer to every reply
pub const ANN: &str = "http://bt.t-ru.org/ann?magnet";
pub const ANN_OPT: crate::source::HttpOpt = crate::source::HttpOpt { port: 1, decoy: true };

#[derive(Default)]
pub struct Stats { pub forums: AtomicU64, pub topics: AtomicU64, pub wanted: AtomicU64, pub errors: AtomicU64 }

pub struct Rt { pub http: reqwest::Client, done_path: String,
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

impl Rt {
    pub fn new(done_path: String) -> std::io::Result<Rt> {
        let http = reqwest::Client::builder().timeout(Duration::from_secs(20)).user_agent("dht-crawler").build().map_err(std::io::Error::other)?;
        let path = format!("{done_path}.tried");
        let old = std::fs::read(&path).unwrap_or_default();
        let f = std::fs::OpenOptions::new().create(true).append(true).open(&path)?;
        // a record cut by a kill
        f.set_len((old.len() / 20 * 20) as u64)?;
        let set = old.chunks_exact(20).map(|c| c.try_into().unwrap()).collect();
        Ok(Rt { http, done_path, tried: Mutex::new((set, f)), stats: Stats::default() })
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

    pub fn report(&self) -> String {
        let g = |a: &AtomicU64| a.load(Relaxed);
        let s = &self.stats;
        format!("forums={} topics={} wanted={} errors={}", g(&s.forums), g(&s.topics), g(&s.wanted), g(&s.errors))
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
        let r = Rt::new(p.clone()).unwrap();
        assert!(r.first_try(&[1; 20]) && !r.first_try(&[1; 20]));
        std::fs::OpenOptions::new().append(true).open(&f).unwrap().set_len(33).unwrap();
        let r = Rt::new(p.clone()).unwrap();
        assert!(!r.first_try(&[1; 20]) && r.first_try(&[2; 20]));
        r.next_forums();
        assert!(Rt::new(p).unwrap().first_try(&[1; 20]));
        let _ = std::fs::remove_file(&f);
    }

    #[test]
    fn reads_forum() {
        let h = "ab".repeat(20).to_uppercase();
        let f = format!(r#"{{"format":{{"topic_id":["tor_status","seeders","info_hash"]}},"result":{{"1":[2,3,"{h}"],"2":[2,0,"{h}"],"3":[2,1,"zz"],"4":null}}}}"#);
        assert_eq!(parse_forum(f.as_bytes()), Some((4, vec![[0xab; 20]])));
        assert_eq!(parse_forum(b"{}"), None);
    }
}
