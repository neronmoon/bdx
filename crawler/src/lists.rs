//! Public trackers that give away their whole list: GET /scrape without a hash answers with every infohash they know and
//! how many seeders and leechers it has (opentracker's "full scrape").
//! Measured 2026-12-25: 14 of 102 trackers do, up to 1.7 M hashes each; a third to a half of the seeded ones had no
//! metadata here, and one try with the tracker's peers got it for 10 to 40 % of them.

use std::collections::HashSet;
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::Duration;

/// hashes of a tracker worked on before its list is read again: by then hours old
pub const CAP: usize = 150_000;
/// a hash that gave nothing is asked for again in the next round of this length
const ROUND_SECS: u64 = 24 * 3600;
/// one entry is ~70 bytes, more with a name; what is cut off by the end of a chunk is shorter than this
const ENTRY_MAX: usize = 1024;

#[derive(Default)]
pub struct Stats { pub lists: AtomicU64, pub seen: AtomicU64, pub alive: AtomicU64, pub wanted: AtomicU64, pub nopeers: AtomicU64, pub errors: AtomicU64 }

/// Reads a full scrape piece by piece: "20:<hash>d8:completei1e10:downloadedi2e10:incompletei3ee".
#[derive(Default)]
pub struct Parser { buf: Vec<u8> }

fn num(b: &[u8], key: &[u8]) -> Option<(u64, usize)> {
    let r = b.strip_prefix(key)?;
    let n = r.iter().take(20).position(|c| *c == b'e')?;
    Some((std::str::from_utf8(&r[..n]).ok()?.parse().ok()?, key.len() + n + 1))
}

/// (hash, seeders, leechers) of the entry at the start of b, and its length.
fn entry(b: &[u8]) -> Option<([u8; 20], u64, u64, usize)> {
    let r = b.strip_prefix(b"20:")?;
    let ih = r.get(..20)?.try_into().ok()?;
    let (s, a) = num(&r[20..], b"d8:completei")?;
    // some leave this one out
    let d = num(&r[20 + a..], b"10:downloadedi").map_or(0, |x| x.1);
    let (l, i) = num(&r[20 + a + d..], b"10:incompletei")?;
    // some add the torrent's name
    let t = &r[20 + a + d + i..];
    let n = match t.strip_prefix(b"4:name") {
        Some(x) => { let c = x.iter().take(5).position(|c| *c == b':')?; 6 + c + 1 + std::str::from_utf8(&x[..c]).ok()?.parse::<usize>().ok()? }
        None => 0,
    };
    if t.get(n) != Some(&b'e') { return None; }
    Some((ih, s, l, 3 + 20 + a + d + i + n + 1))
}

impl Parser {
    pub fn push(&mut self, b: &[u8], mut f: impl FnMut([u8; 20], u64, u64)) {
        self.buf.extend_from_slice(b);
        let mut i = 0;
        while i < self.buf.len() {
            match entry(&self.buf[i..]) {
                Some((ih, s, l, n)) => { f(ih, s, l); i += n; }
                // perhaps not all here yet
                None if self.buf.len() - i < ENTRY_MAX && b"20:".starts_with(&self.buf[i..self.buf.len().min(i + 3)]) => break,
                None => i += 1,
            }
        }
        self.buf.drain(..i);
    }
}

/// Hashes asked for in this round, from any list (8 bytes of each), kept in a file: a restart goes on from there.
pub struct Tried { path: String, m: Mutex<(u64, HashSet<u64>, std::fs::File)> }

fn key(ih: &[u8; 20]) -> u64 { u64::from_le_bytes(ih[..8].try_into().unwrap()) }

impl Tried {
    pub fn open(path: String, now: u64) -> std::io::Result<Tried> {
        let b = std::fs::read(&path).unwrap_or_default();
        let mut it = b.chunks_exact(8).map(|c| u64::from_le_bytes(c.try_into().unwrap()));
        let t = match it.next().filter(|t0| *t0 <= now && now - t0 < ROUND_SECS) {
            Some(t0) => {
                let set = it.collect();
                let f = std::fs::OpenOptions::new().append(true).open(&path)?;
                // a record cut by a kill
                f.set_len((b.len() / 8 * 8) as u64)?;
                (t0, set, f)
            }
            None => Self::fresh(&path, now)?,
        };
        Ok(Tried { path, m: Mutex::new(t) })
    }

    fn fresh(path: &str, now: u64) -> std::io::Result<(u64, HashSet<u64>, std::fs::File)> {
        let mut f = std::fs::File::create(path)?;
        f.write_all(&now.to_le_bytes())?;
        Ok((now, HashSet::new(), f))
    }

    pub fn has(&self, ih: &[u8; 20]) -> bool { self.m.lock().unwrap().1.contains(&key(ih)) }

    /// Marks a hash as asked for; false if it was already.
    pub fn first(&self, ih: &[u8; 20], now: u64) -> bool {
        let mut m = self.m.lock().unwrap();
        if now.saturating_sub(m.0) >= ROUND_SECS { if let Ok(n) = Self::fresh(&self.path, now) { *m = n; } }
        let new = m.1.insert(key(ih));
        if new { let _ = m.2.write_all(&key(ih).to_le_bytes()); }
        new
    }

    #[cfg(test)]
    fn len(&self) -> usize { self.m.lock().unwrap().1.len() }
}

/// Reads the tracker's list and gives its living hashes (true: with seeds) to want, in batches; ends early once want says it has enough.
/// None: no list at all.
/// base: "http://host:port"
pub async fn read(http: &reqwest::Client, base: &str, stats: &Stats, mut want: impl FnMut(&[([u8; 20], bool)]) -> bool) -> Option<()> {
    let mut r = http.get(format!("{base}/scrape")).version(reqwest::Version::HTTP_10).send().await.ok().filter(|r| r.status().is_success())?;
    let (mut p, mut n) = (Parser::default(), 0u64);
    // a list cut short is still good
    loop {
        let b = match tokio::time::timeout(Duration::from_secs(30), r.chunk()).await {
            Ok(Ok(Some(b))) => b,
            Ok(Ok(None)) => break,
            e => { eprintln!("list of {base}: cut short after {n}: {e:?}"); break; }
        };
        let mut v = vec![];
        p.push(&b, |ih, s, l| { n += 1; if s + l > 0 { v.push((ih, s > 0)); } });
        stats.alive.fetch_add(v.len() as u64, Relaxed);
        if !v.is_empty() && !want(&v) { break; }
    }
    stats.seen.fetch_add(n, Relaxed);
    if n == 0 { return None; }
    stats.lists.fetch_add(1, Relaxed);
    Some(())
}

/// Peers of one hash from a tracker that only speaks HTTP; like tracker.rs, with port 0 and taken back at once.
pub async fn http_peers(http: &reqwest::Client, base: &str, peer_id: &[u8; 20], ih: &[u8; 20]) -> Option<Vec<std::net::SocketAddr>> {
    let pct = |b: &[u8]| b.iter().map(|x| format!("%{x:02X}")).collect::<String>();
    let url = format!("{base}/announce?info_hash={}&peer_id={}&port=0&uploaded=0&downloaded=0&left=1048576&compact=1&numwant=50", pct(ih), pct(peer_id));
    let get = |u: String| async move { http.get(u).timeout(Duration::from_secs(10)).send().await.ok()?.bytes().await.ok() };
    let r = get(format!("{url}&event=started")).await;
    let _ = get(format!("{url}&event=stopped")).await;
    crate::rutracker::parse_peers(&r?)
}

impl Stats {
    pub fn report(&self) -> String {
        let g = |a: &AtomicU64| a.load(Relaxed);
        format!("lists={} seen={} alive={} wanted={} nopeers={} errors={}", g(&self.lists), g(&self.seen), g(&self.alive), g(&self.wanted), g(&self.nopeers), g(&self.errors))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn list(n: u8) -> Vec<u8> {
        let mut b = b"d5:filesd".to_vec();
        for i in 0..n {
            b.extend_from_slice(b"20:");
            // hashes that look like the format itself
            let mut h = *b"20:d8:completei1e10:"; h[19] = i;
            b.extend_from_slice(&h);
            b.extend_from_slice(format!("d8:completei{}e10:downloadedi7e10:incompletei{}ee", i, 200 - i as u32).as_bytes());
        }
        b.extend_from_slice(b"ee");
        b
    }

    #[test]
    fn parses_in_pieces_of_any_size() {
        let b = list(150);
        for step in [1, 7, 64, 1000, b.len()] {
            let (mut p, mut got) = (Parser::default(), vec![]);
            for c in b.chunks(step) { p.push(c, |ih, s, l| got.push((ih[19], s, l))); }
            assert_eq!(got, (0..150).map(|i| (i, i as u64, 200 - i as u64)).collect::<Vec<_>>(), "{step}");
        }
        let mut p = Parser::default();
        for _ in 0..100 { p.push(&[b'2'; 5000], |_, _, _| panic!()); }
        assert!(p.buf.len() < ENTRY_MAX);
    }

    #[test]
    fn an_entry_may_lack_the_downloads() {
        let mut p = Parser::default();
        let mut got = vec![];
        p.push(b"d5:filesd20:aaaaaaaaaaaaaaaaaaaad8:completei5e10:incompletei6ee20:bbbbbbbbbbbbbbbbbbbbd8:completei0e10:incompletei1ee20:ccccccccccccccccccccd8:completei2e10:downloadedi9e10:incompletei3e4:name4:20:eeee", |ih, s, l| got.push((ih[0], s, l)));
        assert_eq!(got, [(b'a', 5, 6), (b'b', 0, 1), (b'c', 2, 3)]);
    }

    #[test]
    fn a_round_survives_a_restart_and_ends() {
        let f = std::env::temp_dir().join(format!("bdx-lists-{}", std::process::id())).to_string_lossy().into_owned();
        let _ = std::fs::remove_file(&f);
        let t = Tried::open(f.clone(), 1000).unwrap();
        assert!(t.first(&[1; 20], 1000) && !t.first(&[1; 20], 1001) && t.has(&[1; 20]));
        std::fs::OpenOptions::new().append(true).open(&f).unwrap().write_all(&[9; 3]).unwrap();
        let t = Tried::open(f.clone(), 2000).unwrap();
        assert!(t.has(&[1; 20]) && t.first(&[2; 20], 2000) && t.len() == 2);
        assert!(Tried::open(f.clone(), 2000).unwrap().has(&[2; 20]));
        assert!(t.first(&[1; 20], 1000 + ROUND_SECS) && t.len() == 1);
        assert_eq!(Tried::open(f.clone(), 9 * ROUND_SECS).unwrap().len(), 0);
        let _ = std::fs::remove_file(&f);
    }
}
