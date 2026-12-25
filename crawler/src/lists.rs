//! Public trackers that give away their whole list: GET /scrape without a hash answers with every infohash they know and
//! how many seeders and leechers it has (opentracker's "full scrape").
//! Measured 2026-12-25: 14 of 102 trackers do, up to 1.7 M hashes each; a third to a half of the seeded ones had no
//! metadata here, and one try with the tracker's peers got it for 10 to 40 % of them.

use std::collections::HashSet;
use std::io::Write;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Mutex;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// hashes of a tracker worked on before its list is read again: by then hours old
pub const CAP: [usize; 2] = [300_000, 50_000];
/// a list older than this is not worth going on with
pub const OLD: u64 = 4 * 3600;
/// a hash that gave nothing is asked for again in the next round of this length
const ROUND_SECS: u64 = 24 * 3600;
/// one entry is ~70 bytes, more with a name; what is cut off by the end of a chunk is shorter than this
const ENTRY_MAX: usize = 1024;

#[derive(Default)]
pub struct Stats { pub lists: AtomicU64, pub seen: AtomicU64, pub alive: AtomicU64, pub wanted: AtomicU64, pub nopeers: AtomicU64, pub errors: AtomicU64 }

/// One source of hashes with peers in work, whatever it is; rate: announces a second, by how many of its hashes give metadata.
#[derive(Default)]
pub struct Row { pub name: String, pub asked: AtomicU64, pub peers: AtomicU64, pub judged: [AtomicU64; 2], pub meta: [AtomicU64; 2], pub rate: AtomicU64, pub left: AtomicU64, pub gone: std::sync::atomic::AtomicBool }

impl Row {
    pub fn report(&self) -> String {
        let g = |a: &AtomicU64| a.load(Relaxed);
        format!("{}: asked={} with peers={} metadata: seeded {}/{} others {}/{} rate={}/s left={}", self.name, g(&self.asked), g(&self.peers), g(&self.meta[0]), g(&self.judged[0]), g(&self.meta[1]), g(&self.judged[1]), g(&self.rate), g(&self.left))
    }
}

/// What a tracker's hashes gave lately, those with seeders (0) and those with leechers only (1): which kind is better
/// differs from tracker to tracker and changes as the good ones run out.
#[derive(Default)]
pub struct Yield { judged: [f64; 2], meta: [f64; 2], turn: u32 }

impl Yield {
    pub fn add(&mut self, kind: usize, meta: bool) {
        self.judged[kind] += 1.0;
        self.meta[kind] += meta as u8 as f64;
        // old ones count less and less
        if self.judged[kind] >= 1000.0 { self.judged[kind] /= 2.0; self.meta[kind] /= 2.0; }
    }

    /// share that gave metadata; a guess until enough is known
    fn share(&self, kind: usize) -> f64 { (self.meta[kind] + 7.5) / (self.judged[kind] + 50.0) }

    /// Kind to take next, given how many are left of each: the better one, every sixth time the other.
    pub fn pick(&mut self, left: [usize; 2]) -> Option<usize> {
        if left[0] == 0 || left[1] == 0 { return (0..2).find(|k| left[*k] > 0); }
        self.turn += 1;
        let best = (self.share(1) > self.share(0)) as usize;
        Some(if self.turn % 6 == 0 { 1 - best } else { best })
    }

    /// Announces a second worth spending on hashes of this kind.
    /// A hash that gives metadata one time in seven is worth far more than a DHT lookup (one in forty), and most job slots are free.
    pub fn rate(&self, kind: usize) -> f64 { (500.0 * self.share(kind)).clamp(3.0, 100.0) }
}

/// Keeps the score of a source: two minutes after a hash was asked for it looks whether there is metadata.
pub struct Judge { pub row: std::sync::Arc<Row>, m: Mutex<(Yield, std::collections::VecDeque<(std::time::Instant, [u8; 20], usize)>)> }

const JUDGE_AFTER: Duration = Duration::from_secs(120);

impl Judge {
    pub fn new(name: String) -> Judge { Judge { row: std::sync::Arc::new(Row { name, ..Default::default() }), m: Default::default() } }

    /// A hash is being asked for now; done: whether there is metadata of one. Must not be called with anything locked that done() locks.
    pub fn asked(&self, ih: [u8; 20], kind: usize, done: impl Fn(&[u8; 20]) -> bool) { self.asked_at(std::time::Instant::now(), ih, kind, done) }

    fn asked_at(&self, now: std::time::Instant, ih: [u8; 20], kind: usize, done: impl Fn(&[u8; 20]) -> bool) {
        let mut m = self.m.lock().unwrap();
        self.row.asked.fetch_add(1, Relaxed);
        while m.1.front().is_some_and(|x| now.duration_since(x.0) > JUDGE_AFTER) {
            let (_, ih, kind) = m.1.pop_front().unwrap();
            let ok = done(&ih);
            m.0.add(kind, ok);
            self.row.judged[kind].fetch_add(1, Relaxed);
            self.row.meta[kind].fetch_add(ok as u64, Relaxed);
        }
        m.1.push_back((now, ih, kind));
    }

    pub fn pick(&self, left: [usize; 2]) -> Option<usize> { self.m.lock().unwrap().0.pick(left) }
    pub fn rate(&self, kind: usize) -> f64 { self.m.lock().unwrap().0.rate(kind) }
}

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

/// The answer to GET /scrape. Over plain HTTP it is read as it comes, headers and chunk marks and all, and the parser
/// steps over what isn't an entry: the biggest tracker sends broken chunks, which HTTP libraries give up on.
pub enum Body { Raw(tokio::net::TcpStream, Vec<u8>), Http(reqwest::Response) }

impl Body {
    /// HTTP status and the body
    pub async fn get(http: &reqwest::Client, base: &str, to: std::net::SocketAddr) -> Option<(u16, Body)> {
        let Some(host) = base.strip_prefix("http://") else {
            let r = http.get(format!("{base}/scrape")).send().await.ok()?;
            return Some((r.status().as_u16(), Body::Http(r)));
        };
        tokio::time::timeout(Duration::from_secs(30), async {
            let mut s = tokio::time::timeout(Duration::from_secs(10), tokio::net::TcpStream::connect(to)).await.ok()?.ok()?;
            s.write_all(format!("GET /scrape HTTP/1.0\r\nHost: {host}\r\nUser-Agent: dht-crawler\r\n\r\n").as_bytes()).await.ok()?;
            let mut b = vec![];
            while b.len() < 12 { if s.read_buf(&mut b).await.ok()? == 0 { break; } }
            // "HTTP/1.0 200"; some answer with the bare list
            let status = if b.starts_with(b"HTTP/") { std::str::from_utf8(b.get(9..12)?).ok()?.parse().ok()? } else { 200 };
            Some((status, Body::Raw(s, b)))
        }).await.ok()?
    }

    pub async fn chunk(&mut self) -> Option<Vec<u8>> {
        match self {
            Body::Raw(s, b) => {
                if b.is_empty() { b.reserve(1 << 16); if s.read_buf(b).await.ok()? == 0 { return None; } }
                Some(std::mem::take(b))
            }
            Body::Http(r) => r.chunk().await.ok()?.map(|b| b.to_vec()),
        }
    }
}

/// What was picked from a list, seeded and others, kept on disk: big trackers don't give theirs again for an hour.
pub fn save(path: &str, now: u64, v: &[Vec<[u8; 20]>; 2]) -> std::io::Result<()> {
    let mut b = Vec::with_capacity(16 + 20 * (v[0].len() + v[1].len()));
    b.extend_from_slice(&now.to_le_bytes());
    b.extend_from_slice(&(v[0].len() as u64).to_le_bytes());
    for x in v.iter().flatten() { b.extend_from_slice(x); }
    let tmp = format!("{path}.tmp");
    std::fs::write(&tmp, b)?;
    std::fs::rename(tmp, path)
}

/// (when it was read, seeded and others)
pub fn load(path: &str) -> Option<(u64, [Vec<[u8; 20]>; 2])> {
    let b = std::fs::read(path).ok()?;
    let n = |i: usize| Some(u64::from_le_bytes(b.get(i..i + 8)?.try_into().ok()?));
    let (at, seeded) = (n(0)?, n(8)? as usize);
    let mut v: Vec<[u8; 20]> = b[16..].chunks_exact(20).map(|c| c.try_into().unwrap()).collect();
    if seeded > v.len() { return None; }
    let others = v.split_off(seeded);
    Some((at, [v, others]))
}

/// Reads the tracker's list and gives its living hashes (true: with seeds) to want, in batches; ends early once want says it has enough.
/// None: no list at all; false: not now.
/// base: "http://host:port"
pub async fn read(http: &reqwest::Client, base: &str, to: std::net::SocketAddr, stats: &Stats, mut want: impl FnMut(&[([u8; 20], bool)]) -> bool) -> Option<bool> {
    let (status, mut r) = Body::get(http, base, to).await?;
    // opentracker: asked for too often
    if status == 402 { return Some(false); }
    if status / 100 != 2 { return None; }
    let (mut p, mut n) = (Parser::default(), 0u64);
    // a list cut short is still good
    loop {
        let b = match tokio::time::timeout(Duration::from_secs(30), r.chunk()).await {
            Ok(Some(b)) => b,
            Ok(None) => break,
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
    Some(true)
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

    #[tokio::test]
    async fn broken_chunks_lose_only_what_they_cut() {
        let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let to = l.local_addr().unwrap();
        tokio::spawn(async move {
            for head in ["HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n", "", "HTTP/1.0 402 Payment Required\r\n\r\n", "HTTP/1.0 404 Not Found\r\n\r\n"] {
                let (mut s, _) = l.accept().await.unwrap();
                let mut q = [0u8; 500];
                let _ = s.read(&mut q).await;
                s.write_all(head.as_bytes()).await.unwrap();
                let b = list(150);
                // the second mark is not a number
                for (i, c) in b.chunks(4000).enumerate() { s.write_all(if i == 1 { b"\r\n\r\n" } else { b"\r\nfa0\r\n" }).await.unwrap(); s.write_all(c).await.unwrap(); }
            }
        });
        let (http, base) = (reqwest::Client::new(), format!("http://{to}"));
        for want in [Some(true), Some(true), Some(false), None] {
            let mut n = 0;
            assert_eq!(read(&http, &base, to, &Stats::default(), |v| { n += v.len(); true }).await, want);
            if want == Some(true) { assert!((145..=150).contains(&n), "{n}"); } else { assert_eq!(n, 0); }
        }
    }

    #[test]
    fn judges_after_a_while() {
        let (j, t) = (Judge::new("a".into()), std::time::Instant::now());
        for (at, i) in [(0, 1), (1, 2), (60, 3)] { j.asked_at(t + Duration::from_secs(at), [i; 20], 0, |_| true); }
        assert_eq!((j.row.asked.load(Relaxed), j.row.judged[0].load(Relaxed)), (3, 0));
        // the first two are due by now, one of them has metadata
        j.asked_at(t + Duration::from_secs(150), [4; 20], 1, |ih| ih[0] == 1);
        assert_eq!((j.row.judged[0].load(Relaxed), j.row.meta[0].load(Relaxed), j.row.judged[1].load(Relaxed)), (2, 1, 0));
    }

    #[test]
    fn a_list_is_kept() {
        let p = std::env::temp_dir().join(format!("list-{}", std::process::id())).to_string_lossy().into_owned();
        assert!(load(&p).is_none());
        let v = [vec![[1; 20], [2; 20]], vec![[3; 20]]];
        save(&p, 77, &v).unwrap();
        assert_eq!(load(&p), Some((77, v)));
        std::fs::write(&p, [9; 40]).unwrap();
        assert!(load(&p).is_none());
        std::fs::remove_file(p).unwrap();
    }

    #[test]
    fn takes_the_better_kind() {
        let mut y = Yield::default();
        assert_eq!((y.pick([0, 0]), y.pick([0, 3]), y.pick([3, 0]), y.rate(0)), (None, Some(1), Some(0), 75.0));
        for i in 0..5000 { y.add(0, false); y.add(1, i % 2 == 0); }
        assert_eq!((0..60).filter(|_| y.pick([9, 9]) == Some(1)).count(), 50);
        assert!(y.rate(0) < 10.0 && y.rate(1) == 100.0);
        // things change
        for _ in 0..3000 { y.add(0, true); y.add(1, false); }
        assert!(y.rate(0) == 100.0 && y.rate(1) < 15.0);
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
