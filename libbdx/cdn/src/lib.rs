//! A copy of the index on a CDN. A query is a few rounds of small reads at once, over a few HTTP/2 connections;
//! a read that hangs is asked again over another one.
pub mod s3;
use anyhow::{bail, Context, Result};
use bdx_index::build::{piece, Tor, PIECE};
use bdx_index::circle::Circle;
use bdx_index::search::{split, Files, Found, Hit, Query, Search, F};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const CONNS: usize = 4;
const TRIES: usize = 4;
/// Words that often meet in one torrent but not in one file would cost thousands of reads.
const BUDGET: u32 = 500;
const LIMIT: Duration = Duration::from_secs(20);

static ASKED: AtomicUsize = AtomicUsize::new(0);
static READ: AtomicUsize = AtomicUsize::new(0);

/// Reads of all queries of the process so far, asked for and finished: what a progress bar is drawn from.
pub fn reads() -> (usize, usize) {
    let read = READ.load(Relaxed);
    (ASKED.load(Relaxed).max(read), read)
}

/// How a query is run.
#[derive(Clone)]
pub struct How { /// reads in one index at most
    pub budget: u32, /// once it is set, the query fails; what was asked for still comes and serves the next one
    pub stop: Option<Arc<AtomicBool>> }
impl Default for How { fn default() -> How { How { budget: BUDGET, stop: None } } }

type Key = (String, u64, usize);

/// Pieces that were read lately: queries share words, and the same query comes again.
#[derive(Default)]
struct Lately { map: HashMap<Key, Arc<Vec<u8>>>, order: VecDeque<Key>, bytes: usize }

static KEEP: AtomicUsize = AtomicUsize::new(32 << 20);
/// What a piece takes besides its bytes: its name twice, places in the map and in the order.
const EACH: usize = 400;

/// How much of what was read lately stays in memory, for each copy: 32 MB unless said otherwise.
pub fn set_memory(bytes: usize) { KEEP.store(bytes, Relaxed); }
pub fn memory() -> usize { KEEP.load(Relaxed) }

struct Net { conns: Vec<reqwest::Client>, next: AtomicUsize, /// usual time of a read, ms
    usual: AtomicU64, lately: Mutex<Lately>, pub reads: AtomicU64, pub again: AtomicU64, pub bytes: AtomicU64 }

pub struct Cdn { rt: tokio::runtime::Runtime, net: Arc<Net>, base: String, pub circle: Circle, /// circle.bin as it was read
    pub raw: Vec<u8> }

impl Net {
    async fn once(self: Arc<Net>, conn: usize, url: String, range: Option<(u64, usize)>) -> Result<Vec<u8>> {
        let mut q = self.conns[conn % CONNS].get(&url);
        if let Some((at, n)) = range { q = q.header("Range", format!("bytes={}-{}", at, at + n as u64 - 1)); }
        let t = Instant::now();
        let r = q.send().await?;
        let want = if range.is_some() { 206 } else { 200 };
        if r.status().as_u16() != want { bail!("{url}: HTTP {}", r.status()); }
        let b = r.bytes().await?;
        if range.is_some_and(|x| x.1 != b.len()) { bail!("{url}: a short read"); }
        let (ms, u) = (t.elapsed().as_millis() as u64 + 1, self.usual.load(Relaxed));
        self.usual.store(if u == 0 { ms } else { (7 * u + ms).div_ceil(8) }, Relaxed);
        Ok(b.to_vec())
    }

    async fn read(self: Arc<Net>, url: String, range: Option<(u64, usize)>) -> Result<Vec<u8>> {
        let at = self.next.fetch_add(1, Relaxed);
        let mut run = tokio::task::JoinSet::new();
        let (mut n, mut err) = (0, anyhow::anyhow!("no answer"));
        loop {
            if n < TRIES { run.spawn(self.clone().once(at + n, url.clone(), range)); n += 1; if n > 1 { self.again.fetch_add(1, Relaxed); } }
            else if run.is_empty() { return Err(err); }
            // the size counts too: a slow line is no reason to ask twice
            let usual = self.usual.load(Relaxed);
            let wait = if n == TRIES { LIMIT } else { Duration::from_millis(((3 * usual).clamp(250, 3000) + range.map_or(1000, |r| r.1 as u64 / 500)) << (n - 1)) };
            match tokio::time::timeout(wait, run.join_next()).await {
                Ok(Some(Ok(Ok(b)))) => { self.reads.fetch_add(1, Relaxed); self.bytes.fetch_add(b.len() as u64, Relaxed); return Ok(b); }
                Ok(Some(Ok(Err(e)))) => err = e,
                Ok(_) => {}
                Err(_) if n == TRIES => return Err(err),
                Err(_) => {}
            }
        }
    }
}

struct Part<'a> { cdn: &'a Cdn, path: String, stop: Option<&'a AtomicBool> }

impl Files for Part<'_> {
    fn read(&self, what: &[(F, u64, usize)]) -> Result<Vec<Vec<u8>>> {
        let parts: Vec<Vec<(String, u64, usize)>> = what.iter().map(|&(f, at, n)| split(f, at, n)).collect();
        let net = &self.cdn.net;
        let stopped = || self.stop.is_some_and(|s| s.load(Relaxed));
        if stopped() { bail!("stopped"); }
        let given_up = async { while !stopped() { tokio::time::sleep(Duration::from_millis(20)).await; } };
        let all = async {
            let mut jobs = vec![];
            for p in &parts {
                for (name, at, n) in p {
                    let key = (format!("{}/{}/{}", self.cdn.base, self.path, name), *at, *n);
                    let had = net.lately.lock().unwrap().map.get(&key).cloned();
                    let net = net.clone();
                    jobs.push(match had { Some(b) => Err(b), None => Ok(tokio::spawn(async move {
                        ASKED.fetch_add(1, Relaxed);
                        let b = net.clone().read(key.0.clone(), Some((key.1, key.2))).await;
                        READ.fetch_add(1, Relaxed);
                        let b = Arc::new(b?);
                        let mut l = net.lately.lock().unwrap();
                        l.bytes += b.len() + EACH;
                        l.order.push_back(key.clone());
                        l.map.insert(key, b.clone());
                        while l.bytes > KEEP.load(Relaxed) { let Some(k) = l.order.pop_front() else { break }; if let Some(b) = l.map.remove(&k) { l.bytes -= b.len() + EACH; } }
                        Ok::<_, anyhow::Error>(b)
                    })) });
                }
            }
            let mut jobs = jobs.into_iter();
            let mut out = vec![];
            for p in &parts {
                let mut b = vec![];
                for _ in p { b.extend_from_slice(&match jobs.next().unwrap() { Err(b) => b, Ok(j) => j.await?? }); }
                out.push(b);
            }
            Ok(out)
        };
        self.cdn.rt.block_on(async { tokio::select! { r = all => r, _ = given_up, if self.stop.is_some() => Err(anyhow::anyhow!("stopped")) } })
    }
}

pub use bdx_index::way::Way;

/// What HTTP goes through: everything the library asks for keeps to the way of the user.
pub fn client(w: &Way) -> Result<reqwest::ClientBuilder> {
    w.check().map_err(anyhow::Error::msg)?;
    let mut c = reqwest::Client::builder();
    if let Some(p) = &w.proxy { c = c.proxy(reqwest::Proxy::all(p)?); } else if !w.free() { c = c.no_proxy(); }
    if w.ip.is_some() { c = c.local_address(w.ip); }
    #[cfg(any(target_os = "linux", target_os = "android"))]
    if let Some(d) = &w.device { c = c.interface(d); }
    Ok(c)
}

impl Cdn {
    /// base: the address of the folder with circle.bin; key: who must have signed it, None: anyone.
    pub fn open(base: &str, key: Option<[u8; 32]>) -> Result<Cdn> { Cdn::open_by(base, key, &Way::default()) }

    /// The same through one interface, from one address or through a proxy.
    pub fn open_by(base: &str, key: Option<[u8; 32]>, way: &Way) -> Result<Cdn> {
        let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).thread_name("bdx-cdn").enable_all().build()?;
        let conns = (0..CONNS).map(|_| client(way)?.user_agent("bdx").connect_timeout(Duration::from_secs(5))
            .http2_initial_stream_window_size(4 << 20).http2_initial_connection_window_size(32 << 20)
            .http2_keep_alive_interval(Duration::from_secs(10)).http2_keep_alive_timeout(Duration::from_secs(5))
            .pool_idle_timeout(Duration::from_secs(300)).build().map_err(anyhow::Error::from)).collect::<Result<_>>()?;
        let net = Arc::new(Net { conns, next: Default::default(), usual: Default::default(), lately: Default::default(), reads: Default::default(), again: Default::default(), bytes: Default::default() });
        let base = base.trim_end_matches('/').to_string();
        // every connection reads it: the first query finds them open
        let raw = rt.block_on(async {
            let mut run = tokio::task::JoinSet::new();
            for i in 0..CONNS { run.spawn(net.clone().once(i, format!("{base}/circle.bin"), None)); }
            let mut err = None;
            while let Some(r) = run.join_next().await { match r? { Ok(b) => { run.detach_all(); return Ok(b); } Err(e) => err = Some(e) } }
            Err(err.unwrap())
        })?;
        let circle = Circle::read(&raw)?;
        if key.is_some_and(|k| k != circle.key) { bail!("a copy signed by another key"); }
        Ok(Cdn { rt, net, base, circle, raw })
    }

    /// Another small file of the copy, by its name.
    pub fn file(&self, name: &str) -> Result<Vec<u8>> { self.rt.block_on(self.net.clone().once(0, format!("{}/{name}", self.base), None)) }

    /// Reads done, asked again, bytes.
    pub fn counts(&self) -> (u64, u64, u64) { (self.net.reads.load(Relaxed), self.net.again.load(Relaxed), self.net.bytes.load(Relaxed)) }

    pub fn find(&self, q: &Query, limit: usize) -> Result<Found> { self.find_as(q, limit, &How::default()) }

    pub fn find_as(&self, q: &Query, limit: usize, how: &How) -> Result<Found> {
        let one = |p: &bdx_index::circle::Part| {
            let files = Part { cdn: self, path: p.path.clone(), stop: how.stop.as_deref() };
            let mut s = Search::new(&files, &p.meta);
            s.budget = how.budget;
            let only = |ih: &[u8; 20]| !self.circle.gone.contains(ih);
            if !self.circle.gone.is_empty() { s.only = Some(&only); }
            s.find(q, limit)
        };
        let got: Vec<Found> = std::thread::scope(|s| {
            let jobs: Vec<_> = self.circle.parts.iter().map(|p| s.spawn(|| one(p))).collect();
            jobs.into_iter().map(|j| j.join().ok().context("a search failed")?).collect::<Result<_>>()
        })?;
        Ok(merge(got, limit))
    }

    /// Peers that had the torrent when it was found.
    pub fn addresses(&self, ih: &[u8; 20]) -> Result<Vec<std::net::SocketAddrV4>> {
        use bdx_index::addr;
        let mut out: Vec<std::net::SocketAddrV4> = vec![];
        // the later an index comes, the newer is what it has
        for p in self.circle.parts.iter().rev() {
            let size: u64 = p.pieces.iter().filter(|f| f.name.starts_with("addr.")).map(|f| f.size).sum();
            if size < addr::PAGE as u64 { continue; }
            let b = Part { cdn: self, path: p.path.clone(), stop: None }.read(&[(F::Addr, addr::place(ih, size), addr::PAGE)])?;
            for a in addr::find(&b[0], ih)? { if !out.contains(&a) { out.push(a); } }
        }
        Ok(out)
    }

    /// Records of these parts of the circle, for a node that has nobody else to take them from.
    pub fn records(&self, from: u16, len: u32) -> Result<Vec<Tor>> {
        use bdx_index::records::{self, HEAD};
        let r = self.circle.records.as_ref().context("this copy has no records")?;
        let read = |area: u8, at: u64, n: usize| -> Result<Vec<u8>> {
            self.rt.block_on(async {
                let mut out = Vec::with_capacity(n);
                let (mut at, end) = (at, at + n as u64);
                while at < end {
                    let k = (end - at).min(PIECE - at % PIECE).min(4 << 20) as usize;
                    out.extend(self.net.clone().read(format!("{}/{}/{}", self.base, r.at(area), piece(&format!("{area:03}"), at)), Some((at % PIECE, k))).await?);
                    at += k as u64;
                }
                Ok(out)
            })
        };
        let mut out = vec![];
        let mut i = 0;
        while i < len {
            let p = from.wrapping_add(i as u16);
            let (area, first) = ((p >> 8) as u8, (p & 255) as usize);
            let n = (256 - first).min((len - i) as usize);
            let head = records::head(&read(area, 0, HEAD)?, &r.heads[area as usize])?;
            let (a, z) = (head[first].0, head[first + n - 1].0 + head[first + n - 1].1 as u64);
            let b = read(area, a, (z - a) as usize)?;
            for (k, h) in head[first..first + n].iter().enumerate() { out.extend(records::part(&b[(h.0 - a) as usize..][..h.1], &h.2, p + k as u16)?); }
            i += n as u32;
        }
        out.retain(|t| !self.circle.gone.contains(&t.ih));
        Ok(out)
    }

    /// The query as a person typed it: when little is found, also in another layout, transliterated, with typos corrected.
    /// The rows of the second question come after those of the first; what it asked for is said.
    pub fn search(&self, text: &str, limit: usize) -> Result<(Found, Option<String>)> { self.search_where(text, &[], limit) }

    /// conds: what the fields of a torrent must say.
    pub fn search_where(&self, text: &str, conds: &[bdx_index::fields::Cond], limit: usize) -> Result<(Found, Option<String>)> {
        let wide = bdx_index::vary::wider(text, limit);
        let (mut a, b) = bdx_index::vary::both(text, limit, self.circle.parts.iter().any(|p| p.meta.rules > 1), |q| self.find(&q.clone().with(conds), wide), |f| f.hits.len(), after, |w| self.near(w))?;
        bdx_index::vary::order(text, &mut a.hits);
        let Some((b, said)) = b else { a.more |= a.hits.len() > limit; a.hits.truncate(limit); return Ok((a, None)) };
        let n = a.hits.len();
        a = after(a, b);
        a.more |= a.hits.len() > limit;
        a.hits.truncate(limit);
        let said = (a.hits.len() > n).then_some(said);
        Ok((a, said))
    }

    /// The question and the answer of docs/search-api.md. Waits for the network: from async code call it through spawn_blocking.
    pub fn v1(&self, p: &serde_json::Value) -> Result<serde_json::Value> {
        let a = bdx_index::v1::ask(p)?;
        let (f, said) = self.search_where(&a.text, &a.conds, a.look())?;
        Ok(bdx_index::v1::found(&a, f, said))
    }

    /// Every torrent with a file of this size.
    pub fn same(&self, p: &serde_json::Value) -> Result<serde_json::Value> {
        let f = self.find(&bdx_index::v1::same(p)?, p["limit"].as_u64().unwrap_or(100).clamp(1, 1000) as usize)?;
        Ok(bdx_index::v1::answer(&f.hits, f.more, 1.0, None))
    }

    pub fn near(&self, words: &[&str]) -> Result<Vec<Vec<bdx_index::vary::Near>>> {
        let Some(p) = self.circle.parts.iter().max_by_key(|p| p.meta.torrents) else { return Ok(vec![vec![]; words.len()]) };
        Search::new(&Part { cdn: self, path: p.path.clone(), stop: None }, &p.meta).near(words)
    }

    /// What mistyped words may stand for, from the largest part.
    pub fn hints(&self, words: &[&str]) -> Result<Vec<Vec<(String, u32)>>> {
        let Some(p) = self.circle.parts.iter().max_by_key(|p| p.meta.torrents) else { return Ok(vec![vec![]; words.len()]) };
        Search::new(&Part { cdn: self, path: p.path.clone(), stop: None }, &p.meta).hints(words)
    }
}

/// The answer to one more question: its new rows go after those that are there.
fn after(mut a: Found, b: Found) -> Found {
    for h in b.hits { if a.hits.iter().all(|x| x.ih != h.ih) { a.hits.push(h); } }
    a.more |= b.more;
    (a.rounds, a.reads, a.bytes) = (a.rounds + b.rounds, a.reads + b.reads, a.bytes + b.bytes);
    a
}

/// Answers of several indexes as one: by popularity, each torrent once.
pub fn merge(all: Vec<Found>, limit: usize) -> Found {
    let mut o = Found::default();
    let mut at: HashMap<[u8; 20], usize> = HashMap::new();
    let mut hits: Vec<Hit> = vec![];
    for (i, f) in all.into_iter().enumerate() {
        o.more |= f.more;
        o.rounds = o.rounds.max(f.rounds);
        o.reads += f.reads;
        o.bytes += f.bytes;
        if i == 0 { o.missing = f.missing } else { o.missing.retain(|m| f.missing.contains(m)); }
        for h in f.hits {
            match at.get(&h.ih) {
                Some(&k) => hits[k].peers = hits[k].peers.max(h.peers),
                None => { at.insert(h.ih, hits.len()); hits.push(h); }
            }
        }
    }
    hits.sort_by_key(|h| (std::cmp::Reverse(h.peers), h.ih));
    o.more |= hits.len() > limit;
    hits.truncate(limit);
    o.hits = hits;
    o
}
