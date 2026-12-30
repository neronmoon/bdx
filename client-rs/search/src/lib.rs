//! bdx search client: the index on a CDN (docs/index-format.md) read through bdx-cdn. words.rs knows the words of the index,
//! plan.rs what a query means, engine.rs runs it. A result is a file with all torrents that have it.

mod assets;
pub mod common;
pub mod copies;
mod engine;
pub mod fold;
pub mod http;
pub mod plan;
pub mod titles;
pub mod words;

use anyhow::Result;
use bdx_cdn::Cdn;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

pub const BASE: &str = "https://bdx.balc.one/net";
/// Key of the publisher of BASE, who must have signed its list of files.
pub const BASE_KEY: &str = "25ffabeb478c7bd86aecfdcaefebde1aae5a4d01f65b6a648d46a6221f687e3f";
/// Torrents kept per result.
const MAX_REFS: usize = 32;
/// With this many full answers nothing is guessed: no typos, forms, completions.
pub const MIN_EXACT: usize = 20;
/// New torrents come every few minutes: a program that stays open reads the list of files again after this.
const FRESH: Duration = Duration::from_secs(1800);
pub const TRACKERS: [&str; 4] = [
    "udp://tracker.opentrackr.org:1337/announce",
    "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce",
    "udp://exodus.desync.com:6969/announce",
];

/// One search result: a file (name + size) and every torrent that holds it.
#[derive(Clone, Debug)]
pub struct Hit {
    pub name: String,
    pub size: u64,
    /// Popularity score of the record (seeders).
    pub peers: u32,
    pub torrent: String,
    /// The match needed a typo correction or a missing word.
    pub fuzzy: bool,
    /// (infohash hex lowercase, file index in the torrent).
    pub torrents: Vec<(String, u32)>,
}

/// Cost of one search: wall time, rounds (max over segments), requests and kilobytes (sums).
#[derive(Clone, Debug, Default)]
pub struct Stat {
    pub ms: f64,
    pub rounds: u32,
    pub reqs: u32,
    pub kb: f64,
    /// The query as it was understood when typed in the wrong keyboard layout.
    pub layout: Option<String>,
    /// What stood in for words that the index does not have.
    pub also: Vec<String>,
    /// `Index::search_quick` left something unread.
    pub more: bool,
}

impl Stat {
    /// What to tell the user about how the query was taken; None: as typed.
    pub fn note(&self) -> Option<String> {
        match (&self.layout, self.also.is_empty()) {
            (Some(q), _) => Some(format!("searched for \"{q}\"")),
            (None, false) => Some(format!("also searched for {}", self.also.join(", "))),
            _ => None,
        }
    }
}

/// The copy of the index in use, and when its list of files was read.
struct Copy { base: String, key: Option<[u8; 32]>, cdn: RwLock<Arc<Cdn>>, read: Mutex<Instant>, busy: AtomicBool }

impl Copy {
    /// Reads the list of files again; false: it is the same.
    fn reopen(&self) -> Result<bool> {
        let new = Cdn::open(&self.base, self.key)?;
        *self.read.lock().unwrap() = Instant::now();
        let mut c = self.cdn.write().unwrap();
        if new.circle.time <= c.circle.time { return Ok(false); }
        *c = Arc::new(new);
        Ok(true)
    }
}

/// What the index holds, and when it was last added to (unix time).
#[derive(Clone, Copy, Debug)]
pub struct About { pub files: u64, pub torrents: u64, pub updated: u64 }

/// The index: a search runs on its large part and all layers at once.
pub struct Index {
    copy: Arc<Copy>,
    words: assets::Asset<words::Words>,
    titles: assets::Asset<titles::Titles>,
    /// Put a well-known film before songs and books of the same name.
    pub films: bool,
}

impl Index {
    /// base: the address of a copy. BASE must be signed by its publisher, another copy by $BDX_KEY (64 hex digits) if that is set.
    pub fn open(base: &str) -> Result<Index> {
        let base = base.trim_end_matches('/');
        let key = std::env::var("BDX_KEY").ok().filter(|k| !k.is_empty()).or((base == BASE).then(|| BASE_KEY.into()));
        let key = key.map(|k| (0..32).map(|i| k.get(2 * i..2 * i + 2).and_then(|x| u8::from_str_radix(x, 16).ok())).collect::<Option<Vec<u8>>>().and_then(|k| k.try_into().ok()).ok_or(anyhow::anyhow!("BDX_KEY: 64 hex digits"))).transpose()?;
        let cdn = Arc::new(Cdn::open(base, key)?);
        let words = assets::Asset::start("words", cdn.clone(), words::Words::open);
        let titles = assets::Asset::start("titles", cdn.clone(), titles::Titles::open);
        let copy = Copy { base: base.into(), key, cdn: RwLock::new(cdn), read: Mutex::new(Instant::now()), busy: AtomicBool::new(false) };
        Ok(Index { copy: Arc::new(copy), words, titles, films: true })
    }

    pub(crate) fn cdn(&self) -> Arc<Cdn> { self.copy.cdn.read().unwrap().clone() }
    pub(crate) fn reopen(&self) -> Result<bool> { self.copy.reopen() }

    /// Reads an old list of files again, aside: the search does not wait.
    pub(crate) fn refresh(&self) {
        if self.copy.read.lock().unwrap().elapsed() < FRESH || self.copy.busy.swap(true, Relaxed) { return; }
        let c = self.copy.clone();
        std::thread::spawn(move || { let _ = c.reopen(); c.busy.store(false, Relaxed); });
    }

    pub fn about(&self) -> About {
        let c = self.cdn();
        let sum = |f: fn(&bdx_index::search::Meta) -> u64| c.circle.parts.iter().map(|p| f(&p.meta)).sum();
        About { files: sum(|m| m.files as u64), torrents: sum(|m| m.torrents as u64), updated: c.circle.time.max(0) as u64 }
    }
}

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// Magnet link of a hit's first torrent, the file selected with so=.
pub fn magnet(h: &Hit) -> Option<String> { magnet_as(h, None) }

/// v2: the full SHA-256 of a v2 torrent. The index has only its first 20 bytes, which other clients take for a v1 hash;
/// the rest is known once the torrent's metadata is here.
pub fn magnet_as(h: &Hit, v2: Option<&[u8; 32]>) -> Option<String> {
    let (ih, fi) = h.torrents.first()?;
    let xt = v2.map_or(format!("btih:{ih}"), |x| format!("btmh:1220{}", hex(x)));
    let mut s = format!("magnet:?xt=urn:{xt}&dn={}&so={fi}", quote(&h.torrent, "/"));
    for t in TRACKERS {
        s += &format!("&tr={}", quote(t, ""));
    }
    Some(s)
}

/// Python urllib.parse.quote: percent-encode everything but unreserved characters and `safe`.
fn quote(s: &str, safe: &str) -> String {
    let mut o = String::new();
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || b"_.-~".contains(&b) || safe.as_bytes().contains(&b) {
            o.push(b as char);
        } else {
            o += &format!("%{b:02X}");
        }
    }
    o
}

#[cfg(test)]
mod tests {
    fn is_send_sync<T: Send + Sync>() {}
    #[test]
    fn index_is_send_sync() {
        is_send_sync::<super::Index>();
    }
}
