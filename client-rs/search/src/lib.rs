//! bdx search client: the live index (every segment of <base>/manifest.json) searched with a few rounds of parallel
//! HTTP range reads. words.rs knows the words of the index, plan.rs what a query means, engine.rs runs it.

mod assets;
mod banned;
pub mod client;
pub mod common;
mod engine;
pub mod fold;
pub mod files;
mod h2;
pub mod http;
pub mod p2p;
pub mod plan;
pub mod titles;
mod ucd;
pub mod words;

use anyhow::{anyhow, bail, Result};
use client::Client;
use http::{Counters, Remote};
use serde_json::Value;
use std::collections::HashMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub const BASE: &str = "https://bdx.balc.one/live";
/// Key of the publisher of BASE: its manifest must be signed with it, and it finds the index in the DHT.
pub const BASE_KEY: &str = "25ffabeb478c7bd86aecfdcaefebde1aae5a4d01f65b6a648d46a6221f687e3f";
/// Torrents kept per result (across segments).
const MAX_REFS: usize = 32;
/// With this many full answers nothing is guessed: no typos, forms, completions.
pub const MIN_EXACT: usize = 20;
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

/// All segments of the live index; a search runs on every segment at once and merges the results.
pub struct Index {
    pub base: String,
    mf: Value,
    cls: Vec<Client>,
    words: assets::Asset<words::Words>,
    titles: assets::Asset<titles::Titles>,
    /// A query that is a well-known film finds its video first; not for a music client.
    pub films: bool,
    /// per feed: name, the mirror its manifest came from, segments, verified (signature checked)
    pub feeds: Vec<(String, String, usize, bool)>,
}

/// One index publisher: its mirrors (bases of its prefix, tried in order) and, if known, its ed25519 public key
/// (then its manifest must carry a valid signature of that key).
#[derive(Clone, Debug)]
pub struct Feed {
    pub name: String,
    pub mirrors: Vec<String>,
    pub pubkey: Option<[u8; 32]>,
    /// Read over BitTorrent when no mirror answers (needs the key: it is what the DHT is asked for).
    pub p2p: bool,
    /// Peers known to seed the index, besides those the DHT and trackers give.
    pub peers: Vec<std::net::SocketAddr>,
}

pub fn sha256_hex(b: &[u8]) -> String {
    use sha2::Digest;
    hex(&sha2::Sha256::digest(b))
}

fn unhex32(s: &str) -> Option<[u8; 32]> {
    let s = s.trim();
    if s.len() != 64 { return None; }
    let mut o = [0u8; 32];
    for i in 0..32 { o[i] = u8::from_str_radix(&s[2 * i..2 * i + 2], 16).ok()?; }
    Some(o)
}

/// Feeds: $BDX_FEEDS (JSON, or a path to it), else ~/.config/bdx/feeds.json, else the single base given.
/// Format: [{"name": "...", "mirrors": ["https://host/prefix", ...], "pubkey": "<64 hex>", "p2p": true, "peers": ["ip:port"]}].
/// "p2p" is on by default for feeds with a key; such a feed may have no mirrors at all.
pub fn feeds(base: &str) -> Result<Vec<Feed>> {
    let txt = match std::env::var("BDX_FEEDS") {
        Ok(v) if v.trim_start().starts_with('[') => Some(v),
        Ok(p) if !p.is_empty() => Some(std::fs::read_to_string(&p)?),
        _ => std::env::var("HOME").ok().and_then(|h| std::fs::read_to_string(format!("{h}/.config/bdx/feeds.json")).ok()),
    };
    let Some(txt) = txt else {
        let pubkey = if base.trim_end_matches('/') == BASE { unhex32(BASE_KEY) } else { None };
        return Ok(vec![Feed { name: "default".into(), mirrors: vec![base.to_string()], p2p: pubkey.is_some(), pubkey, peers: vec![] }]);
    };
    let v: Value = serde_json::from_str(&txt)?;
    v.as_array().ok_or_else(|| anyhow!("feeds: a JSON list expected"))?.iter().enumerate().map(|(i, f)| {
        let mirrors: Vec<String> = f["mirrors"].as_array().map(|a| a.iter().filter_map(|x| x.as_str()).map(|s| s.trim_end_matches('/').to_string()).collect()).unwrap_or_default();
        let pubkey = match f["pubkey"].as_str() { Some(s) => Some(unhex32(s).ok_or_else(|| anyhow!("feed {i}: bad pubkey"))?), None => None };
        let p2p = pubkey.is_some() && f["p2p"].as_bool().unwrap_or(true);
        if mirrors.is_empty() && !p2p { return Err(anyhow!("feed {i}: no mirrors, and no pubkey to find it in the DHT")); }
        let peers = f["peers"].as_array().map(|a| a.iter().filter_map(|x| x.as_str()?.parse().ok()).collect()).unwrap_or_default();
        Ok(Feed { p2p, peers, name: f["name"].as_str().map(String::from).unwrap_or_else(|| format!("feed{i}")), mirrors, pubkey })
    }).collect()
}

/// The manifest's content after checking its signature against the feed's key (unsigned feeds: as is).
fn check_manifest(mf: Value, pk: Option<&[u8; 32]>) -> Result<(Value, bool)> {
    let Some(pk) = pk else { return Ok((mf, false)) };
    use ed25519_dalek::Verifier;
    let signed = mf["signed"].as_str().ok_or_else(|| anyhow!("manifest is not signed"))?;
    let sig = mf["sig"].as_str().filter(|s| s.len() == 128).ok_or_else(|| anyhow!("manifest without a signature"))?;
    let mut sb = [0u8; 64];
    for i in 0..64 { sb[i] = u8::from_str_radix(&sig[2 * i..2 * i + 2], 16)?; }
    let vk = ed25519_dalek::VerifyingKey::from_bytes(pk).map_err(|e| anyhow!("{e}"))?;
    vk.verify(signed.as_bytes(), &ed25519_dalek::Signature::from_bytes(&sb)).map_err(|_| anyhow!("manifest signature does not match the feed's key"))?;
    let m: Value = serde_json::from_str(signed)?;
    if m["pubkey"].as_str() != Some(hex(pk).as_str()) { bail!("manifest of another key"); }
    Ok((m, true))
}

fn fetch_json(agent: &ureq::Agent, url: &str) -> Result<Value> {
    let mut last = None;
    for i in 0..4 {
        let t = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
        let r = http::fetch(agent, &format!("{url}?{t}"), None, i).and_then(|(st, b)| {
            if st != 200 { return Err(anyhow!("{url}: HTTP {st}")); }
            Ok(serde_json::from_slice::<Value>(&b)?)
        });
        match r {
            Ok(v) => return Ok(v),
            Err(e) => last = Some(e),
        }
        if i < 3 {
            std::thread::sleep(Duration::from_secs(1));
        }
    }
    Err(last.unwrap())
}

/// Where the tables of contents of the segments stay between runs, a directory per set of feeds:
/// $BDX_ROOTS_CACHE (empty: nowhere), else ~/.cache/bdx/roots.
fn roots_dir(base: &str, feeds: &[Feed]) -> Option<std::path::PathBuf> {
    let d = match std::env::var("BDX_ROOTS_CACHE") {
        Ok(v) if v.is_empty() => return None,
        Ok(v) => v.into(),
        Err(_) => std::path::PathBuf::from(std::env::var_os("HOME")?).join(".cache/bdx/roots"),
    };
    let mut key = base.to_string();
    for f in feeds { key += &format!("\n{:?} {}", f.pubkey, f.mirrors.join(" ")); }
    Some(d.join(&sha256_hex(key.as_bytes())[..12]))
}

impl Index {
    /// Loads every feed's manifest (see `feeds`) and every segment's root.json and dictionaries.
    pub fn open(base: &str) -> Result<Index> {
        Self::open_feeds(base, &feeds(base)?)
    }

    /// Several publishers searched as one index: a segment published by two feeds (same content id) is read once.
    /// A feed whose manifest fails (no mirror answers, bad signature) is left out with a warning, unless it is the only one.
    pub fn open_feeds(base: &str, feeds: &[Feed]) -> Result<Index> {
        let base = base.trim_end_matches('/').to_string();
        let agent = http::agent();
        // per feed: the first mirror whose manifest passes the checks goes first
        let got = http::par_map(feeds, feeds.len().max(1), |f| {
            let mut err = anyhow!("no mirrors");
            for (i, m) in f.mirrors.iter().enumerate() {
                match fetch_json(&agent, &format!("{m}/manifest.json")).and_then(|mf| check_manifest(mf, f.pubkey.as_ref())) {
                    Ok((mf, ok)) => {
                        let mut order = f.mirrors.clone();
                        order.rotate_left(i);
                        return Ok(Some((mf, ok, order, false)));
                    }
                    Err(e) => err = anyhow!("{}: {e}", m),
                }
            }
            if let (true, Some(pk)) = (f.p2p, f.pubkey.as_ref()) {
                match p2p::manifest(pk, &f.peers).and_then(|b| Ok(serde_json::from_slice(&b)?)).and_then(|mf| check_manifest(mf, Some(pk))) {
                    Ok((mf, ok)) => return Ok(Some((mf, ok, f.mirrors.clone(), true))),
                    Err(e) => err = anyhow!("{err}; over BitTorrent: {e}"),
                }
            }
            if feeds.len() == 1 { return Err(err); }
            eprintln!("bdx: feed {} left out: {err}", f.name);
            Ok(None)
        })?;
        let mut jobs: Vec<(String, Vec<String>, String, Option<p2p::Swarm>, bool)> = vec![];
        let mut btihs = std::collections::HashSet::new();
        let mut seen = std::collections::HashSet::new();
        let mut info = vec![];
        let mut segs_all = vec![];
        let (mut ntor, mut ndocs, mut updated) = (0u64, 0u64, 0u64);
        for (f, g) in feeds.iter().zip(&got) {
            let Some((mf, ok, order, over)) = g else { continue };
            let segs = mf["segments"].as_array().ok_or_else(|| anyhow!("{}: manifest without segments", f.name))?;
            let canon = mf["path"].as_str().unwrap_or("").to_string();
            let mut n = 0;
            let bih = |v: &Value| v.as_str().and_then(bt::unhex);
            let dicts = bih(&mf["dicts_btih"]);
            btihs.extend(dicts);
            for s in segs {
                let id = s["id"].as_str().unwrap_or_default().to_string();
                // content ids are global: the same segment from two feeds is the same bytes
                if id.starts_with('c') && !seen.insert(id.clone()) { continue; }
                let seg = bih(&s["btih"]);
                btihs.extend(seg);
                let swarm = (f.p2p && seg.is_some()).then(|| p2p::Swarm { seg, dicts, peers: f.peers.clone() });
                jobs.push((id, order.clone(), canon.clone(), swarm, !over));
                segs_all.push(s.clone());
                ntor += s["ntorrents"].as_u64().unwrap_or(0);
                ndocs += s["ndocs"].as_u64().unwrap_or(0);
                n += 1;
            }
            updated = updated.max(mf["updated"].as_u64().unwrap_or(0));
            info.push((f.name.clone(), if *over { "BitTorrent".into() } else { order[0].clone() }, n, *ok));
            // dictionaries with their hashes (signed feeds list them)
            for d in mf["dicts"].as_array().cloned().unwrap_or_default() {
                if let (Some(n), Some(h)) = (d[0].as_str(), d[1].as_str()) { DICT_SHA.lock().unwrap().insert(n.to_string(), h.to_string()); }
            }
        }
        let disk = roots_dir(&base, feeds);
        let open = |(id, mirrors, canon, swarm, up): &(String, Vec<String>, String, Option<p2p::Swarm>, bool), disk: Option<std::path::PathBuf>| {
            let rem = Remote::mirrors(agent.clone(), mirrors, id, canon, 12)?.with_swarm(swarm.clone(), *up).with_disk(disk);
            let mut sha: HashMap<String, String> = DICT_SHA.lock().unwrap().clone();
            // content-addressed segment: files.json must hash to the id, and root.json to its entry there
            if let Some(h) = id.strip_prefix('c') {
                let fj = rem.round(&[("files.json".to_string(), 0, None)], &mut Counters::default())?.pop().unwrap();
                if !sha256_hex(&fj).starts_with(h) { bail!("segment {id}: files.json does not match the id"); }
                let list: Vec<Value> = serde_json::from_slice(&fj)?;
                if let Some(r) = list.iter().find(|f| f[0] == "root.json") { if let Some(x) = r[2].as_str() { sha.insert("root.json".into(), x.into()); } }
            }
            Client::open_checked(rem, &mut Counters::default(), &sha)
        };
        let cls = http::par_map(&jobs, jobs.len().max(1), |j| {
            let Some(d) = disk.as_ref().map(|d| d.join(&j.0)) else { return open(j, None) };
            // a damaged cache must not keep a segment closed: read it afresh, and cache it again next time
            open(j, Some(d.clone())).or_else(|_| { let _ = std::fs::remove_dir_all(&d); open(j, None) })
        })?;
        // segments merged away since; not when a feed was left out, its segments are still wanted
        if let Some(d) = disk.as_ref().filter(|_| got.iter().all(|g| g.is_some())) {
            let ids: std::collections::HashSet<&str> = jobs.iter().map(|j| j.0.as_str()).collect();
            for e in std::fs::read_dir(d).into_iter().flatten().flatten() {
                if e.path().is_dir() && !e.file_name().to_str().is_some_and(|n| ids.contains(n)) { let _ = std::fs::remove_dir_all(e.path()); }
            }
        }
        if cls.iter().any(|c| c.rem.over_p2p()) { p2p::prune(&btihs); }
        let mf = if feeds.len() == 1 && got[0].is_some() { got[0].as_ref().unwrap().0.clone() } else {
            serde_json::json!({"segments": segs_all, "ntorrents": ntor, "ndocs": ndocs, "updated": updated})
        };
        // the dictionary of the first publisher that has one
        let whole = |k: &str| got.iter().flatten().find(|g| g.0[k].is_object());
        let rem = |g: Option<&(Value, bool, Vec<String>, bool)>| g.filter(|g| !g.2.is_empty()).and_then(|g| Remote::mirrors(agent.clone(), &g.2, "", g.0["path"].as_str().unwrap_or(""), 6).ok());
        let (w, t) = (whole("words"), whole("titles"));
        let words = assets::Asset::start("words", w.map_or(&Value::Null, |g| &g.0), rem(w), words::Words::open);
        let titles = assets::Asset::start("titles", t.map_or(&Value::Null, |g| &g.0), rem(t), titles::Titles::open);
        Ok(Index { base, mf, cls, words, titles, films: true, feeds: info })
    }

    pub fn manifest(&self) -> &Value {
        &self.mf
    }
}

static DICT_SHA: std::sync::LazyLock<std::sync::Mutex<HashMap<String, String>>> = std::sync::LazyLock::new(Default::default);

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
