//! bdx search client: the live index (every segment of <base>/manifest.json) searched in at most two rounds of
//! parallel HTTP range reads per segment. A port of client/common.py, client/client.py and client/index.py that
//! gives the same results as the Python client.

pub mod client;
pub mod common;
pub mod files;
pub mod http;
pub mod p2p;
mod ucd;

use anyhow::{anyhow, bail, Result};
use client::{Client, SegHit};
use http::{Counters, Remote};
use serde_json::Value;
use std::collections::HashMap;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub const BASE: &str = "https://bdx.balc.one/live";
/// Key of the publisher of BASE: its manifest must be signed with it, and it finds the index in the DHT.
pub const BASE_KEY: &str = "25ffabeb478c7bd86aecfdcaefebde1aae5a4d01f65b6a648d46a6221f687e3f";
/// Torrents kept per result (across segments).
const MAX_REFS: usize = 32;
/// Full exact matches that make the typo pass unnecessary (see Index::search).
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
#[derive(Clone, Copy, Debug, Default)]
pub struct Stat {
    pub ms: f64,
    pub rounds: u32,
    pub reqs: u32,
    pub kb: f64,
}

/// All segments of the live index; a search runs on every segment at once and merges the results.
pub struct Index {
    pub base: String,
    mf: Value,
    cls: Vec<Client>,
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

pub(crate) fn sha256_hex(b: &[u8]) -> String {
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
        let r = agent.get(&format!("{url}?{t}")).call().map_err(anyhow::Error::from).and_then(|mut r| {
            let st = r.status().as_u16();
            let b = r.body_mut().with_config().limit(1 << 30).read_to_vec()?;
            if st != 200 {
                return Err(anyhow!("{url}: HTTP {st}"));
            }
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
        Ok(Index { base, mf, cls, feeds: info })
    }

    pub fn manifest(&self) -> &Value {
        &self.mf
    }

    /// Top-k results; a trailing '*' searches the last word as a prefix.
    pub fn search(&self, q: &str, k: usize) -> Result<(Vec<Hit>, Stat)> {
        let prefix = q.ends_with('*');
        let q = q.trim_end_matches('*').trim();
        let t0 = Instant::now();
        let nwords = common::words(q).into_iter().collect::<std::collections::HashSet<_>>().len().min(64);
        // one pass over every segment; hits of a segment that lacks some query word found elsewhere count it as missing
        let pass = |fuzzy: bool| -> Result<(Vec<(Vec<SegHit>, Counters)>, bool)> {
            let outs = http::par_map(&self.cls, self.cls.len().max(1), |c| {
                let mut cnt = Counters::default();
                let mut mask = 0u64;
                let r = c.search(q, prefix, fuzzy, k, &mut cnt, &mut mask)?;
                Ok((r, cnt, mask))
            })?;
            let all = outs.iter().fold(0u64, |m, o| m | o.2);
            let active = all.count_ones();
            let allow: u32 = if active >= 3 { 1 } else { 0 };
            let every = active as usize == nwords;
            Ok((outs.into_iter().map(|(hits, cnt, mask)| {
                let extra = (all & !mask).count_ones();
                let hits = hits.into_iter().filter_map(|mut h| {
                    if h.dist / 10 + extra > allow { return None; }
                    h.dist += 10 * extra;
                    Some(h)
                }).collect();
                (hits, cnt)
            }).collect(), every))
        };
        // Typo lookups cost tens of buckets per word in every segment; with hundreds of segments they made a
        // search thousands of requests. Exact words first: typo results rank after every full exact match, so
        // with k full exact matches (distinct files) they cannot reach the top k.
        let (mut outs, every) = pass(false)?;
        let mut rounds = outs.iter().map(|o| o.1.rounds).max().unwrap_or(0);
        let exact: std::collections::HashSet<(&str, u64)> = outs.iter().flat_map(|o| o.0.iter())
            .filter(|r| r.dist == 0).map(|r| (r.rec.fname.as_str(), r.rec.size)).collect();
        // BDX_ALWAYS_FUZZY=1: the old single pass, for checking that results do not change
        // every query word must exist exactly somewhere, or it may be a typo whose fix ranks above partial matches;
        // past MIN_EXACT full exact matches typo results would only be a tail after them, not worth ~70 requests a segment
        let enough = every && exact.len() >= k.min(MIN_EXACT) && std::env::var_os("BDX_ALWAYS_FUZZY").is_none();
        drop(exact);
        let (mut reqs, mut bytes): (u32, u64) = (outs.iter().map(|o| o.1.reqs).sum(), outs.iter().map(|o| o.1.bytes).sum());
        if !enough {
            outs = pass(true)?.0;
            rounds += outs.iter().map(|o| o.1.rounds).max().unwrap_or(0);
            reqs += outs.iter().map(|o| o.1.reqs).sum::<u32>();
            bytes += outs.iter().map(|o| o.1.bytes).sum::<u64>();
        }
        let stat = Stat { ms: t0.elapsed().as_secs_f64() * 1000.0, rounds, reqs, kb: bytes as f64 / 1024.0 };
        // merge: one entry per (name, size), best (distance, -popularity), earlier segment on ties
        type Rank = (u32, std::cmp::Reverse<u64>);
        let mut best: Vec<(Rank, usize, &SegHit)> = Vec::new();
        let mut bix: HashMap<(&str, u64), usize> = HashMap::new();
        // every segment's torrents of a (name, size): the same file published in several segments is one result
        // with all its torrents (more swarms to stream from), the best segment's first
        let mut also: Vec<Vec<(usize, &SegHit)>> = Vec::new();
        for (si, (res, _)) in outs.iter().enumerate() {
            for r in res {
                let key = (r.rec.fname.as_str(), r.rec.size);
                let rank = (r.dist, std::cmp::Reverse(r.rec.score));
                match bix.get(&key) {
                    Some(&i) => {
                        if rank < best[i].0 {
                            also[i].push((best[i].1, best[i].2));
                            best[i] = (rank, si, r);
                        } else {
                            also[i].push((si, r));
                        }
                    }
                    None => {
                        bix.insert(key, best.len());
                        best.push((rank, si, r));
                        also.push(vec![]);
                    }
                }
            }
        }
        let mut order: Vec<usize> = (0..best.len()).collect();
        order.sort_by(|&a, &b| best[a].0.cmp(&best[b].0));
        order.truncate(k);
        let refs_of = |i: usize| -> Vec<(usize, u64, u64)> {
            let mut v: Vec<(usize, u64, u64)> = best[i].2.rec.refs.iter().map(|&(t, f)| (best[i].1, t, f)).collect();
            for (si, r) in &also[i] { v.extend(r.rec.refs.iter().map(|&(t, f)| (*si, t, f))); }
            v.truncate(MAX_REFS);
            v
        };
        let picked: Vec<((Rank, usize, &SegHit), Vec<(usize, u64, u64)>)> = order.iter().map(|&i| (best[i], refs_of(i))).collect();
        // infohashes of every torrent that holds each result (one extra parallel read, not part of the search)
        let mut need: Vec<(usize, u64)> = picked.iter().flat_map(|(_, rs)| rs.iter().map(|&(si, t, _)| (si, t))).collect();
        need.sort();
        need.dedup();
        let mut sis: Vec<usize> = need.iter().map(|x| x.0).collect();
        sis.dedup();
        let got = http::par_map(&sis, sis.len().max(1), |&si| {
            let c = &self.cls[si];
            let tors = c.root["tors"].as_str().ok_or_else(|| anyhow!("root without tors"))?;
            let ts: Vec<u64> = need.iter().filter(|x| x.0 == si).map(|x| x.1).collect();
            let reqs: Vec<http::Req> = ts.iter().map(|&t| (tors.to_string(), t * 20, Some(20))).collect();
            let bs = c.rem.round(&reqs, &mut Counters::default())?;
            Ok(ts.into_iter().zip(bs).map(|(t, b)| ((si, t), hex(&b))).collect::<Vec<_>>())
        })?;
        let hs: HashMap<(usize, u64), String> = got.into_iter().flatten().collect();
        let out = picked
            .into_iter()
            .map(|((_, _, r), rs)| {
                let mut torrents: Vec<(String, u32)> = vec![];
                for (si, t, fi) in rs {
                    let h = hs[&(si, t)].clone();
                    if !torrents.iter().any(|x| x.0 == h) { torrents.push((h, fi as u32)); }
                }
                Hit {
                    name: r.rec.fname.clone(),
                    size: r.rec.size,
                    peers: r.rec.score.min(u32::MAX as u64) as u32,
                    torrent: r.rec.tname.clone(),
                    fuzzy: r.dist != 0,
                    torrents,
                }
            })
            .collect();
        Ok((out, stat))
    }
}

static DICT_SHA: std::sync::LazyLock<std::sync::Mutex<HashMap<String, String>>> = std::sync::LazyLock::new(Default::default);

fn hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

/// Magnet link of a hit's first torrent, the file selected with so=.
pub fn magnet(h: &Hit) -> Option<String> {
    let (ih, fi) = h.torrents.first()?;
    let mut s = format!("magnet:?xt=urn:btih:{ih}&dn={}&so={fi}", quote(&h.torrent, "/"));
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
