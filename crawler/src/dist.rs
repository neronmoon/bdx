//! Distributed collection: any crawler pushes the metadata it fetched (the raw info dicts) to an ingest endpoint,
//! a collector checks each record (sha1 of the info dict = infohash, so nobody can change another torrent's
//! name or files), appends new ones to its metadata log and publishes the index from it (pubr). The collector also
//! publishes a Bloom filter of the infohashes it has, so crawlers do not fetch them again.
//! Also: a mirror tool (copies a published index to a local directory any HTTP server can serve) and key/DHT tools.
use crate::bloom::Bloom;
use crate::pubr::{self, R2};
use base64::Engine;
use serde_json::{json, Value};
use std::collections::HashSet;
use std::io::{BufRead, BufWriter, Read, Seek, SeekFrom, Write};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

fn now() -> u64 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() }
fn log(m: &str) { eprintln!("[dist {}] {m}", now()); }
pub fn hex(b: &[u8]) -> String { b.iter().map(|x| format!("{x:02x}")).collect() }
pub fn unhex<const N: usize>(s: &str) -> Option<[u8; N]> {
    let s = s.trim();
    if s.len() != 2 * N { return None; }
    let mut o = [0u8; N];
    for i in 0..N { o[i] = u8::from_str_radix(s.get(2 * i..2 * i + 2)?, 16).ok()?; }
    Some(o)
}
fn sha1(b: &[u8]) -> [u8; 20] { use sha1::Digest; sha1::Sha1::digest(b).into() }

/// The hash the info goes by: SHA-1, for a v2-only torrent (no "pieces") the first 20 bytes of SHA-256.
fn infohash(info: &[u8]) -> [u8; 20] {
    match crate::bencode::decode(info) {
        Some(d) if d.get(b"meta version").and_then(|x| x.int()) == Some(2) && d.get(b"pieces").is_none() => { use sha2::Digest; sha2::Sha256::digest(info)[..20].try_into().unwrap() }
        _ => sha1(info),
    }
}

#[test]
fn a_v2_torrent_goes_by_sha256() {
    let (v1, v2, both) = (&b"d6:lengthi1e4:name1:a6:pieces0:e"[..], &b"d9:file treede12:meta versioni2e4:name1:ae"[..], &b"d9:file treede12:meta versioni2e4:name1:a6:pieces0:e"[..]);
    assert_eq!(infohash(v1), sha1(v1));
    assert_eq!(infohash(both), sha1(both));
    assert_ne!(infohash(v2), sha1(v2));
    for x in [v1, v2, both] { assert!(crate::meta::hash_ok(x, &infohash(x))); assert!(!crate::meta::hash_ok(x, &[7; 20])); }
}
fn b64() -> base64::engine::GeneralPurpose { base64::engine::general_purpose::STANDARD }
fn gzip(b: &[u8]) -> Vec<u8> { let mut e = flate2::write::GzEncoder::new(vec![], flate2::Compression::new(6)); e.write_all(b).unwrap(); e.finish().unwrap() }
fn gunzip(b: &[u8], max: usize) -> Option<Vec<u8>> {
    let mut o = vec![];
    flate2::read::GzDecoder::new(b).take(max as u64 + 1).read_to_end(&mut o).ok()?;
    (o.len() <= max).then_some(o)
}
fn http() -> reqwest::blocking::Client { reqwest::blocking::Client::builder().timeout(Duration::from_secs(120)).user_agent("bdx-crawler").build().unwrap() }

/// Push record of one fetched info dict (what a crawler sends; the collector trusts only info).
pub fn push_line(info: &[u8], via: &str, np: usize, pa: &[String]) -> String {
    json!({"info": b64().encode(info), "via": via, "np": np, "pa": pa, "t": now()}).to_string()
}

enum Batch { Lines(Vec<u8>), Wait, TooLong(u64) }

/// Whole lines from `off`: up to 4 MB of them, or one longer line alone (metadata of a big torrent), up to MAX_LINE.
/// bytes of lines per push: large, because the ingest Worker limits requests per minute (under MAX_BATCH, the collector's limit)
const PUSH_BATCH: usize = 12 << 20;
fn next_batch(f: &mut std::fs::File, off: u64, len: u64) -> std::io::Result<Batch> {
    f.seek(SeekFrom::Start(off))?;
    let mut buf = vec![0u8; ((len - off) as usize).min(PUSH_BATCH)];
    f.read_exact(&mut buf)?;
    if let Some(end) = buf.iter().rposition(|&c| c == b'\n') { buf.truncate(end + 1); return Ok(Batch::Lines(buf)); }
    let mut at = off + buf.len() as u64;
    let mut n = buf.len() as u64;
    while at < len {
        let mut more = vec![0u8; ((len - at) as usize).min(1 << 20)];
        f.read_exact(&mut more)?;
        at += more.len() as u64;
        let end = more.iter().position(|&c| c == b'\n');
        let take = end.map_or(more.len(), |e| e + 1);
        n += take as u64;
        if n <= MAX_LINE { buf.extend_from_slice(&more[..take]); }
        if end.is_some() { return Ok(if n <= MAX_LINE { Batch::Lines(buf) } else { Batch::TooLong(n) }); }
    }
    Ok(Batch::Wait)
}

/// Crawler side: every `secs` sends the new lines of the push file (gzipped, ≤ 4 MB raw per request) to `url`;
/// the offset sent so far is kept in <path>.off, so nothing is lost across restarts. A fully sent file is truncated.
/// Bytes collected but not sent yet: over --push-max-mb the crawler stops fetching metadata, so the disk can't fill up.
pub static PUSH_LAG: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

/// Gives the disk back what was sent already: the writer never pauses, so waiting for "everything sent" to truncate
/// the file could take forever. The file keeps its length, offsets stay valid.
fn free_head(path: &str, upto: u64) {
    let n = upto & !4095;
    if n == 0 { return; }
    let r = std::process::Command::new("fallocate").args(["--punch-hole", "--offset", "0", "--length", &n.to_string(), path]).status();
    if !matches!(r, Ok(s) if s.success()) { log(&format!("push: could not free the sent part of {path}: {r:?}")); }
}

pub fn pusher(path: String, url: String, secs: u64, w: Arc<Mutex<BufWriter<std::fs::File>>>) {
    let offp = format!("{path}.off");
    let mut off: u64 = std::fs::read_to_string(&offp).ok().and_then(|s| s.trim().parse().ok()).unwrap_or(0);
    let cl = http();
    free_head(&path, off);
    let mut pause = secs;
    loop {
        std::thread::sleep(Duration::from_secs(pause));
        pause = secs;
        let _ = w.lock().unwrap().flush();
        let Ok(mut f) = std::fs::File::open(&path) else { continue };
        let len = f.metadata().map(|m| m.len()).unwrap_or(0);
        if off > len { off = 0; }
        PUSH_LAG.store(len - off, std::sync::atomic::Ordering::Relaxed);
        // much was waiting: more has come meanwhile, look again soon
        if len - off > PUSH_BATCH as u64 { pause = secs.min(5); }
        while off < len {
            let Ok(buf) = next_batch(&mut f, off, len) else { break };
            let body = match buf {
                Batch::Lines(b) => b,
                // the last line is still being written
                Batch::Wait => break,
                Batch::TooLong(n) => { log(&format!("push: skipped a record of {} MB", n >> 20)); off += n; let _ = std::fs::write(&offp, off.to_string()); continue; }
            };
            let body = &body[..];
            let n = body.iter().filter(|&&c| c == b'\n').count();
            match cl.post(&url).header("content-type", "application/gzip").body(gzip(body)).send() {
                Ok(r) if r.status().is_success() => {
                    off += body.len() as u64;
                    let _ = std::fs::write(&offp, off.to_string());
                    free_head(&path, off);
                    PUSH_LAG.store(len - off, std::sync::atomic::Ordering::Relaxed);
                    log(&format!("push: {n} records sent: {}", r.text().unwrap_or_default().trim()));
                }
                // the receiver's requests-per-minute limit: normal while catching up
                Ok(r) if r.status().as_u16() == 429 => { pause = secs.min(10); break; }
                Ok(r) => { pause = secs; log(&format!("push: HTTP {}: {}", r.status(), r.text().unwrap_or_default().chars().take(200).collect::<String>())); break; }
                Err(e) => { pause = secs; log(&format!("push: {e}")); break; }
            }
        }
        // everything sent: start the file over (under the writer's lock, so no line is cut)
        if off == len && len > (64 << 20) {
            let g = w.lock().unwrap();
            if std::fs::metadata(&path).map(|m| m.len()).unwrap_or(0) == off && g.get_ref().set_len(0).is_ok() {
                off = 0;
                let _ = std::fs::write(&offp, "0");
            }
        }
    }
}

/// Crawler side: fetches the collector's filter every `secs` and hands it over.
pub fn filter_fetcher(url: String, secs: u64, set: impl Fn(Bloom) + Send + 'static) {
    let cl = http();
    loop {
        match cl.get(&url).send().and_then(|r| r.error_for_status()).and_then(|r| r.bytes()) {
            Ok(b) => match Bloom::from_bytes(&b) {
                Some(bl) => { log(&format!("filter: {} KB from {url}", b.len() >> 10)); set(bl) }
                None => log("filter: bad format"),
            },
            Err(e) => log(&format!("filter: {e}")),
        }
        std::thread::sleep(Duration::from_secs(secs));
    }
}

/// One metadata log line (the crawler's format) from a verified info dict.
fn meta_line(ih: &[u8; 20], info: &[u8], via: &str, np: u64, pa: &[String], t: u64) -> Option<String> {
    let m = crate::meta::parse(info)?;
    let from: Vec<std::net::SocketAddr> = pa.iter().filter_map(|a| a.parse().ok()).collect();
    if !crate::nets::keep(&m, &from) { return Some(json!({"ih": hex(ih)}).to_string()); }
    Some(json!({"ih": hex(ih), "name": m.name, "plen": m.piece_len, "t": t, "via": via, "np": np, "pa": pa.iter().take(8).collect::<Vec<_>>(),
        "files": m.files.iter().enumerate().map(|(i, (p, l))| match m.roots.get(i).filter(|r| !r.is_empty()) {
            Some(r) => json!([p, l, r]), None => json!([p, l]) }).collect::<Vec<_>>()}).to_string())
}

/// Infohashes already in a metadata log, its .done list, or any file with one infohash (or JSON line with "ih") per line.
fn load_known(paths: &[String], known: &mut HashSet<[u8; 20]>) {
    for p in paths {
        let Ok(f) = std::fs::File::open(p) else { continue };
        let before = known.len();
        if p.ends_with(".bin") {
            if let Err(e) = crate::hashlog::each(p, crate::hashlog::rec_of(p), |r| { known.insert(r[..20].try_into().unwrap()); }) { log(&format!("{p}: {e}")); }
            log(&format!("known: {} from {p}", known.len() - before));
            continue;
        }
        for l in std::io::BufReader::new(f).split(b'\n').map_while(Result::ok) {
            let s = String::from_utf8_lossy(&l);
            let h = if let Some(i) = s.find("\"ih\":\"") { s.get(i + 6..i + 46).map(|x| x.to_string()) } else { s.get(..40).map(|x| x.to_string()) };
            if let Some(ih) = h.and_then(|h| unhex::<20>(&h)) { known.insert(ih); }
        }
        log(&format!("known: {} from {p}", known.len() - before));
    }
}

/// What a sender (salted hash of its IP, from the batch name) has sent so far.
#[derive(Default, Clone)]
struct Sender { good: u64, bad: u64, checked: u64, alive: u64, banned_until: u64 }

/// Batches a sender must pass before only spot checks are made, torrents checked per batch until then and after.
const PROBATION: u64 = 48;
const SAMPLE_NEW: usize = 12;
const SAMPLE_OLD: usize = 3;
/// Below this share of torrents with peers a batch is refused; a sender that stays below it is banned.
const MIN_ALIVE: f64 = 0.5;
const BAN_SECS: u64 = 24 * 3600;

#[derive(Debug, PartialEq)]
enum Verdict { Accept, Reject, Ban, Unknown }

impl Sender {
    /// Counts one batch (good/bad records, `known` sampled torrents the DHT gave an answer for, `alive` of them with
    /// peers, `asked` sampled) and decides what to do with it. Unknown changes nothing: the batch is tried again later.
    fn judge(&mut self, good: u64, bad: u64, asked: u64, known: u64, alive: u64, now: u64) -> Verdict {
        if asked > 0 && known * 2 < asked { return Verdict::Unknown; }
        self.good += good;
        self.bad += bad;
        self.checked += known;
        self.alive += alive;
        let v = if self.bad >= 20 && self.bad * 5 > self.good + self.bad { Verdict::Ban }
            else if self.checked >= SAMPLE_NEW as u64 && (self.alive as f64) < MIN_ALIVE * self.checked as f64 { Verdict::Ban }
            // a few old-sender samples may be unlucky; a batch where none is alive is not
            else if known > 0 && if known >= 6 { (alive as f64) < MIN_ALIVE * known as f64 } else { alive == 0 } { Verdict::Reject }
            else { Verdict::Accept };
        // recent behaviour counts more than old
        if self.checked > 400 { self.checked /= 2; self.alive /= 2; }
        if self.good + self.bad > 20000 { self.good /= 2; self.bad /= 2; }
        if v == Verdict::Ban { *self = Sender { banned_until: now + BAN_SECS, ..Default::default() }; }
        v
    }
}

fn load_senders(path: &str) -> std::collections::HashMap<String, Sender> {
    let v: Value = std::fs::read(path).ok().and_then(|b| serde_json::from_slice(&b).ok()).unwrap_or(Value::Null);
    let g = |s: &Value, k: &str| s[k].as_u64().unwrap_or(0);
    v.as_object().map(|o| o.iter().map(|(k, s)| (k.clone(), Sender { good: g(s, "good"), bad: g(s, "bad"), checked: g(s, "checked"), alive: g(s, "alive"), banned_until: g(s, "banned_until") })).collect()).unwrap_or_default()
}

fn save_senders(path: &str, m: &std::collections::HashMap<String, Sender>) {
    let o: serde_json::Map<String, Value> = m.iter().map(|(k, s)| (k.clone(), json!({"good": s.good, "bad": s.bad, "checked": s.checked, "alive": s.alive, "banned_until": s.banned_until}))).collect();
    if std::fs::write(format!("{path}.tmp"), Value::Object(o).to_string()).is_ok() { let _ = std::fs::rename(format!("{path}.tmp"), path); }
}

/// Looks for peers of the given infohashes in the DHT, all at once: (answers, how many have peers).
fn sample_alive(ihs: &[[u8; 20]]) -> (u64, u64) {
    let r: Vec<Option<bool>> = std::thread::scope(|s| {
        let hs: Vec<_> = ihs.iter().map(|ih| s.spawn(move || crate::dhtkv::alive(ih, 10))).collect();
        hs.into_iter().map(|h| h.join().unwrap_or(None)).collect()
    });
    (r.iter().flatten().count() as u64, r.iter().filter(|x| **x == Some(true)).count() as u64)
}

pub struct CollectCfg {
    /// check samples of every batch for live peers (off only for closed setups)
    pub check: bool,
    pub pc: pubr::Cfg,
    /// R2 key prefix the ingest endpoint writes to ("incoming/<feed>/")
    pub incoming: String,
    pub every: u64,
    pub filter_secs: u64,
    pub known: Vec<String>,
    /// publish only: no ingest (a feed built from an existing log)
    pub ingest: bool,
}

/// Collector: ingest → metadata log → publisher (its own thread, same as the crawler's).
pub fn collect(cc: CollectCfg) {
    let r2 = R2::from_env().expect("R2_ACCOUNT/R2_KEY/R2_SECRET not set");
    let (log_path, bucket, prefix) = (cc.pc.log.clone(), cc.pc.bucket.clone(), cc.pc.prefix.clone());
    if let Some(d) = std::path::Path::new(&log_path).parent() { let _ = std::fs::create_dir_all(d); }
    let mut known: HashSet<[u8; 20]> = HashSet::new();
    let done = crate::hashlog::done_path(&log_path);
    crate::hashlog::convert(&format!("{log_path}.done"), &done, crate::hashlog::DONE).expect("convert the .done list");
    let mut paths = vec![log_path.clone(), done];
    paths.extend(cc.known.iter().cloned());
    load_known(&paths, &mut known);
    let _ = std::fs::OpenOptions::new().create(true).append(true).open(&log_path);
    let pc = cc.pc;
    std::thread::spawn(move || pubr::run(pc));
    let mut out = BufWriter::new(std::fs::OpenOptions::new().create(true).append(true).open(&log_path).expect("open log"));
    let known = std::cell::RefCell::new(known);
    let ic = IngestCfg { bucket, prefix, incoming: cc.incoming, every: cc.every, filter_secs: cc.filter_secs, check: cc.check, ingest: cc.ingest, senders_path: format!("{log_path}.senders.json"), par: 4 };
    ingest_loop(ic, &r2, |ih| known.borrow().contains(ih),
        |fresh| {
            let text: String = fresh.iter().flat_map(|(_, l)| [l.as_str(), "\n"]).collect();
            let ok = append_all(&mut out, &text);
            if ok { known.borrow_mut().extend(fresh.iter().map(|x| x.0)); }
            ok
        },
        || {
            let k = known.borrow();
            let mut b = Bloom::new(k.len() + k.len() / 4);
            for ih in k.iter() { b.add(ih); }
            (b, k.len())
        });
}

/// Appends text to a log as a whole: on an error (disk full) the file is cut back, so a later try does not repeat lines.
pub fn append_all(w: &mut BufWriter<std::fs::File>, text: &str) -> bool {
    if w.flush().is_err() { return false; }
    let f = w.get_mut();
    let Ok(len) = f.metadata().map(|m| m.len()) else { return false };
    if f.write_all(text.as_bytes()).is_ok() { return true; }
    let _ = f.set_len(len);
    false
}

/// A crawler sends at most 4 MB of records per batch (pusher); the collector shares its memory with a crawler, so
/// a gzip bomb must not get far.
const MAX_BATCH: usize = 16 << 20;
/// Longest record sent: the collector and the ingest Worker take up to 16 MB.
const MAX_LINE: u64 = 15 << 20;

pub struct IngestCfg {
    pub bucket: String, pub prefix: String, pub incoming: String, pub every: u64, pub filter_secs: u64,
    pub check: bool, pub ingest: bool, pub senders_path: String,
    /// batches read and checked at the same time
    pub par: usize,
}

/// One pushed batch, unpacked. `fresh`: infohash and metadata log line of every good record.
struct Batch1 { key: String, by: String, fresh: Vec<([u8; 20], String)>, dup: u64, bad: u64, pick: Vec<[u8; 20]> }

fn read_batch(key: String, by: String, body: &[u8]) -> Batch1 {
    let mut b = Batch1 { key, by, fresh: vec![], dup: 0, bad: 0, pick: vec![] };
    // a body that does not unpack is as bad as a batch of bad records
    let raw = gunzip(body, MAX_BATCH).unwrap_or_else(|| { b.bad += 20; vec![] });
    for l in raw.split(|&c| c == b'\n').filter(|l| !l.is_empty()) {
        let Ok(r) = serde_json::from_slice::<Value>(l) else { b.bad += 1; continue };
        let Some(info) = r["info"].as_str().and_then(|s| b64().decode(s).ok()) else { b.bad += 1; continue };
        // the infohash is computed here, never taken from the record
        let ih = infohash(&info);
        let pa: Vec<String> = r["pa"].as_array().map(|a| a.iter().filter_map(|x| x.as_str()).filter(|s| s.parse::<std::net::SocketAddr>().is_ok()).map(String::from).collect()).unwrap_or_default();
        match meta_line(&ih, &info, r["via"].as_str().unwrap_or("push"), r["np"].as_u64().unwrap_or(0), &pa, r["t"].as_u64().unwrap_or(now()).min(now())) {
            Some(line) => b.fresh.push((ih, line)),
            None => b.bad += 1,
        }
    }
    b
}

/// Reads batches pushed by other crawlers, for ever: checks them, hands new torrents to `accept` (which writes them to
/// the metadata log; false = not written, the batch stays), and publishes the filter of known infohashes.
pub fn ingest_loop(cc: IngestCfg, r2: &R2, known: impl Fn(&[u8; 20]) -> bool, mut accept: impl FnMut(&[([u8; 20], String)]) -> bool, bloom: impl Fn() -> (Bloom, usize)) {
    let (bucket, prefix) = (cc.bucket.clone(), cc.prefix.clone());
    let senders_path = cc.senders_path.clone();
    let mut senders = load_senders(&senders_path);
    let mut last_filter: Option<Instant> = None;
    let mut known_at_filter = usize::MAX;
    loop {
        if last_filter.map_or(true, |t| t.elapsed().as_secs() >= cc.filter_secs) {
            let (b, n) = bloom();
            let bytes = b.to_bytes();
            if n == known_at_filter { last_filter = Some(Instant::now()); } else {
            match r2.put(&bucket, &format!("{prefix}/filter.bin"), bytes.clone(), "application/octet-stream", "public, max-age=300") {
                Ok(()) => { log(&format!("filter: {n} infohashes, {} KB", bytes.len() >> 10)); last_filter = Some(Instant::now()); known_at_filter = n; }
                Err(e) => log(&format!("filter: {e}")),
            } }
        }
        if cc.ingest {
            match r2.list(&bucket, &cc.incoming) {
                Err(e) => log(&format!("list: {e}")),
                Ok(mut keys) => {
                    keys.sort();
                    // Several batches at a time: nearly all of a batch's time is waiting for the bucket and the DHT.
                    // Only the waiting is parallel; judging and writing go one batch after another, oldest first.
                    'pass: for chunk in keys.chunks(cc.par.max(1)) {
                        let mut got: Vec<Batch1> = std::thread::scope(|s| {
                            let hs: Vec<_> = chunk.iter().filter_map(|(k, _)| {
                                // <ms>-<sender>-<random>.jsonl.gz
                                let by = k.rsplit('/').next().and_then(|n| n.split('-').nth(1)).unwrap_or("?").to_string();
                                if senders.get(&by).is_some_and(|s| s.banned_until > now()) {
                                    log(&format!("ingest {k}: sender banned, dropped"));
                                    let _ = r2.delete(&bucket, k);
                                    return None;
                                }
                                let bucket = &bucket;
                                Some(s.spawn(move || match r2.get(bucket, k) {
                                    Ok((200, body)) => Some(read_batch(k.clone(), by, &body)),
                                    Ok((st, _)) => { log(&format!("get {k}: HTTP {st}")); None }
                                    Err(e) => { log(&e); None }
                                }))
                            }).collect();
                            hs.into_iter().filter_map(|h| h.join().ok().flatten()).collect()
                        });
                        let mut seen: HashSet<[u8; 20]> = HashSet::new();
                        for b in got.iter_mut() {
                            let n = b.fresh.len();
                            b.fresh.retain(|(ih, _)| !known(ih) && seen.insert(*ih));
                            b.dup = (n - b.fresh.len()) as u64;
                            // infohashes are honest by construction, but the torrents may be made up: do some have peers?
                            let old = senders.get(&b.by).is_some_and(|s| s.checked >= PROBATION);
                            let n = if !cc.check { 0 } else if old { SAMPLE_OLD } else { SAMPLE_NEW };
                            b.pick = { use rand::seq::SliceRandom; b.fresh.choose_multiple(&mut rand::thread_rng(), n).map(|x| x.0).collect() };
                        }
                        let checks: Vec<(u64, u64)> = std::thread::scope(|s| {
                            let hs: Vec<_> = got.iter().map(|b| s.spawn(|| sample_alive(&b.pick))).collect();
                            hs.into_iter().map(|h| h.join().unwrap_or((0, 0))).collect()
                        });
                        let (mut gone, mut stop) = (vec![], false);
                        for (b, (answers, alive)) in got.iter().zip(checks) {
                            let k = &b.key;
                            let s = senders.entry(b.by.clone()).or_default();
                            // banned for an earlier batch of this chunk
                            if s.banned_until > now() { log(&format!("ingest {k}: sender banned, dropped")); gone.push(k); continue; }
                            let v = s.judge(b.fresh.len() as u64 + b.dup, b.bad, b.pick.len() as u64, answers, alive, now());
                            let line = format!("ingest {k}: {} new, {} known, {} bad, {alive}/{answers} of {} sampled have peers", b.fresh.len(), b.dup, b.bad, b.pick.len());
                            match v {
                                Verdict::Unknown => { log(&format!("{line}: no DHT answers, kept for later")); stop = true; break; }
                                Verdict::Reject => log(&format!("{line}: refused")),
                                Verdict::Ban => log(&format!("{line}: refused, sender banned for {} h", BAN_SECS / 3600)),
                                Verdict::Accept => {
                                    if !accept(&b.fresh) { log(&format!("{line}: could not be written, kept for later")); stop = true; break; }
                                    log(&line);
                                }
                            }
                            gone.push(k);
                        }
                        save_senders(&senders_path, &senders);
                        std::thread::scope(|s| for k in gone {
                            let bucket = &bucket;
                            s.spawn(move || if let Err(e) = r2.delete(bucket, k) { log(&format!("delete {k}: {e}")) });
                        });
                        if stop { break 'pass; }
                    }
                }
            }
        }
        std::thread::sleep(Duration::from_secs(cc.every));
    }
}

/// Filter of every infohash in <log>.done.bin and in the log after its freed (hole-punched) head, streamed: no set in memory.
pub fn log_bloom(log_path: &str, punched: u64) -> (Bloom, usize) {
    let done = crate::hashlog::done_path(log_path);
    let len = |p: &str| std::fs::metadata(p).map(|m| m.len()).unwrap_or(0);
    // a log line is never under 100 bytes
    let cap = len(&done) / crate::hashlog::DONE as u64 + len(log_path).saturating_sub(punched) / 100;
    let mut b = Bloom::new(cap as usize);
    let mut n = 0;
    let _ = crate::hashlog::each(&done, crate::hashlog::DONE, |r| { b.add(r.try_into().unwrap()); n += 1; });
    for (p, from) in [(log_path, punched)] {
        let Ok(mut f) = std::fs::File::open(p) else { continue };
        if std::io::Seek::seek(&mut f, std::io::SeekFrom::Start(from)).is_err() { continue; }
        for l in std::io::BufReader::new(f).split(b'\n').map_while(Result::ok) {
            let h = match l.windows(6).position(|w| w == b"\"ih\":\"") { Some(i) => l.get(i + 6..i + 46), None => l.get(..40) };
            if let Some(ih) = h.and_then(|h| std::str::from_utf8(h).ok()).and_then(unhex::<20>) { b.add(&ih); n += 1; }
        }
    }
    (b, n)
}

/// Torrents for segments published before --torrents: downloads each one listed in the manifest without a btih, writes
/// its files.json (sizes and hashes) and t/<btih>.torrent. Prints "<segment id> <btih>" lines for the publisher's state.
pub fn backfill_torrents(bucket: &str, prefix: &str, mirrors: &[String], tmp: &str) -> Result<(), String> {
    let r2 = R2::from_env().ok_or("R2_* not set")?;
    let (st, mf) = r2.get(bucket, &format!("{prefix}/manifest.json"))?;
    if st != 200 { return Err(format!("manifest: HTTP {st}")); }
    let mf: Value = serde_json::from_slice(&mf).map_err(|e| e.to_string())?;
    for s in mf["segments"].as_array().into_iter().flatten() {
        let Some(id) = s["id"].as_str().filter(|_| !s["btih"].is_string()) else { continue };
        let dir = format!("{tmp}/{id}");
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
        let mut names: Vec<String> = vec![];
        for (k, size) in r2.list(bucket, &format!("{prefix}/{id}/"))? {
            let n = k.rsplit('/').next().unwrap_or("").to_string();
            if n.is_empty() || n == "files.json" { continue; }
            let (st, b) = r2.get(bucket, &k)?;
            if st != 200 || b.len() as u64 != size { return Err(format!("{k}: HTTP {st}, {} of {size} bytes", b.len())); }
            std::fs::write(format!("{dir}/{n}"), b).map_err(|e| e.to_string())?;
            names.push(n);
        }
        // merged away since the manifest was read
        if !names.iter().any(|n| n == "root.json") { let _ = std::fs::remove_dir_all(&dir); continue; }
        names.sort();
        let list: Vec<Value> = names.iter().map(|n| { let b = std::fs::read(format!("{dir}/{n}")).unwrap_or_default(); json!([n, b.len(), sha256_hex(&b)]) }).collect();
        let fj = serde_json::to_vec(&list).unwrap();
        std::fs::write(format!("{dir}/files.json"), &fj).map_err(|e| e.to_string())?;
        names.push("files.json".into());
        names.sort();
        let (t, ih) = crate::torrent::make(&dir, id, &names, 1 << 18, mirrors, false).map_err(|e| e.to_string())?;
        let cache = "public, max-age=31536000, immutable";
        r2.put(bucket, &format!("{prefix}/{id}/files.json"), fj, "application/json", cache)?;
        r2.put(bucket, &format!("{prefix}/t/{}.torrent", hex(&ih)), t, "application/x-bittorrent", cache)?;
        println!("{id} {}", hex(&ih));
        let _ = std::fs::remove_dir_all(&dir);
    }
    Ok(())
}

/// Verifies a signed manifest against the expected key; returns the signed content.
pub fn verify_manifest(mf: &Value, pk: &[u8; 32]) -> Result<Value, String> {
    use ed25519_dalek::Verifier;
    let signed = mf["signed"].as_str().ok_or("manifest is not signed")?;
    let sig = mf["sig"].as_str().and_then(unhex::<64>).ok_or("bad sig")?;
    let vk = ed25519_dalek::VerifyingKey::from_bytes(pk).map_err(|e| e.to_string())?;
    vk.verify(signed.as_bytes(), &ed25519_dalek::Signature::from_bytes(&sig)).map_err(|_| "signature does not match".to_string())?;
    let m: Value = serde_json::from_str(signed).map_err(|e| e.to_string())?;
    if m["pubkey"].as_str() != Some(&hex(pk)) { return Err("manifest of another key".into()); }
    Ok(m)
}

fn sha256_hex(b: &[u8]) -> String { pubr::sha256_hex(b) }

/// Copies a published index (manifest, dictionaries, segments with files.json, torrents) into a directory; files
/// already there with the right hash are kept, so a rerun only fetches what is new. Serve the directory with any
/// HTTP server that answers Range requests, and add its URL to the feed's mirrors.
pub fn mirror(from: &str, out: &str, pk: Option<[u8; 32]>) -> Result<(), String> {
    let cl = http();
    let from = from.trim_end_matches('/');
    let get = |url: &str| -> Result<Option<Vec<u8>>, String> {
        for att in 0..4 {
            match cl.get(url).send() {
                Ok(r) if r.status().as_u16() == 404 => return Ok(None),
                Ok(r) if r.status().is_success() => return r.bytes().map(|b| Some(b.to_vec())).map_err(|e| e.to_string()),
                Ok(r) => if att == 3 { return Err(format!("{url}: HTTP {}", r.status())) },
                Err(e) => if att == 3 { return Err(format!("{url}: {e}")) },
            }
            std::thread::sleep(Duration::from_secs(1 << att));
        }
        unreachable!()
    };
    let raw = get(&format!("{from}/manifest.json?{}", now()))?.ok_or("no manifest")?;
    let mf: Value = serde_json::from_slice(&raw).map_err(|e| e.to_string())?;
    let m = match pk { Some(pk) => verify_manifest(&mf, &pk)?, None => mf.clone() };
    let origin = { let i = from.find("://").map(|i| i + 3).unwrap_or(0); from[..from[i..].find('/').map(|j| i + j).unwrap_or(from.len())].to_string() };
    let canon = m["path"].as_str().unwrap_or("").to_string();
    let save = |rel: &str, b: &[u8]| -> Result<(), String> {
        let p = format!("{out}/{rel}");
        if let Some(d) = std::path::Path::new(&p).parent() { std::fs::create_dir_all(d).map_err(|e| e.to_string())?; }
        std::fs::write(&p, b).map_err(|e| e.to_string())
    };
    let have = |rel: &str, sha: Option<&str>| -> bool {
        std::fs::read(format!("{out}/{rel}")).ok().is_some_and(|b| sha.map_or(true, |s| sha256_hex(&b) == s))
    };
    let (mut got, mut kept, mut bytes, mut skipped) = (0, 0, 0u64, vec![]);
    for d in m["dicts"].as_array().cloned().unwrap_or_default() {
        let (Some(name), Some(sha)) = (d[0].as_str(), d[1].as_str()) else { continue };
        let rel = name.strip_prefix(&format!("{canon}/")).ok_or_else(|| format!("dictionary {name} outside {canon}"))?;
        if have(rel, Some(sha)) { kept += 1; continue; }
        let b = get(&format!("{origin}{name}"))?.ok_or(format!("missing {name}"))?;
        if sha256_hex(&b) != sha { return Err(format!("{name}: hash mismatch")); }
        bytes += b.len() as u64; got += 1;
        save(rel, &b)?;
    }
    if let Some(bt) = m["dicts_btih"].as_str() {
        let rel = format!("t/{bt}.torrent");
        if !have(&rel, None) { if let Some(b) = get(&format!("{from}/{rel}"))? { if hex(&sha1_info(&b).unwrap_or_default()) == bt { save(&rel, &b)?; got += 1; } } }
    }
    for s in m["segments"].as_array().cloned().unwrap_or_default() {
        let id = s["id"].as_str().unwrap_or("").to_string();
        let Some(fj) = get(&format!("{from}/{id}/files.json"))? else { skipped.push(id); continue };
        if let Some(h) = id.strip_prefix('c') { if !sha256_hex(&fj).starts_with(h) { return Err(format!("{id}: files.json does not match the id")); } }
        let list: Vec<Value> = serde_json::from_slice(&fj).map_err(|e| e.to_string())?;
        for f in list {
            let (Some(n), sha) = (f[0].as_str(), f[2].as_str()) else { continue };
            let rel = format!("{id}/{n}");
            if have(&rel, sha) { kept += 1; continue; }
            let b = get(&format!("{from}/{rel}"))?.ok_or(format!("missing {rel}"))?;
            if sha.is_some_and(|h| sha256_hex(&b) != h) { return Err(format!("{rel}: hash mismatch")); }
            bytes += b.len() as u64; got += 1;
            save(&rel, &b)?;
        }
        save(&format!("{id}/files.json"), &fj)?;
        if let Some(bt) = s["btih"].as_str() {
            let rel = format!("t/{bt}.torrent");
            if !have(&rel, None) { if let Some(b) = get(&format!("{from}/{rel}"))? { if hex(&sha1_info(&b).unwrap_or_default()) == bt { save(&rel, &b)?; got += 1; } } }
        }
    }
    // the newest manifest snapshot the DHT points to: with it a seeding mirror serves readers that have no HTTP at all
    if let Some(ih) = pk.and_then(|pk| crate::dhtkv::get(&pk, b"", 15)).and_then(|i| crate::bencode::decode(&i.v)?.get(b"ih")?.bytes().map(hex)) {
        let rel = format!("snap/{ih}.torrent");
        if !have(&rel, None) {
            if let Some(t) = get(&format!("{from}/{rel}"))? {
                let name = crate::bencode::decode(&t).and_then(|d| d.get(b"info")?.get(b"name")?.bytes().map(|b| String::from_utf8_lossy(b).into_owned())).unwrap_or_default();
                let safe = !name.is_empty() && name.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'.') && !name.starts_with('.');
                if safe && hex(&sha1_info(&t).unwrap_or_default()) == ih {
                    if let Some(b) = get(&format!("{from}/snap/{name}"))? { save(&format!("snap/{name}"), &b)?; save(&rel, &t)?; got += 2; }
                }
            }
        }
    }
    // the manifest last: a mirror never lists a segment it does not have
    save("manifest.json", &raw)?;
    log(&format!("mirror {from} -> {out}: {got} files fetched ({:.1} MB), {kept} already there{}", bytes as f64 / 1e6,
        if skipped.is_empty() { String::new() } else { format!(", {} segments without files.json skipped (older format)", skipped.len()) }));
    Ok(())
}

/// Infohash of a .torrent (sha1 of its info dictionary, found by re-encoding the decoded value).
pub fn sha1_info(t: &[u8]) -> Option<[u8; 20]> {
    let d = crate::bencode::decode(t)?;
    let mut b = vec![];
    crate::dhtkv::enc(d.get(b"info")?, &mut b);
    Some(sha1(&b))
}

/// files.json for segments published before it existed (names and sizes from a bucket listing, no hashes).
pub fn backfill(bucket: &str, prefix: &str) -> Result<(), String> {
    let r2 = R2::from_env().ok_or("R2_* not set")?;
    let mut by: std::collections::BTreeMap<String, Vec<(String, u64)>> = Default::default();
    for (k, sz) in r2.list(bucket, &format!("{prefix}/"))? {
        let rest = &k[prefix.len() + 1..];
        if let Some((seg, name)) = rest.split_once('/') { if !name.contains('/') { by.entry(seg.to_string()).or_default().push((name.to_string(), sz)); } }
    }
    let mut n = 0;
    for (seg, files) in by {
        if !files.iter().any(|f| f.0 == "root.json") || files.iter().any(|f| f.0 == "files.json") { continue; }
        let list: Vec<Value> = files.iter().map(|(n, s)| json!([n, s, null])).collect();
        r2.put(bucket, &format!("{prefix}/{seg}/files.json"), serde_json::to_vec(&list).unwrap(), "application/json", "public, max-age=31536000, immutable")?;
        n += 1;
    }
    log(&format!("backfill: files.json written for {n} segments"));
    Ok(())
}

pub fn keygen(path: &str) -> Result<String, String> {
    use std::os::unix::fs::OpenOptionsExt;
    if std::path::Path::new(path).exists() { return Err(format!("{path} exists")); }
    let seed: [u8; 32] = rand::random();
    let mut f = std::fs::OpenOptions::new().create_new(true).write(true).mode(0o600).open(path).map_err(|e| e.to_string())?;
    writeln!(f, "{}", hex(&seed)).map_err(|e| e.to_string())?;
    Ok(hex(&ed25519_dalek::SigningKey::from_bytes(&seed).verifying_key().to_bytes()))
}

pub fn read_key(path: &str) -> Option<[u8; 32]> { unhex::<32>(&std::fs::read_to_string(path).ok()?) }

/// Magnet links of a published index: the dictionaries and every segment, with the mirrors as web seeds (ws=).
pub fn magnets(from: &str, pk: Option<[u8; 32]>) -> Result<Vec<String>, String> {
    let from = from.trim_end_matches('/');
    let mf: Value = http().get(format!("{from}/manifest.json?{}", now())).send().and_then(|r| r.error_for_status()).and_then(|r| r.bytes())
        .map_err(|e| e.to_string()).and_then(|b| serde_json::from_slice(&b).map_err(|e| e.to_string()))?;
    let m = match pk { Some(pk) => verify_manifest(&mf, &pk)?, None => mf };
    let mut roots: Vec<String> = m["mirrors"].as_array().map(|a| a.iter().filter_map(|x| x.as_str()).map(|s| s.trim_end_matches('/').to_string()).collect()).unwrap_or_default();
    if roots.is_empty() { roots.push(from.to_string()); }
    let one = |btih: &str, name: &str, sub: &str| -> String {
        let ws: String = roots.iter().map(|r| format!("&ws={}", pubr::uenc(&format!("{r}/{sub}"), false))).collect();
        format!("magnet:?xt=urn:btih:{btih}&dn={name}{ws}")
    };
    let mut out = vec![];
    if let (Some(bt), Some(n)) = (m["dicts_btih"].as_str(), m["dicts"][0][0].as_str().and_then(|n| n.rsplit('/').nth(1))) { out.push(one(bt, n, "dicts/")); }
    for s in m["segments"].as_array().into_iter().flatten() {
        if let (Some(bt), Some(id)) = (s["btih"].as_str(), s["id"].as_str()) { out.push(one(bt, id, "")); }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    #[cfg(target_os = "linux")]
    fn sent_head_is_freed() {
        use std::os::unix::fs::MetadataExt;
        let p = std::env::temp_dir().join(format!("bdx-free-{}", std::process::id()));
        let t: Vec<u8> = (0..3u32 << 20).map(|i| (i % 251) as u8).collect();
        std::fs::write(&p, &t).unwrap();
        std::fs::File::open(&p).unwrap().sync_all().unwrap();
        let off = (2 << 20) + 100;
        free_head(p.to_str().unwrap(), off);
        let (m, b) = (std::fs::metadata(&p).unwrap(), std::fs::read(&p).unwrap());
        let _ = std::fs::remove_file(&p);
        assert_eq!(m.len(), t.len() as u64);
        assert!(b[off as usize..] == t[off as usize..], "unsent bytes changed");
        assert!(b[..2 << 20].iter().all(|&x| x == 0), "sent bytes are still there");
        assert!(m.blocks() * 512 < 2 << 20, "{} blocks", m.blocks());
    }
    #[test]
    fn long_lines_do_not_stop_the_queue() {
        let p = std::env::temp_dir().join(format!("bdx-push-{}", std::process::id()));
        let mut t = b"a\nb\n".to_vec();
        t.extend(vec![b'x'; 13 << 20]); t.push(b'\n');       // over one batch: goes alone
        t.extend(vec![b'y'; 16 << 20]); t.push(b'\n');      // over MAX_LINE: skipped
        t.extend(b"c\npart");
        std::fs::write(&p, &t).unwrap();
        let (mut f, len, mut off, mut got) = (std::fs::File::open(&p).unwrap(), t.len() as u64, 0u64, vec![]);
        loop {
            match next_batch(&mut f, off, len).unwrap() {
                Batch::Lines(b) => { off += b.len() as u64; got.push(b.len()) }
                Batch::TooLong(n) => { off += n; got.push(0) }
                Batch::Wait => break,
            }
        }
        let _ = std::fs::remove_file(&p);
        assert_eq!(got, [4, (13 << 20) + 1, 0, 2]);
    }
    #[test]
    fn sender_verdicts() {
        // honest: most samples alive
        let mut s = Sender::default();
        for _ in 0..5 { assert_eq!(s.judge(50, 0, 12, 12, 11, 100), Verdict::Accept); }
        // one made-up batch from a trusted sender is refused, more of them get it banned
        assert_eq!(s.judge(50, 0, 3, 3, 0, 100), Verdict::Reject);
        let mut n = 0;
        while s.judge(50, 0, 3, 3, 0, 100) != Verdict::Ban { n += 1; assert!(n < 40); }
        assert_eq!(s.banned_until, 100 + BAN_SECS);
        // a new sender of made-up torrents is banned at once
        assert_eq!(Sender::default().judge(40, 0, 12, 12, 0, 100), Verdict::Ban);
        // garbage records
        assert_eq!(Sender::default().judge(0, 30, 0, 0, 0, 100), Verdict::Ban);
        // no DHT: no decision, nothing counted
        let mut u = Sender::default();
        assert_eq!(u.judge(40, 0, 12, 3, 0, 100), Verdict::Unknown);
        assert_eq!(u.good + u.checked, 0);
    }
}
