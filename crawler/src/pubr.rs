//! Streaming publisher: tails the metadata log and publishes it to R2 as index segments.
//!
//! The log (--meta-out) is the write-ahead log: a segment is a byte range of it. Every --seg-secs the new
//! complete lines become a level-0 segment; when --fanout segments of one level pile up, they are merged into
//! one segment of the next level (rebuilt from their byte range), up to --seg-max torrents per segment.
//! A segment is built by a child process (this binary, build-seg, at nice 19) so the crawler's memory and CPU
//! stay its own. Bigger ones (--fold-max) are built from the archived parts of the log by a thread beside this. Files are immutable under <prefix>/<segment id>/; the manifest (<prefix>/manifest.json,
//! max-age 15 s) lists the live segments. State (log offset and segment list) is in <dir>/state.json.
use serde_json::{json, Value};
use std::io::{Read, Seek, SeekFrom};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub struct Cfg {
    pub log: String, pub dir: String, pub bucket: String, pub prefix: String, pub dicts: String, pub dict_key: String,
    pub seg_secs: u64, pub fanout: usize, pub seg_max: u64, pub legacy: String, pub seg_bytes: u64, pub build_nice: i32,
    /// archived segments are folded into ones of up to this many torrents, in the background (0: off)
    pub fold_max: u64,
    /// segments out of the manifest are deleted after this many seconds (0: kept for ever)
    pub drop_old: u64,
    /// every so many seconds: the dictionary of the search client from the word lists of all segments (0: off)
    pub words_secs: u64,
    /// segments without the table of deletions (every client in use must have the dictionary)
    pub no_del: bool,
    /// no segments at all: the log goes to archives (raw/<id>.jsonl.gz), of which layers of the index are made elsewhere
    pub raw: bool,
    pub dist: Dist,
}

/// Distribution options (all off by default, so a plain publisher writes what it always wrote).
#[derive(Default, Clone)]
pub struct Dist {
    /// ed25519 seed: the manifest carries "signed" (its JSON as a string) and "sig"; also signs the DHT pointer
    pub sign: Option<[u8; 32]>,
    /// public bases of this prefix (https://host/prefix): listed in the manifest, web seeds of the torrents
    pub mirrors: Vec<String>,
    /// segment id = "c" + sha256(files.json)[..24]: a mirror cannot swap a segment's contents unnoticed
    pub content_ids: bool,
    /// every segment also as a torrent (<prefix>/t/<btih>.torrent, web seeds = mirrors)
    pub torrents: bool,
    /// every N s: a manifest snapshot as a torrent and a BEP 46 pointer to it in the DHT (0 = off)
    pub snap_secs: u64,
}

impl Dist {
    fn on(&self) -> bool { self.sign.is_some() || self.content_ids || self.torrents || !self.mirrors.is_empty() }
    fn webseeds(&self, sub: &str) -> Vec<String> { self.mirrors.iter().map(|m| format!("{}/{sub}", m.trim_end_matches('/'))).collect() }
}

pub(crate) struct R2 { scheme: String, host: String, key: String, secret: String, http: reqwest::blocking::Client }

/// S3 URI encoding: unreserved characters stay, the rest is %XX (and '/' too unless it separates a key's parts)
pub(crate) fn uenc(s: &str, slash: bool) -> String {
    let mut o = String::new();
    for &b in s.as_bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) || (slash && b == b'/') { o.push(b as char); } else { o += &format!("%{b:02X}"); }
    }
    o
}

fn now() -> u64 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() }

fn hmac(k: &[u8], m: &[u8]) -> Vec<u8> {
    use hmac::Mac;
    let mut h = hmac::Hmac::<sha2::Sha256>::new_from_slice(k).unwrap();
    h.update(m);
    h.finalize().into_bytes().to_vec()
}
fn hexs(b: &[u8]) -> String { b.iter().map(|x| format!("{x:02x}")).collect() }
fn sha_hex(b: &[u8]) -> String { use sha2::Digest; hexs(&sha2::Sha256::digest(b)) }

/// (YYYYMMDD, YYYYMMDDTHHMMSSZ) for a unix time
fn amz_date(t: u64) -> (String, String) {
    let (days, s) = ((t / 86400) as i64, t % 86400);
    // civil from days (H. Hinnant)
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z - era * 146097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + (m <= 2) as i64;
    let date = format!("{y:04}{m:02}{d:02}");
    (date.clone(), format!("{date}T{:02}{:02}{:02}Z", s / 3600, s / 60 % 60, s % 60))
}

impl R2 {
    pub(crate) fn from_env() -> Option<R2> {
        let g = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
        // R2_ENDPOINT (http://host:port): another S3 server, for tests
        let (scheme, host) = match g("R2_ENDPOINT") {
            Some(e) => { let (s, h) = e.split_once("://")?; (s.to_string(), h.to_string()) }
            None => ("https".to_string(), format!("{}.r2.cloudflarestorage.com", g("R2_ACCOUNT")?)),
        };
        Some(R2 { scheme, host, key: g("R2_KEY")?, secret: g("R2_SECRET")?,
            http: reqwest::blocking::Client::builder().timeout(Duration::from_secs(120)).build().ok()? })
    }
    /// One signed S3 request (retried on transport errors and 5xx); returns the status and body of the answer.
    pub(crate) fn req(&self, method: &str, bucket: &str, key: &str, query: &[(&str, String)], body: Vec<u8>, ctype: &str, cache: &str) -> Result<(u16, Vec<u8>), String> {
        let mut err = String::new();
        let mut q: Vec<(String, String)> = query.iter().map(|(k, v)| (uenc(k, false), uenc(v, false))).collect();
        q.sort();
        let qs = q.iter().map(|(k, v)| format!("{k}={v}")).collect::<Vec<_>>().join("&");
        let path = if key.is_empty() { format!("/{bucket}") } else { format!("/{bucket}/{}", uenc(key, true)) };
        for att in 0..6 {
            let (date, ts) = amz_date(now());
            let ph = sha_hex(&body);
            let canon = format!("{method}\n{path}\n{qs}\nhost:{}\nx-amz-content-sha256:{ph}\nx-amz-date:{ts}\n\nhost;x-amz-content-sha256;x-amz-date\n{ph}", self.host);
            let scope = format!("{date}/auto/s3/aws4_request");
            let sts = format!("AWS4-HMAC-SHA256\n{ts}\n{scope}\n{}", sha_hex(canon.as_bytes()));
            let mut k = hmac(format!("AWS4{}", self.secret).as_bytes(), date.as_bytes());
            for p in ["auto", "s3", "aws4_request"] { k = hmac(&k, p.as_bytes()); }
            let sig = hexs(&hmac(&k, sts.as_bytes()));
            let auth = format!("AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={sig}", self.key);
            let url = if qs.is_empty() { format!("{}://{}{path}", self.scheme, self.host) } else { format!("{}://{}{path}?{qs}", self.scheme, self.host) };
            let mut rq = self.http.request(method.parse().unwrap(), url).header("x-amz-date", &ts).header("x-amz-content-sha256", &ph).header("authorization", auth);
            if method == "PUT" { rq = rq.header("content-type", ctype).header("cache-control", cache).body(body.clone()); }
            match rq.send() {
                Ok(r) if r.status().is_server_error() || r.status().as_u16() == 429 => err = format!("HTTP {}", r.status()),
                Ok(r) => {
                    let st = r.status().as_u16();
                    // a body cut short is an error to retry, not an empty object (a pushed batch would be judged bad and deleted)
                    match r.bytes() { Ok(b) => return Ok((st, b.to_vec())), Err(e) => err = format!("body: {e}") }
                }
                Err(e) => err = e.to_string(),
            }
            std::thread::sleep(Duration::from_secs(1 << att));
        }
        Err(format!("{method} {key}: {err}"))
    }
    pub(crate) fn put(&self, bucket: &str, key: &str, body: Vec<u8>, ctype: &str, cache: &str) -> Result<(), String> {
        match self.req("PUT", bucket, key, &[], body, ctype, cache)? {
            (s, _) if (200..300).contains(&s) => Ok(()),
            (s, b) => Err(format!("put {key}: HTTP {s}: {}", String::from_utf8_lossy(&b).chars().take(200).collect::<String>())),
        }
    }
    pub(crate) fn get(&self, bucket: &str, key: &str) -> Result<(u16, Vec<u8>), String> { self.req("GET", bucket, key, &[], vec![], "", "") }
    pub(crate) fn delete(&self, bucket: &str, key: &str) -> Result<u16, String> { Ok(self.req("DELETE", bucket, key, &[], vec![], "", "")?.0) }
    /// Every (key, size) under prefix.
    pub(crate) fn list(&self, bucket: &str, prefix: &str) -> Result<Vec<(String, u64)>, String> {
        let mut out = vec![];
        let mut tok: Option<String> = None;
        loop {
            let mut q = vec![("list-type", "2".to_string()), ("prefix", prefix.to_string())];
            if let Some(t) = &tok { q.push(("continuation-token", t.clone())); }
            let (st, b) = self.req("GET", bucket, "", &q, vec![], "", "")?;
            if st != 200 { return Err(format!("list {prefix}: HTTP {st}")); }
            let x = String::from_utf8_lossy(&b).into_owned();
            let tag = |s: &str, t: &str| -> Option<String> { let a = s.find(&format!("<{t}>"))? + t.len() + 2; let e = s[a..].find(&format!("</{t}>"))? + a; Some(s[a..e].to_string()) };
            for c in x.split("<Contents>").skip(1) {
                if let Some(k) = tag(c, "Key") { out.push((xml_unescape(&k), tag(c, "Size").and_then(|s| s.parse().ok()).unwrap_or(0))); }
            }
            if tag(&x, "IsTruncated").as_deref() == Some("true") { tok = tag(&x, "NextContinuationToken").map(|t| xml_unescape(&t)); if tok.is_none() { break; } } else { break; }
        }
        Ok(out)
    }
}

fn xml_unescape(s: &str) -> String { s.replace("&lt;", "<").replace("&gt;", ">").replace("&quot;", "\"").replace("&apos;", "'").replace("&amp;", "&") }

pub(crate) fn sha256_hex(b: &[u8]) -> String { sha_hex(b) }

const IMMUTABLE: &str = "public, max-age=31536000, immutable";

fn log(m: &str) { eprintln!("[pub {}] {m}", now()); }

fn load_state(c: &Cfg) -> Value {
    if let Ok(s) = std::fs::read_to_string(format!("{}/state.json", c.dir)) { if let Ok(v) = serde_json::from_str(&s) { return v; } }
    // first start: segments published before streaming (legacy manifest) stay as they are
    let legacy: Vec<Value> = std::fs::read_to_string(&c.legacy).ok().and_then(|s| serde_json::from_str::<Value>(&s).ok())
        .and_then(|m| m["segments"].as_array().cloned()).unwrap_or_default()
        .into_iter().map(|mut s| { s["level"] = json!(99); s }).collect();
    json!({"offset": 0, "segments": legacy, "seq": 0})
}

fn save_state(c: &Cfg, st: &Value) {
    let p = format!("{}/state.json", c.dir);
    std::fs::write(format!("{p}.tmp"), serde_json::to_vec_pretty(st).unwrap()).unwrap();
    std::fs::rename(format!("{p}.tmp"), p).unwrap();
}

fn manifest(c: &Cfg, st: &Value, dicts: &Value) -> Vec<u8> {
    let segs: Vec<Value> = st["segments"].as_array().unwrap().iter().map(|s| {
        let mut e = json!({"id": s["id"], "t0": s["t0"], "t1": s["t1"], "ndocs": s["ndocs"], "ntorrents": s["ntorrents"], "bytes": s["bytes"], "level": s["level"]});
        if s["btih"].is_string() { e["btih"] = s["btih"].clone(); }
        e
    }).collect();
    let sum = |k: &str| segs.iter().map(|s| s[k].as_u64().unwrap_or(0)).sum::<u64>();
    let mut m = json!({"segments": segs, "updated": now(), "ntorrents": sum("ntorrents"), "ndocs": sum("ndocs")});
    // files that clients keep whole; titles.json is put into the publisher's directory by hand
    let titles = std::fs::read(format!("{}/titles.json", c.dir)).ok().and_then(|b| serde_json::from_slice::<Value>(&b).ok()).unwrap_or(Value::Null);
    for (k, v) in [("words", &st["words"]), ("titles", &titles)] {
        if v["file"].is_string() { m[k] = json!({"file": v["file"], "sha256": v["sha256"], "bytes": v["bytes"], "n": v["n"]}); }
    }
    if !c.dist.on() { return serde_json::to_vec(&m).unwrap(); }
    // the prefix path lets a mirror map absolute names (shared dictionaries) to its own root
    m["path"] = json!(format!("/{}", c.prefix));
    m["mirrors"] = json!(c.dist.mirrors);
    m["dicts"] = dicts["list"].clone();
    if dicts["btih"].is_string() { m["dicts_btih"] = dicts["btih"].clone(); }
    m["seq"] = json!(now());
    if let Some(seed) = &c.dist.sign {
        use ed25519_dalek::Signer;
        let sk = ed25519_dalek::SigningKey::from_bytes(seed);
        m["pubkey"] = json!(hexs(&sk.verifying_key().to_bytes()));
        // signed: the exact bytes the signature covers; the same fields stay at the top for older clients
        let signed = serde_json::to_string(&m).unwrap();
        m["sig"] = json!(hexs(&sk.sign(signed.as_bytes()).to_bytes()));
        m["signed"] = json!(signed);
    }
    serde_json::to_vec(&m).unwrap()
}

/// Complete lines of the log in [a, b) copied to out (streamed: ranges can be hundreds of MB);
/// returns the end of the last complete line and the number of lines.
fn read_range(path: &str, a: u64, b: Option<u64>, out: &str) -> std::io::Result<(u64, usize)> {
    use std::io::Write;
    let mut f = std::fs::File::open(path)?;
    let len = f.metadata()?.len();
    let b = b.unwrap_or(len).min(len);
    if b <= a { return Ok((a, 0)); }
    f.seek(SeekFrom::Start(a))?;
    let mut w = std::io::BufWriter::new(std::fs::File::create(out)?);
    let (mut pos, mut end, mut n) = (a, a, 0usize);
    let mut buf = vec![0u8; 1 << 20];
    let mut pending: Vec<u8> = vec![];
    while pos < b {
        let k = f.read(&mut buf[..((b - pos) as usize).min(1 << 20)])?;
        if k == 0 { break; }
        let chunk = &buf[..k];
        if let Some(i) = chunk.iter().rposition(|&x| x == b'\n') {
            w.write_all(&pending)?; pending.clear();
            w.write_all(&chunk[..=i])?;
            n += chunk[..=i].iter().filter(|&&x| x == b'\n').count();
            end = pos + i as u64 + 1;
            pending.extend_from_slice(&chunk[i + 1..]);
        } else {
            pending.extend_from_slice(chunk);
        }
        pos += k as u64;
    }
    w.flush()?;
    Ok((end, n))
}

/// Builds the segment of log bytes [a, b) and uploads it; returns its manifest entry.
/// What to merge next, from (level, torrents) of every segment, oldest first; level 99: never merged again.
/// The oldest run of fanout adjacent segments (their log ranges join) of level l or lower, for the lowest l that has one;
/// of it, as many as fit under max. Returns (first, l, how many). Lower levels count too: at a high crawl rate sizes
/// alternate around a level's border, and four equal ones in a row never came (2026-12-24: 75 -> 148 segments).
fn pick_merge(s: &[(u64, u64)], fanout: usize, max: u64) -> Option<(usize, u64, usize)> {
    let top = s.iter().map(|x| x.0).filter(|l| *l != 99).max()?;
    for l in 0..=top {
        for i in 0..s.len() {
            let run = s[i..].iter().take(fanout).take_while(|x| x.0 <= l).count();
            if run < fanout { continue; }
            let (mut k, mut n) = (0, 0);
            while k < fanout && n + s[i + k].1 <= max { n += s[i + k].1; k += 1; }
            if k >= 2 { return Some((i, l, k)); }
        }
    }
    None
}

fn publish_range(c: &Cfg, r2: &R2, id: &str, level: u64, a: u64, b: u64, t0: u64, t1: u64) -> Result<Value, String> {
    let dump = format!("{}/work/{id}.jsonl", c.dir);
    read_range(&c.log, a, Some(b), &dump).map_err(|e| e.to_string())?;
    let r = publish_dump(c, r2, id, level, &dump, c.build_nice, 6);
    let _ = std::fs::remove_file(&dump);
    let mut seg = r?;
    for (k, v) in [("a", a), ("b", b), ("t0", t0), ("t1", t1)] { seg[k] = json!(v); }
    Ok(seg)
}

/// What to fold: (first, how many) of the oldest run of archived segments whose log ranges join and that fill a segment
/// of max torrents. The server's own merges stop at --seg-max, and every search reads every segment.
fn pick_fold(segs: &[Value], max: u64) -> Option<(usize, usize)> {
    let n = |s: &Value| s["ntorrents"].as_u64().unwrap_or(0);
    let small = |s: &Value| s["raw"].as_bool() == Some(true) && s["a"].is_u64() && s["b"].is_u64() && n(s) * 2 < max;
    let mut i = 0;
    while i < segs.len() {
        if !small(&segs[i]) { i += 1; continue; }
        let (mut k, mut sum) = (1, n(&segs[i]));
        while i + k < segs.len() && small(&segs[i + k]) && segs[i + k]["a"] == segs[i + k - 1]["b"] {
            if sum + n(&segs[i + k]) > max { return Some((i, k)); }
            sum += n(&segs[i + k]);
            k += 1;
        }
        i += k;
    }
    None
}

/// Is the build of this directory running? It may have been started by the crawler before the last restart.
fn build_runs(dir: &str) -> bool {
    let Some(pid) = std::fs::read_to_string(format!("{dir}/pid")).ok().and_then(|p| p.trim().parse::<u32>().ok()) else { return false };
    // a dead child not waited for has an empty command line; a number used again has another one
    std::fs::read(format!("/proc/{pid}/cmdline")).is_ok_and(|c| String::from_utf8_lossy(&c).contains(dir))
}

fn built(dir: &str) -> bool { std::fs::read(format!("{dir}/out/root.json")).is_ok_and(|b| serde_json::from_slice::<Value>(&b).is_ok()) }

/// Builds one segment from the archives of several (raw/<id>.jsonl.gz) and uploads it. Half an hour of work on the server,
/// so it outlives a restart: the build runs outside of the crawler's service, in a directory named after its inputs, and
/// the next crawler, which picks the same inputs, waits for it or takes what is ready.
fn fold(c: &Cfg, r2: &R2, segs: &[Value]) -> Result<Value, String> {
    let ids: Vec<&str> = segs.iter().map(|s| s["id"].as_str().unwrap_or("")).collect();
    let name = format!("fold{}", &sha_hex(ids.join(",").as_bytes())[..16]);
    let all = format!("{}/fold", c.dir);
    let dir = format!("{all}/{name}");
    for d in std::fs::read_dir(&all).into_iter().flatten().flatten().filter(|d| d.file_name().to_string_lossy() != name) {
        let d = d.path().to_string_lossy().into_owned();
        if build_runs(&d) { if let Some(p) = std::fs::read_to_string(format!("{d}/pid")).ok().and_then(|p| p.trim().parse::<i32>().ok()) { unsafe { libc::kill(p, libc::SIGTERM); } } }
        let _ = std::fs::remove_dir_all(&d);
    }
    // uploaded, but the crawler stopped before it was in the list
    let kept = format!("{dir}/seg.json");
    if let Some(seg) = std::fs::read(&kept).ok().and_then(|b| serde_json::from_slice(&b).ok()) { log(&format!("{name}: uploaded before the restart")); return Ok(seg); }
    if build_runs(&dir) { log(&format!("{name}: its build outlived the restart")); }
    while build_runs(&dir) { std::thread::sleep(Duration::from_secs(2)); }
    if !built(&dir) {
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(format!("{dir}/raw")).map_err(|e| e.to_string())?;
        let mut dumps = vec![];
        for id in &ids {
            let b = match r2.get(&c.bucket, &format!("raw/{id}.jsonl.gz"))? { (200, b) => b, (st, _) => return Err(format!("raw/{id}: HTTP {st}")) };
            let p = format!("{dir}/raw/{id}.jsonl.gz");
            std::fs::write(&p, b).map_err(|e| e.to_string())?;
            dumps.push(p);
        }
        // in the background: the new segments of the crawler go first
        let mut ch = build_cmd(c, &format!("{dir}/out"), 9, &dumps.join(","), 10, true)?.spawn().map_err(|e| e.to_string())?;
        std::fs::write(format!("{dir}/pid"), ch.id().to_string()).map_err(|e| e.to_string())?;
        let st = ch.wait().map_err(|e| e.to_string())?;
        if !st.success() { let _ = std::fs::remove_dir_all(&dir); return Err(format!("build-seg {name}: {st}")); }
    }
    // a failed upload is tried again from here
    let r = upload_seg(c, r2, &name, 9, &format!("{dir}/out"), 2, Instant::now());
    let mut seg = r?;
    let (got, want) = (seg["ntorrents"].as_u64().unwrap_or(0), segs.iter().map(|s| s["ntorrents"].as_u64().unwrap_or(0)).sum::<u64>());
    if got * 100 < want * 98 { let _ = std::fs::remove_dir_all(&dir); return Err(format!("{got} torrents from {want}")); }
    let (f, l) = (&segs[0], &segs[segs.len() - 1]);
    for (k, v) in [("a", &f["a"]), ("b", &l["b"]), ("t0", &f["t0"]), ("t1", &l["t1"])] { seg[k] = v.clone(); }
    seg["raw"] = json!(true);
    // its torrents are in these archives
    seg["raws"] = json!(segs.iter().map(|s| s["id"].clone()).collect::<Vec<_>>());
    // run() may take minutes to come for it; the directory goes when it's in the saved list
    let tmp = format!("{kept}.new");
    std::fs::write(&tmp, seg.to_string()).and_then(|_| std::fs::rename(&tmp, &kept)).map_err(|e| e.to_string())?;
    let _ = std::fs::remove_dir_all(format!("{dir}/raw"));
    Ok(seg)
}

/// Puts the folded segment in the place of its inputs and returns them; None if they are not there as they were.
fn put_fold(segs: &mut Vec<Value>, seg: Value) -> Option<Vec<Value>> {
    let ids = seg["raws"].as_array().cloned().unwrap_or_default();
    let Some(i) = segs.iter().position(|s| Some(&s["id"]) == ids.first()) else { return None };
    if i + ids.len() > segs.len() || segs[i..i + ids.len()].iter().zip(&ids).any(|(s, id)| s["id"] != *id) { return None; }
    Some(segs.splice(i..i + ids.len(), [seg]).collect())
}

/// build-seg of the dump files (joined by commas) into out. apart: in a scope of its own, so that stopping the crawler's
/// service leaves it alone (only root may make one). There nice counts for nothing against the crawler, the weight does:
/// 20 against 100 is a sixth of a busy core.
fn build_cmd(c: &Cfg, out: &str, level: u64, dump: &str, nice: i32, apart: bool) -> Result<std::process::Command, String> {
    std::fs::create_dir_all(out).map_err(|e| e.to_string())?;
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    let nice = nice.to_string();
    // nice 19 starves the build next to a busy crawler (CFS weight 15 vs 1024: ~1.5% of the core);
    // nice 5 (weight 335) gives it ~25% when both want the CPU
    let mut cmd = if apart && unsafe { libc::geteuid() } == 0 && std::path::Path::new("/run/systemd/system").exists() {
        let mut x = std::process::Command::new("systemd-run");
        x.args(["--scope", "--quiet", "--collect", "-p", "MemoryMax=600M", "-p", "CPUWeight=20", "nice"]);
        x
    } else { std::process::Command::new("nice") };
    cmd.args(["-n", &nice]).arg(exe)
        .args(["build-seg", "--dump", dump, "--out", out, "--dicts", &c.dicts, "--dict-ref", &c.dict_key, "--ext", "32", "--shard-mb", "32",
            // a small segment lives until the fold that takes it in: -40% CPU for +5% size; without folds it stays, so it's packed well
            "--zlevel", if c.fold_max > 0 && level < 9 { "3" } else { "6" }, "--no-del", if c.no_del { "1" } else { "0" }]);
    Ok(cmd)
}

/// Builds the segment of the dump files (joined by commas) and uploads it; returns its manifest entry without the log range.
fn publish_dump(c: &Cfg, r2: &R2, id: &str, level: u64, dump: &str, nice: i32, par: usize) -> Result<Value, String> {
    let t = Instant::now();
    let work = format!("{}/work/{id}", c.dir);
    let _ = std::fs::remove_dir_all(&work);
    let st = build_cmd(c, &work, level, dump, nice, false)?.status().map_err(|e| e.to_string())?;
    if !st.success() { return Err(format!("build-seg {id}: {st}")); }
    upload_seg(c, r2, id, level, &work, par, t)
}

/// Uploads the segment built in work and removes it there; t: when its build began.
fn upload_seg(c: &Cfg, r2: &R2, id: &str, level: u64, work: &str, par: usize, t: Instant) -> Result<Value, String> {
    let built = t.elapsed().as_secs_f64();
    let root: Value = serde_json::from_slice(&std::fs::read(format!("{work}/root.json")).map_err(|e| e.to_string())?).map_err(|e| e.to_string())?;
    // data files first (in parallel), root.json last: a segment is visible only once complete
    let mut names: Vec<String> = std::fs::read_dir(work).map_err(|e| e.to_string())?.filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().into_owned()).filter(|n| n != "root.json" && n != "files.json").collect(); // files.json: from an upload that failed
    names.sort();
    let mut id = id.to_string();
    let mut btih = Value::Null;
    if c.dist.content_ids || c.dist.torrents {
        // files.json: every file of the segment with its size and sha256 (a mirror copies and checks by it)
        let mut all = names.clone();
        all.push("root.json".into());
        all.sort();
        let list: Vec<Value> = all.iter().map(|n| { let b = std::fs::read(format!("{work}/{n}")).unwrap_or_default(); json!([n, b.len(), sha_hex(&b)]) }).collect();
        let fj = serde_json::to_vec(&list).unwrap();
        if c.dist.content_ids { id = format!("c{}", &sha_hex(&fj)[..24]); }
        std::fs::write(format!("{work}/files.json"), &fj).map_err(|e| e.to_string())?;
        names.push("files.json".into());
        names.sort();
        if c.dist.torrents {
            let mut tn = all.clone();
            tn.push("files.json".into());
            tn.sort();
            let (t, ih) = crate::torrent::make(work, &id, &tn, 1 << 18, &c.dist.webseeds(""), false).map_err(|e| e.to_string())?;
            r2.put(&c.bucket, &format!("{}/t/{}.torrent", c.prefix, hexs(&ih)), t, "application/x-bittorrent", IMMUTABLE)?;
            btih = json!(hexs(&ih));
        }
    }
    let id = id.as_str();
    let mut bytes = 0u64;
    let errs: Vec<String> = std::thread::scope(|s| {
        let chunks: Vec<Vec<String>> = (0..par).map(|i| names.iter().skip(i).step_by(par).cloned().collect()).collect();
        let hs: Vec<_> = chunks.into_iter().map(|ch| { s.spawn(move || {
            let mut e = vec![];
            for n in ch {
                let body = std::fs::read(format!("{work}/{n}")).unwrap_or_default();
                if let Err(x) = r2.put(&c.bucket, &format!("{}/{id}/{n}", c.prefix), body, "application/octet-stream", IMMUTABLE) { e.push(x); }
            }
            e
        }) }).collect();
        hs.into_iter().flat_map(|h| h.join().unwrap_or_else(|_| vec!["upload thread panicked".into()])).collect()
    });
    if !errs.is_empty() { return Err(errs.join("; ")); }
    for n in names.iter().chain(std::iter::once(&"root.json".to_string())) { bytes += std::fs::metadata(format!("{work}/{n}")).map(|m| m.len()).unwrap_or(0); }
    r2.put(&c.bucket, &format!("{}/{id}/root.json", c.prefix), std::fs::read(format!("{work}/root.json")).unwrap(), "application/json", IMMUTABLE)?;
    // its word list is wanted for the dictionary
    let _ = std::fs::create_dir_all(format!("{}/words", c.dir)).and_then(|_| std::fs::copy(format!("{work}/terms.bin"), format!("{}/words/{id}.terms", c.dir)));
    let _ = std::fs::remove_dir_all(work);
    log(&format!("{id} L{level}: {} torrents, {} docs, {:.1} MB, build {built:.1}s, total {:.1}s",
        root["ntorrents"], root["ndocs"], bytes as f64 / 1e6, t.elapsed().as_secs_f64()));
    let mut seg = json!({"id": id, "level": level, "ndocs": root["ndocs"], "ntorrents": root["ntorrents"], "bytes": bytes});
    if !btih.is_null() { seg["btih"] = btih; }
    Ok(seg)
}

/// Joins the word lists of the segments and uploads the dictionary; returns its manifest entry. base.terms has the
/// words of the segments built before they had lists.
fn make_words(c: &Cfg, r2: &R2, ids: &[String]) -> Result<Value, String> {
    let dir = format!("{}/words", c.dir);
    let mut files = vec![];
    for e in std::fs::read_dir(&dir).map_err(|e| format!("{dir}: {e}"))?.flatten() {
        let (p, n) = (e.path().to_string_lossy().into_owned(), e.file_name().to_string_lossy().into_owned());
        let Some(id) = n.strip_suffix(".terms") else { continue };
        if id == "base" || ids.iter().any(|x| x == id) { files.push(p); continue; }
        // a segment merged away; a new one may not be in the list yet
        if e.metadata().and_then(|m| m.modified()).is_ok_and(|t| t.elapsed().is_ok_and(|a| a.as_secs() > 86400)) { let _ = std::fs::remove_file(&p); }
    }
    if files.is_empty() { return Err("no word lists".into()); }
    files.sort();
    let t = Instant::now();
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    let (out, zst) = (format!("{dir}/words.bin"), format!("{dir}/words.zst"));
    let st = std::process::Command::new("nice").args(["-n", "19"]).arg(exe)
        .args(["build-words", "--in", &files.join(","), "--list", &format!("{dir}/all.list"), "--out", &out, "--zst", &zst]).stdout(std::process::Stdio::null()).status().map_err(|e| e.to_string())?;
    if !st.success() { return Err(format!("build-words: {st}")); }
    let b = std::fs::read(&zst).map_err(|e| e.to_string())?;
    for f in [&out, &zst, &format!("{dir}/all.list")] { let _ = std::fs::remove_file(f); }
    let sha = sha_hex(&b);
    let (file, n) = (format!("words/{}.zst", &sha[..24]), b.len());
    r2.put(&c.bucket, &format!("{}/{file}", c.prefix), b, "application/octet-stream", IMMUTABLE)?;
    log(&format!("dictionary {file}: {} lists, {:.1} MB, {:.0}s", files.len(), n as f64 / 1e6, t.elapsed().as_secs_f64()));
    Ok(json!({"file": file, "sha256": sha, "bytes": n, "at": now()}))
}

fn put_manifest(c: &Cfg, r2: &R2, st: &Value, dicts: &Value) -> Result<Vec<u8>, String> {
    let b = manifest(c, st, dicts);
    r2.put(&c.bucket, &format!("{}/manifest.json", c.prefix), b.clone(), "application/json", "public, max-age=15")?;
    PUBLISHED.store(now(), Relaxed);
    Ok(b)
}

/// when the manifest was last written by this process
static PUBLISHED: AtomicU64 = AtomicU64::new(0);
/// what an interrupted upload left is deleted a day after it was found: another machine may be uploading a segment
/// (a rebuild) that gets into the manifest only when it's whole
const ORPHAN_SECS: u64 = 86400;
/// segments deleted in one round, so that new ones don't wait long
const DROP_MAX: usize = 10;

/// Puts segments that were just taken out of the list among those to delete; saved with the list itself.
fn retire(st: &mut Value, gone: &[Value], at: u64) {
    if !st["trash"].is_array() { st["trash"] = json!([]); }
    let t = st["trash"].as_array_mut().unwrap();
    for s in gone { t.push(json!({"id": s["id"], "btih": s["btih"], "at": at})); }
}

/// Is it a name this publisher gives to segments? Nothing else under the prefix is ever deleted.
fn is_seg_id(id: &str) -> bool {
    let hex = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    let num = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    id.len() == 25 && id.starts_with('c') && hex(&id[1..]) || id.strip_prefix('g').and_then(|x| x.split_once('-')).is_some_and(|(a, b)| num(a) && num(b))
}

/// Takes out of the trash what may be deleted now: old enough, and a manifest without it was written since. What is in
/// use again (ids come from the content) just leaves the trash.
fn pick_drop(st: &mut Value, age: u64, published: u64, now: u64) -> Vec<Value> {
    let used: std::collections::HashSet<String> = st["segments"].as_array().unwrap().iter().filter_map(|s| s["id"].as_str().map(String::from)).collect();
    let Some(t) = st["trash"].as_array_mut() else { return vec![] };
    t.retain(|x| x["id"].as_str().is_some_and(|i| is_seg_id(i) && !used.contains(i)));
    let mut out = vec![];
    t.retain(|x| { let at = x["at"].as_u64().unwrap_or(now); let due = out.len() < DROP_MAX && now >= at + age && published > at; if due { out.push(x.clone()); } !due });
    out
}

fn drop_old(c: &Cfg, r2: &R2, st: &mut Value) {
    if c.drop_old == 0 { return; }
    let due = pick_drop(st, c.drop_old, PUBLISHED.load(Relaxed), now());
    if due.is_empty() { return; }
    let used: Vec<Value> = st["segments"].as_array().unwrap().iter().map(|s| s["btih"].clone()).collect();
    let (mut n, mut bytes, mut again) = (0, 0, vec![]);
    for x in due {
        let id = x["id"].as_str().unwrap();
        let r = (|| -> Result<(), String> {
            let del = |k: &str| match r2.delete(&c.bucket, k)? { 200..=299 | 404 => Ok(()), s => Err(format!("delete {k}: HTTP {s}")) };
            for (k, sz) in r2.list(&c.bucket, &format!("{}/{id}/", c.prefix))? { del(&k)?; bytes += sz; }
            match x["btih"].as_str() { Some(b) if !used.contains(&x["btih"]) => del(&format!("{}/t/{b}.torrent", c.prefix)), _ => Ok(()) }
        })();
        match r { Ok(()) => n += 1, Err(e) => { log(&format!("old segment {id}: {e}")); again.push(x); } }
    }
    st["trash"].as_array_mut().unwrap().extend(again);
    save_state(c, st);
    log(&format!("deleted {n} old segments, {} MB, {} wait", bytes >> 20, st["trash"].as_array().unwrap().len()));
}

/// Segments under the prefix that neither the list nor the trash knows: uploads cut short by a restart.
fn find_orphans(c: &Cfg, r2: &R2, st: &mut Value) {
    let keys = match r2.list(&c.bucket, &format!("{}/", c.prefix)) { Ok(k) => k, Err(e) => { log(&format!("orphans: {e}")); return } };
    let mut known: std::collections::HashSet<String> = st["segments"].as_array().unwrap().iter().chain(st["trash"].as_array().into_iter().flatten()).filter_map(|s| s["id"].as_str().map(String::from)).collect();
    let mut found = vec![];
    for (k, _) in keys {
        let Some(id) = k.strip_prefix(&format!("{}/", c.prefix)).and_then(|k| k.split_once('/')).map(|x| x.0) else { continue };
        if is_seg_id(id) && known.insert(id.to_string()) { found.push(json!({"id": id})); }
    }
    if found.is_empty() { return; }
    log(&format!("{} segments are in nobody's list: deleted in a day", found.len()));
    retire(st, &found, now() + ORPHAN_SECS);
    save_state(c, st);
}

/// A snapshot of the manifest (immutable, <prefix>/snap/<seq>.json) as a torrent, and a BEP 46 pointer to it:
/// the DHT item of the signing key holds {"ih": <snapshot infohash>}. Needs --sign-key.
fn snapshot(c: &Cfg, r2: &R2, mf: &[u8]) -> Result<(), String> {
    let Some(seed) = c.dist.sign else { return Ok(()) };
    let seq = now();
    let name = format!("{seq}.json");
    let dir = format!("{}/work/snap", c.dir);
    std::fs::create_dir_all(&dir).map_err(|e| e.to_string())?;
    std::fs::write(format!("{dir}/{name}"), mf).map_err(|e| e.to_string())?;
    let (t, ih) = crate::torrent::make(&dir, &name, &[name.clone()], 1 << 18, &c.dist.webseeds("snap/"), true).map_err(|e| e.to_string())?;
    let _ = std::fs::remove_file(format!("{dir}/{name}"));
    r2.put(&c.bucket, &format!("{}/snap/{name}", c.prefix), mf.to_vec(), "application/json", IMMUTABLE)?;
    r2.put(&c.bucket, &format!("{}/snap/{}.torrent", c.prefix, hexs(&ih)), t, "application/x-bittorrent", IMMUTABLE)?;
    let mut v = b"d2:ih20:".to_vec();
    v.extend_from_slice(&ih);
    v.push(b'e');
    let ihs = hexs(&ih);
    std::thread::spawn(move || for try_n in 0..5 { match crate::dhtkv::put(&seed, b"", seq as i64, &v, 20) {
        // nobody stored it (the network is down or the DHT slow): again in a minute
        Ok((_, 0)) if try_n < 4 => std::thread::sleep(std::time::Duration::from_secs(60)),
        Ok((s, acks)) => { log(&format!("dht: pointer seq {s} -> snapshot {ihs}, {acks} nodes stored it")); break; }
        Err(e) => { log(&format!("dht: put failed: {e}")); break; }
    } });
    Ok(())
}

/// The word list of an archive: in how many files (one name and size count once) each word is.
pub fn terms_of(lines: impl Iterator<Item = String>, sc: &crate::segidx::Cfg, out: &str) -> std::io::Result<u64> {
    use std::hash::{Hash, Hasher};
    use std::io::Write;
    let mut seen = std::collections::HashSet::new();
    let mut n: std::collections::BTreeMap<String, u64> = Default::default();
    for t in lines.filter_map(|l| crate::segidx::parse_tor(&l, sc)) {
        let tname = crate::segidx::clean(&t.name);
        for (_, path, size) in &t.files {
            let f = crate::segidx::clean(path.rsplit('/').next().unwrap_or(path));
            let mut h = std::collections::hash_map::DefaultHasher::new();
            (f.to_lowercase(), size).hash(&mut h);
            if !seen.insert(h.finish()) { continue; }
            for (w, _) in crate::segidx::rec_terms(&f, &tname) { if crate::words::dict_word(&w) { *n.entry(w).or_default() += 1; } }
        }
    }
    let tmp = format!("{out}.tmp");
    let mut p = crate::words::Packer::new(std::io::BufWriter::new(std::fs::File::create(&tmp)?))?;
    for (w, k) in &n { p.push(w.as_bytes(), *k)?; }
    let k = p.n;
    p.finish()?.flush()?;
    std::fs::rename(&tmp, out)?;
    Ok(k)
}

/// This binary at the lowest priority, so that its memory goes back when it is done.
fn child(args: &[&str]) -> Result<(), String> {
    let exe = std::env::current_exe().map_err(|e| e.to_string())?;
    let st = std::process::Command::new("nice").args(["-n", "19"]).arg(exe).args(args).stdout(std::process::Stdio::null()).status().map_err(|e| e.to_string())?;
    if st.success() { Ok(()) } else { Err(format!("{}: {st}", args[0])) }
}

/// The dictionary from all word lists, put beside the index (<prefix>/words/) and named in <prefix>/assets.json.
/// The lists are joined into base.terms first, so there are never many.
fn renew_words(c: &Cfg, r2: &R2, st: &mut Value) -> Result<(), String> {
    let t = Instant::now();
    let dir = format!("{}/words", c.dir);
    let files: Vec<String> = std::fs::read_dir(&dir).map_err(|e| format!("{dir}: {e}"))?.flatten().map(|e| e.path().to_string_lossy().into_owned()).filter(|p| p.ends_with(".terms")).collect();
    // nothing new, or nothing at all yet
    if files.iter().all(|f| f.ends_with("/base.terms")) { return Ok(()); }
    let e = |x: std::io::Error| x.to_string();
    let (all, out, zst) = (format!("{dir}/all.list"), format!("{dir}/words.bin"), format!("{dir}/words.zst"));
    child(&["build-words", "--in", &files.join(","), "--list", &all, "--out", &out, "--zst", &zst])?;
    let b = std::fs::read(&zst).map_err(e)?;
    for f in [&out, &zst] { let _ = std::fs::remove_file(f); }
    // a list counted twice after a crash here does no harm: counts are only compared
    std::fs::rename(&all, format!("{dir}/base.terms")).map_err(e)?;
    for f in files.iter().filter(|f| !f.ends_with("/base.terms")) { let _ = std::fs::remove_file(f); }
    let (sha, n) = (sha_hex(&b), b.len());
    let file = format!("words/{}.zst", &sha[..24]);
    r2.put(&c.bucket, &format!("{}/{file}", c.prefix), b, "application/octet-stream", IMMUTABLE)?;
    let key = format!("{}/assets.json", c.prefix);
    let mut a = match r2.get(&c.bucket, &key)? {
        (200, b) => serde_json::from_slice::<Value>(&b).map_err(|e| format!("{key}: {e}"))?,
        (404, _) => json!({}),
        (s, _) => return Err(format!("{key}: HTTP {s}")),
    };
    let old = a["words"].take();
    a["words"] = json!({"file": file, "sha256": sha, "bytes": n});
    r2.put(&c.bucket, &key, serde_json::to_vec(&a).unwrap(), "application/json", "public, max-age=60")?;
    // readers of the last list may still want the one before; the one before that goes
    let older = st["words_old"].take();
    if let Some(f) = older["file"].as_str().filter(|f| *f != file && a["words"]["file"] != **f && old["file"] != **f) { if let Err(e) = r2.delete(&c.bucket, &format!("{}/{f}", c.prefix)) { log(&e); } }
    st["words_old"] = old;
    st["words"] = json!({"file": file, "at": now()});
    log(&format!("dictionary {file}: {} lists, {:.1} MB, {:.0}s", files.len(), n as f64 / 1e6, t.elapsed().as_secs_f64()));
    Ok(())
}

/// The publisher without segments (--pub-raw 1): every --seg-secs the new part of the log is archived and freed.
/// Archives are listed in the state ("raws"); a timer on the server makes layers of the index from them.
fn run_raw(c: &Cfg, r2: &R2) {
    let work = format!("{}/work", c.dir);
    let _ = std::fs::remove_dir_all(&work);
    std::fs::create_dir_all(&work).unwrap();
    std::fs::create_dir_all(format!("{}/words", c.dir)).unwrap();
    let mut st = load_state(c);
    if !st["raws"].is_array() {
        // the first start after segments: what they had not archived yet is still in the log
        let from = st["segments"].as_array().into_iter().flatten().filter(|s| s["raw"].as_bool() != Some(true)).filter_map(|s| s["a"].as_u64()).min();
        if let Some(a) = from.filter(|a| *a >= st["punched"].as_u64().unwrap_or(0)) { st["offset"] = json!(a); }
        st["raws"] = json!([]);
        save_state(c, &st);
    }
    log(&format!("archives only: offset {}, {} archives", st["offset"], st["raws"].as_array().unwrap().len()));
    let mut words_after = Instant::now();
    let mut behind = false;
    loop {
        if !behind { std::thread::sleep(Duration::from_secs(c.seg_secs)); }
        behind = false;
        if c.words_secs > 0 && Instant::now() >= words_after && now() >= st["words"]["at"].as_u64().unwrap_or(0) + c.words_secs {
            match renew_words(c, r2, &mut st) { Ok(()) => save_state(c, &st), Err(e) => { log(&format!("dictionary: {e}")); words_after = Instant::now() + Duration::from_secs(3600); } }
        }
        let a = st["offset"].as_u64().unwrap_or(0);
        let path = format!("{work}/raw.jsonl");
        let (b, n) = match read_range(&c.log, a, Some(a + c.seg_bytes), &path) { Ok(x) => x, Err(e) => { log(&format!("read log: {e}")); continue } };
        if n == 0 { continue; }
        let seq = st["seq"].as_u64().unwrap_or(0) + 1;
        let id = format!("a{}-{seq}", now());
        let gz = || -> std::io::Result<Vec<u8>> {
            let mut e = flate2::write::GzEncoder::new(vec![], flate2::Compression::new(6));
            std::io::copy(&mut std::fs::File::open(&path)?, &mut e)?;
            e.finish()
        };
        if let Err(e) = gz().map_err(|e| e.to_string()).and_then(|z| r2.put(&c.bucket, &format!("raw/{id}.jsonl.gz"), z, "application/gzip", IMMUTABLE)) {
            log(&format!("archive failed (again next round): {e}"));
            continue;
        }
        if let Err(e) = child(&["raw-terms", "--dump", &path, "--out", &format!("{}/words/{id}.terms", c.dir)]) { log(&format!("word list of {id}: {e}")); }
        let _ = std::fs::remove_file(&path);
        st["seq"] = json!(seq);
        st["offset"] = json!(b);
        st["raws"].as_array_mut().unwrap().push(json!({"id": id, "a": a, "b": b, "n": n, "t": now()}));
        save_state(c, &st);
        log(&format!("archived {id}: {n} lines, {:.1} MB", (b - a) as f64 / 1e6));
        free_log(c, &mut st, b);
        behind = std::fs::metadata(&c.log).map(|m| m.len()).unwrap_or(0) > b + c.seg_bytes;
    }
}

pub fn run(c: Cfg) {
    let Some(r2) = R2::from_env() else { log("R2_ACCOUNT/R2_KEY/R2_SECRET not set: publisher off"); return };
    if c.raw { return run_raw(&c, &r2); }
    let (c, r2) = (Arc::new(c), Arc::new(r2));
    let mut folding: Option<std::thread::JoinHandle<Result<Value, String>>> = None;
    let mut fold_after = Instant::now();
    let mut wording: Option<std::thread::JoinHandle<Result<Value, String>>> = None;
    let mut words_after = Instant::now();
    // leftovers of builds cut short by a restart
    let _ = std::fs::remove_dir_all(format!("{}/work", c.dir));
    std::fs::create_dir_all(format!("{}/work", c.dir)).unwrap();
    // shared dictionaries (immutable, referenced by every root.json)
    let mut dicts = vec![];
    for n in ["zdict.bin", "del-dict.bin", "pre-dict.bin"] {
        let body = std::fs::read(format!("{}/{n}", c.dicts)).expect("read dict");
        dicts.push(json!([format!("{}/{n}", c.dict_key), sha_hex(&body)]));
        if let Err(e) = r2.put(&c.bucket, &format!("{}/{n}", c.dict_key.trim_start_matches('/')), body, "application/octet-stream", IMMUTABLE) { log(&e); }
    }
    let dicts = json!(dicts);
    // the dictionaries as a torrent too (<prefix>/dicts/<name>/...): a reader without any HTTP mirror needs them
    let mut dicts_btih = Value::Null;
    if let (true, Some(name)) = (c.dist.torrents, c.dict_key.strip_prefix(&format!("/{}/dicts/", c.prefix))) {
        let names: Vec<String> = ["del-dict.bin", "pre-dict.bin", "zdict.bin"].iter().map(|s| s.to_string()).collect();
        match crate::torrent::make(&c.dicts, name, &names, 1 << 18, &c.dist.webseeds("dicts/"), false) {
            Ok((t, ih)) => match r2.put(&c.bucket, &format!("{}/t/{}.torrent", c.prefix, hexs(&ih)), t, "application/x-bittorrent", IMMUTABLE) {
                Ok(()) => dicts_btih = json!(hexs(&ih)),
                Err(e) => log(&e),
            },
            Err(e) => log(&format!("dictionary torrent: {e}")),
        }
    }
    let dicts = json!({"list": dicts, "btih": dicts_btih});
    let mut last_snap: Option<Instant> = None;
    let mut st = load_state(&c);
    log(&format!("start: offset {}, {} segments", st["offset"], st["segments"].as_array().unwrap().len()));
    // the state may have been changed while stopped (exp/10-rebuild): readers get it now, not after the first new segment
    if !st["segments"].as_array().unwrap().is_empty() { if let Err(e) = put_manifest(&c, &r2, &st, &dicts) { log(&format!("manifest: {e}")); } }
    if c.drop_old > 0 { find_orphans(&c, &r2, &mut st); }
    let mut behind = false;
    loop {
        if !behind { std::thread::sleep(Duration::from_secs(c.seg_secs)); }
        behind = std::fs::metadata(&c.log).map(|m| m.len()).unwrap_or(0) > st["offset"].as_u64().unwrap_or(0) + 2 * c.seg_bytes; // a whole segment more is waiting; a small rest waits for its turn
        // folding runs beside the rest, for minutes
        if folding.as_ref().is_some_and(|h| h.is_finished()) {
            match folding.take().unwrap().join().unwrap_or_else(|_| Err("panicked".into())) {
                Ok(seg) => {
                    let (id, k) = (seg["id"].clone(), seg["raws"].as_array().map_or(0, |a| a.len()));
                    if let Some(old) = put_fold(st["segments"].as_array_mut().unwrap(), seg) {
                        if c.drop_old > 0 { retire(&mut st, &old, now()); }
                        save_state(&c, &st);
                        if let Err(e) = put_manifest(&c, &r2, &st, &dicts) { log(&format!("manifest: {e}")); }
                        log(&format!("folded {k} segments into {id}, {} now", st["segments"].as_array().unwrap().len()));
                    } else { log(&format!("fold {id}: its inputs changed meanwhile, left out")); }
                    let _ = std::fs::remove_dir_all(format!("{}/fold", c.dir));
                }
                Err(e) => { log(&format!("fold failed: {e}")); fold_after = Instant::now() + Duration::from_secs(900); }
            }
        }
        if c.fold_max > 0 && folding.is_none() && Instant::now() >= fold_after {
            let segs = st["segments"].as_array().unwrap();
            if let Some((i, k)) = pick_fold(segs, c.fold_max) {
                let (c, r2, segs) = (c.clone(), r2.clone(), segs[i..i + k].to_vec());
                folding = Some(std::thread::spawn(move || fold(&c, &r2, &segs)));
            }
        }
        // so does the dictionary
        if wording.as_ref().is_some_and(|h| h.is_finished()) {
            match wording.take().unwrap().join().unwrap_or_else(|_| Err("panicked".into())) {
                Ok(w) => {
                    // readers of the last manifest may still want the one before; the one before that goes
                    let (old, older) = (st["words"].take(), st["words_old"].take());
                    if let Some(f) = older["file"].as_str().filter(|f| *f != w["file"] && *f != old["file"]) { if let Err(e) = r2.delete(&c.bucket, &format!("{}/{f}", c.prefix)) { log(&e); } }
                    st["words_old"] = old; st["words"] = w;
                    save_state(&c, &st);
                    if let Err(e) = put_manifest(&c, &r2, &st, &dicts) { log(&format!("manifest: {e}")); }
                }
                Err(e) => { log(&format!("dictionary: {e}")); words_after = Instant::now() + Duration::from_secs(3600); }
            }
        }
        if c.words_secs > 0 && wording.is_none() && !st["segments"].as_array().unwrap().is_empty() && Instant::now() >= words_after && now() >= st["words"]["at"].as_u64().unwrap_or(0) + c.words_secs {
            let ids: Vec<String> = st["segments"].as_array().unwrap().iter().filter_map(|s| s["id"].as_str().map(String::from)).collect();
            let (c, r2) = (c.clone(), r2.clone());
            wording = Some(std::thread::spawn(move || make_words(&c, &r2, &ids)));
        }
        // level 0: new complete lines of the log
        let a = st["offset"].as_u64().unwrap();
        let probe = format!("{}/work/probe", c.dir);
        // at most --seg-bytes per level-0 segment: a backlog is published in bounded steps (build memory ~ size)
        let (b, n) = match read_range(&c.log, a, Some(a + c.seg_bytes), &probe) { Ok(x) => x, Err(e) => { log(&format!("read log: {e}")); continue } };
        let _ = std::fs::remove_file(&probe);
        if n == 0 { continue; }
        let seq = st["seq"].as_u64().unwrap_or(0) + 1;
        let id = format!("g{}-{seq}", now());
        match publish_range(&c, &r2, &id, 0, a, b, now(), now()) {
            Ok(seg) => {
                st["seq"] = json!(seq); st["offset"] = json!(b);
                st["segments"].as_array_mut().unwrap().push(seg);
            }
            Err(e) => { log(&format!("L0 failed (retry next round): {e}")); continue }
        }
        // compaction (size-tiered): a segment's level is its size class, 1000 * fanout^level torrents (see pick_merge)
        loop {
            let segs = st["segments"].as_array().unwrap().clone();
            // a segment whose log bytes are archived or already freed is never merged again: the merge reads the
            // log, and a freed range reads as zeros (that made empty segments replace full ones, 2026-12-23)
            let punched = st["punched"].as_u64().unwrap_or(0);
            let lvl = |s: &Value| -> u64 {
                if s["level"].as_u64() == Some(99) || s["raw"].as_bool() == Some(true) || s["a"].as_u64().map_or(true, |a| a < punched) { return 99; }
                let (mut n, mut l) = (s["ntorrents"].as_u64().unwrap_or(0) / 1000, 0);
                while n >= c.fanout as u64 { n /= c.fanout as u64; l += 1; }
                l
            };
            let sizes: Vec<(u64, u64)> = segs.iter().map(|s| (lvl(s), s["ntorrents"].as_u64().unwrap_or(0))).collect();
            let Some((i, l, k)) = pick_merge(&sizes, c.fanout, c.seg_max) else { break };
            let (first, last) = (&segs[i], &segs[i + k - 1]);
            let (a, b) = (first["a"].as_u64().unwrap(), last["b"].as_u64().unwrap());
            let seq = st["seq"].as_u64().unwrap_or(0) + 1;
            let id = format!("g{}-{seq}", now());
            match publish_range(&c, &r2, &id, l + 1, a, b, first["t0"].as_u64().unwrap_or(0), last["t1"].as_u64().unwrap_or(0)) {
                Ok(seg) if seg["ntorrents"].as_u64().unwrap_or(0) < segs[i..i + k].iter().map(|s| s["ntorrents"].as_u64().unwrap_or(0)).sum::<u64>() * 9 / 10 => {
                    log(&format!("merge {id}: {} torrents from inputs of {} — keeping the inputs", seg["ntorrents"], segs[i..i + k].iter().map(|s| s["ntorrents"].as_u64().unwrap_or(0)).sum::<u64>()));
                    break;
                }
                Ok(seg) => {
                    let mut ns: Vec<Value> = segs[..i].to_vec();
                    ns.push(seg);
                    ns.extend_from_slice(&segs[i + k..]);
                    st["seq"] = json!(seq); st["segments"] = json!(ns);
                    if c.drop_old > 0 { retire(&mut st, &segs[i..i + k], now()); }
                    save_state(&c, &st);
                    if let Err(e) = put_manifest(&c, &r2, &st, &dicts) { log(&format!("manifest: {e}")); }
                }
                Err(e) => { log(&format!("merge failed: {e}")); break }
            }
        }
        save_state(&c, &st);
        match put_manifest(&c, &r2, &st, &dicts) {
            Err(e) => log(&format!("manifest: {e}")),
            Ok(mf) if c.dist.snap_secs > 0 && last_snap.map_or(true, |t| t.elapsed().as_secs() >= c.dist.snap_secs) => {
                if let Err(e) = snapshot(&c, &r2, &mf) { log(&format!("snapshot: {e}")); } else { last_snap = Some(Instant::now()); }
            }
            Ok(_) => {}
        }
        trim_log(&c, &r2, &mut st);
        drop_old(&c, &r2, &mut st);
    }
}

fn save_done(log_path: &str, a: u64, b: u64) -> std::io::Result<()> {
    use std::io::{BufRead, Write};
    let mut f = std::fs::File::open(log_path)?;
    f.seek(SeekFrom::Start(a))?;
    let mut r = std::io::BufReader::new(f);
    let mut out = crate::hashlog::append(&crate::hashlog::done_path(log_path), crate::hashlog::DONE)?;
    // every line that starts in [a, b]: a line begun before a was listed by the previous call
    let mut pos = a;
    let mut l = vec![];
    if a > 0 { pos += r.read_until(b'\n', &mut l)? as u64; }
    while pos <= b {
        l.clear();
        let n = r.read_until(b'\n', &mut l)?;
        if n == 0 { break; }
        pos += n as u64;
        // compact serde_json: "ih":"<40 hex>" (a quote inside a string value is always escaped)
        if let Some(i) = l.windows(6).position(|w| w == b"\"ih\":\"") {
            let s = i + 6;
            if let Some(ih) = l.get(s..s + 40).and_then(|h| std::str::from_utf8(h).ok()).and_then(crate::dist::unhex::<20>) { out.write_all(&ih)?; }
        }
    }
    out.flush()
}

/// Keeps the meta log small: a segment that will not be merged again (over seg_max/2 torrents) has its log range
/// archived to R2 (raw/<id>.jsonl.gz, input for a bigger merge elsewhere); log bytes before the first range still
/// needed are then freed with a hole punch (offsets stay valid, the crawler keeps appending to the same file).
fn trim_log(c: &Cfg, r2: &R2, st: &mut Value) {
    let segs = st["segments"].as_array().unwrap().clone();
    let mut keep_from = st["offset"].as_u64().unwrap_or(0);
    let mut changed = false;
    // merges join adjacent segments only, so everything up to the last big (final) segment is final too
    let last_final = segs.iter().rposition(|s| s["a"].is_u64() && s["ntorrents"].as_u64().unwrap_or(0) * 2 > c.seg_max);
    for (i, s) in segs.iter().enumerate() {
        let Some(a) = s["a"].as_u64() else { continue };
        let done = s["raw"].as_bool() == Some(true);
        let terminal = last_final.is_some_and(|l| i <= l);
        if !done && terminal {
            let path = format!("{}/work/raw.jsonl", c.dir);
            let ok = read_range(&c.log, a, s["b"].as_u64(), &path).ok().and_then(|_| {
                let mut e = flate2::write::GzEncoder::new(vec![], flate2::Compression::new(6));
                std::io::copy(&mut std::fs::File::open(&path).ok()?, &mut e).ok()?;
                let gz = e.finish().ok()?;
                r2.put(&c.bucket, &format!("raw/{}.jsonl.gz", s["id"].as_str().unwrap_or("x")), gz, "application/gzip", IMMUTABLE)
                    .map_err(|e| log(&format!("archive {}: {e}", s["id"]))).ok()
            }).is_some();
            let _ = std::fs::remove_file(&path);
            if ok { st["segments"][i]["raw"] = json!(true); changed = true; log(&format!("archived {} to raw/", s["id"])); }
            else { keep_from = keep_from.min(a); }
        } else if !done {
            keep_from = keep_from.min(a);
        }
    }
    if changed { save_state(c, st); }
    free_log(c, st, keep_from);
}

/// Frees the log before keep_from, once the hashes in it are in the done list.
fn free_log(c: &Cfg, st: &mut Value, keep_from: u64) {
    // whole 1 MB blocks only: the punch must not touch bytes at or after keep_from
    let punched = st["punched"].as_u64().unwrap_or(0);
    let upto = keep_from / (1 << 20) * (1 << 20);
    if upto > punched {
        // the crawler's dedup reads infohashes from the log at start: punched lines go to <log>.done.bin first
        if let Err(e) = save_done(&c.log, punched, upto) { log(&format!("log: done list: {e}")); return; }
        let r = std::process::Command::new("fallocate").args(["--punch-hole", "--offset", &punched.to_string(), "--length", &(upto - punched).to_string(), &c.log]).status();
        if matches!(r, Ok(s) if s.success()) {
            st["punched"] = json!(upto); save_state(c, st);
            log(&format!("log: freed bytes up to {} MB", upto >> 20));
        } else { log(&format!("log: punch failed: {r:?}")); }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    #[test]
    fn folds_only_full_runs_that_join() {
        let s = |id: &str, a: u64, n: u64| json!({"id": id, "a": a, "b": a + 1, "ntorrents": n, "raw": true});
        let mut v = vec![json!({"id": "old", "ntorrents": 10, "rebuilt": true}), s("a", 1, 40), s("gap", 5, 40), s("b", 6, 40), s("c", 7, 30), s("d", 8, 40), s("e", 9, 40)];
        assert_eq!(super::pick_fold(&v, 100), Some((2, 2)));
        assert_eq!(super::pick_fold(&v, 150), Some((2, 4)));
        assert_eq!(super::pick_fold(&v, 1000), None);
        // not archived yet: stops the run
        v[4]["raw"] = json!(false);
        assert_eq!(super::pick_fold(&v, 100), None);
        let f = json!({"id": "f", "raws": ["gap", "b"]});
        assert!(super::put_fold(&mut v, json!({"id": "f", "raws": ["gap", "c"]})).is_none());
        assert_eq!(super::put_fold(&mut v, f.clone()).unwrap().iter().map(|s| s["id"].as_str().unwrap()).collect::<Vec<_>>(), ["gap", "b"]);
        assert_eq!(v.iter().map(|s| s["id"].as_str().unwrap()).collect::<Vec<_>>(), ["old", "a", "f", "c", "d", "e"]);
        assert!(super::put_fold(&mut v, f).is_none());
    }

    #[test]
    fn drops_only_what_nobody_reads() {
        let id = |c: char| format!("c{}", c.to_string().repeat(24));
        assert!(super::is_seg_id(&id('a')) && super::is_seg_id("g1798-12"));
        for bad in ["", "dicts", "t", "snap", "raw", "manifest.json", "g1-", "g-1", "c12", &id('z'), "../x"] { assert!(!super::is_seg_id(bad), "{bad}"); }
        let mut st = json!({"segments": [{"id": id('a')}]});
        assert!(super::pick_drop(&mut st, 900, 5000, 5000).is_empty());
        super::retire(&mut st, &[json!({"id": id('a')}), json!({"id": id('b'), "btih": "x"}), json!({"id": "dicts"})], 1000);
        super::retire(&mut st, &[json!({"id": id('d')})], 1500);
        // too early; no manifest written since; then only b, as a is in use again and d is younger
        assert!(super::pick_drop(&mut st, 900, 1001, 1899).is_empty());
        assert!(super::pick_drop(&mut st, 900, 1000, 1900).is_empty());
        let d = super::pick_drop(&mut st, 900, 1001, 1900);
        assert_eq!((d.len(), d[0]["id"].as_str().unwrap()), (1, id('b').as_str()));
        assert_eq!(st["trash"], json!([{"id": id('d'), "btih": null, "at": 1500}]));
    }

    #[test]
    fn done_list_has_every_hash_once() {
        let p = std::env::temp_dir().join(format!("bdx-done-{}", std::process::id())).to_string_lossy().into_owned();
        // lines of very different length, so cuts fall inside lines, also a line longer than several cuts
        let log: String = (0..200).map(|i| format!("{{\"files\":\"{}\",\"ih\":\"{i:040x}\",\"name\":\"x\"}}\n", "f".repeat(if i == 90 { 5000 } else { i * 7 % 300 }))).collect();
        std::fs::write(&p, &log).unwrap();
        let _ = std::fs::remove_file(format!("{p}.done.bin"));
        let line = log.find('\n').unwrap() as u64 + 1; // a cut exactly at a line start
        let mut cuts = vec![0, line];
        while cuts.last().unwrap() + 1000 < log.len() as u64 { cuts.push(cuts.last().unwrap() + 1000); }
        for w in cuts.windows(2) { super::save_done(&p, w[0], w[1]).unwrap(); }
        let mut got: Vec<String> = vec![];
        crate::hashlog::each(&format!("{p}.done.bin"), 20, |r| got.push(crate::dist::hex(r))).unwrap();
        assert!(got.len() >= 195);
        for (i, l) in got.iter().enumerate() { assert_eq!(*l, format!("{i:040x}")); }
        for f in [p.clone(), format!("{p}.done.bin")] { let _ = std::fs::remove_file(f); }
    }
}
