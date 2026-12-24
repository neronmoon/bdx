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

/// Crawler side: every `secs` sends the new lines of the push file (gzipped, ≤ 4 MB raw per request) to `url`;
/// the offset sent so far is kept in <path>.off, so nothing is lost across restarts. A fully sent file is truncated.
pub fn pusher(path: String, url: String, secs: u64, w: Arc<Mutex<BufWriter<std::fs::File>>>) {
    let offp = format!("{path}.off");
    let mut off: u64 = std::fs::read_to_string(&offp).ok().and_then(|s| s.trim().parse().ok()).unwrap_or(0);
    let cl = http();
    loop {
        std::thread::sleep(Duration::from_secs(secs));
        let _ = w.lock().unwrap().flush();
        let Ok(mut f) = std::fs::File::open(&path) else { continue };
        let len = f.metadata().map(|m| m.len()).unwrap_or(0);
        if off > len { off = 0; }
        while off < len {
            let mut buf = vec![0u8; ((len - off) as usize).min(4 << 20)];
            if f.seek(SeekFrom::Start(off)).is_err() || f.read_exact(&mut buf).is_err() { break; }
            let Some(end) = buf.iter().rposition(|&c| c == b'\n') else { break };
            let body = &buf[..=end];
            let n = body.iter().filter(|&&c| c == b'\n').count();
            match cl.post(&url).header("content-type", "application/gzip").body(gzip(body)).send() {
                Ok(r) if r.status().is_success() => {
                    off += end as u64 + 1;
                    let _ = std::fs::write(&offp, off.to_string());
                    log(&format!("push: {n} records sent: {}", r.text().unwrap_or_default().trim()));
                }
                Ok(r) => { log(&format!("push: HTTP {}: {}", r.status(), r.text().unwrap_or_default().chars().take(200).collect::<String>())); break; }
                Err(e) => { log(&format!("push: {e}")); break; }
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
    Some(json!({"ih": hex(ih), "name": m.name, "plen": m.piece_len, "t": t, "via": via, "np": np, "pa": pa.iter().take(8).collect::<Vec<_>>(),
        "files": m.files.iter().enumerate().map(|(i, (p, l))| match m.roots.get(i).filter(|r| !r.is_empty()) {
            Some(r) => json!([p, l, r]), None => json!([p, l]) }).collect::<Vec<_>>()}).to_string())
}

/// Infohashes already in a metadata log, its .done list, or any file with one infohash (or JSON line with "ih") per line.
fn load_known(paths: &[String], known: &mut HashSet<[u8; 20]>) {
    for p in paths {
        let Ok(f) = std::fs::File::open(p) else { continue };
        let before = known.len();
        for l in std::io::BufReader::new(f).split(b'\n').map_while(Result::ok) {
            let s = String::from_utf8_lossy(&l);
            let h = if let Some(i) = s.find("\"ih\":\"") { s.get(i + 6..i + 46).map(|x| x.to_string()) } else { s.get(..40).map(|x| x.to_string()) };
            if let Some(ih) = h.and_then(|h| unhex::<20>(&h)) { known.insert(ih); }
        }
        log(&format!("known: {} from {p}", known.len() - before));
    }
}

pub struct CollectCfg {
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
    let mut paths = vec![log_path.clone(), format!("{log_path}.done")];
    paths.extend(cc.known.iter().cloned());
    load_known(&paths, &mut known);
    let _ = std::fs::OpenOptions::new().create(true).append(true).open(&log_path);
    let pc = cc.pc;
    std::thread::spawn(move || pubr::run(pc));
    let mut out = BufWriter::new(std::fs::OpenOptions::new().create(true).append(true).open(&log_path).expect("open log"));
    let mut last_filter: Option<Instant> = None;
    let mut known_at_filter = usize::MAX;
    loop {
        if last_filter.map_or(true, |t| t.elapsed().as_secs() >= cc.filter_secs) && known.len() != known_at_filter {
            let mut b = Bloom::new(known.len() + known.len() / 4);
            for ih in &known { b.add(ih); }
            let bytes = b.to_bytes();
            match r2.put(&bucket, &format!("{prefix}/filter.bin"), bytes.clone(), "application/octet-stream", "public, max-age=300") {
                Ok(()) => { log(&format!("filter: {} infohashes, {} KB", known.len(), bytes.len() >> 10)); last_filter = Some(Instant::now()); known_at_filter = known.len(); }
                Err(e) => log(&format!("filter: {e}")),
            }
        }
        if cc.ingest {
            match r2.list(&bucket, &cc.incoming) {
                Err(e) => log(&format!("list: {e}")),
                Ok(mut keys) => {
                    keys.sort();
                    for (k, _) in keys {
                        let (st, body) = match r2.get(&bucket, &k) { Ok(x) => x, Err(e) => { log(&e); continue } };
                        if st != 200 { log(&format!("get {k}: HTTP {st}")); continue; }
                        let (mut new, mut dup, mut bad) = (0, 0, 0);
                        for l in gunzip(&body, 256 << 20).unwrap_or_default().split(|&c| c == b'\n').filter(|l| !l.is_empty()) {
                            let Ok(r) = serde_json::from_slice::<Value>(l) else { bad += 1; continue };
                            let Some(info) = r["info"].as_str().and_then(|s| b64().decode(s).ok()) else { bad += 1; continue };
                            // the infohash is computed here, never taken from the record
                            let ih = sha1(&info);
                            if known.contains(&ih) { dup += 1; continue; }
                            let pa: Vec<String> = r["pa"].as_array().map(|a| a.iter().filter_map(|x| x.as_str()).filter(|s| s.parse::<std::net::SocketAddr>().is_ok()).map(String::from).collect()).unwrap_or_default();
                            match meta_line(&ih, &info, r["via"].as_str().unwrap_or("push"), r["np"].as_u64().unwrap_or(0), &pa, r["t"].as_u64().unwrap_or(now()).min(now())) {
                                Some(line) => { let _ = writeln!(out, "{line}"); known.insert(ih); new += 1; }
                                None => bad += 1,
                            }
                        }
                        if out.flush().is_ok() {
                            match r2.delete(&bucket, &k) { Ok(_) => {}, Err(e) => log(&format!("delete {k}: {e}")) }
                        }
                        log(&format!("ingest {k}: {new} new, {dup} known, {bad} bad"));
                    }
                }
            }
        }
        std::thread::sleep(Duration::from_secs(cc.every));
    }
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
