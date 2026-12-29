//! seg_terms OUT_DIR [threads]: the word list of every segment of the live index (OUT_DIR/<segment>.terms), for the first
//! build of the client's dictionary. Segments built since then carry the list themselves (terms.bin).
//! Reads whole main tables (~15 GB for 87 M files) and keeps only the words; segments already there are skipped.
use bdx_search::common::{get_str, rvarint};
use bdx_search::http::{agent, par_map, Remote};
use serde_json::Value;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

fn main() -> anyhow::Result<()> {
    let out = std::env::args().nth(1).expect("OUT_DIR");
    let threads: usize = std::env::args().nth(2).and_then(|x| x.parse().ok()).unwrap_or(8);
    std::fs::create_dir_all(&out)?;
    let base = std::env::var("BDX_BASE").unwrap_or_else(|_| bdx_search::BASE.to_string());
    let ag = agent();
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs();
    let mf: Value = serde_json::from_slice(&Remote::new(ag.clone(), &base, 1)?.get(&format!("manifest.json?{now}"), 0, None)?)?;
    let ids: Vec<String> = mf["segments"].as_array().unwrap().iter().map(|s| s["id"].as_str().unwrap().to_string())
        .filter(|id| !std::path::Path::new(&format!("{out}/{id}.terms")).exists()).collect();
    // the files of the main table: (segment, file, length)
    let mut jobs: Vec<(usize, String, u64)> = vec![];
    for (i, id) in ids.iter().enumerate() {
        let root: Value = serde_json::from_slice(&Remote::new(ag.clone(), &format!("{base}/{id}"), 1)?.get("root.json", 0, None)?)?;
        let t = &root["main"];
        let nb = t["B"].as_u64().unwrap() as usize;
        let sizes = bdx_search::common::unpack_sizes(t["sizes"].as_str().unwrap(), nb)?;
        let sh = t["shards"].as_array().unwrap();
        for (k, s) in sh.iter().enumerate() {
            let a = s[0].as_u64().unwrap() as usize;
            let b = sh.get(k + 1).map_or(nb, |x| x[0].as_u64().unwrap() as usize);
            jobs.push((i, s[1].as_str().unwrap().to_string(), sizes[a..b].iter().sum()));
        }
    }
    let total: u64 = jobs.iter().map(|j| j.2).sum();
    eprintln!("{} segments, {} files, {:.2} GB", ids.len(), jobs.len(), total as f64 / 1e9);
    let done = AtomicU64::new(0);
    let left: Vec<AtomicU64> = (0..ids.len()).map(|i| AtomicU64::new(jobs.iter().filter(|j| j.0 == i).count() as u64)).collect();
    let got: Vec<std::sync::Mutex<Vec<(String, u64)>>> = ids.iter().map(|_| Default::default()).collect();
    let t0 = std::time::Instant::now();
    par_map(&jobs, threads, |(i, name, len)| {
        let rem = Remote::new(ag.clone(), &format!("{base}/{}", ids[*i]), 1)?;
        let (mut buf, mut off, mut mine) = (Vec::<u8>::new(), 0u64, vec![]);
        while off < *len {
            let l = (len - off).min(4 << 20);
            buf.extend(rem.get(name, off, Some(l))?);
            off += l;
            done.fetch_add(l, Relaxed);
            // whole entries only; the rest waits for the next piece
            let mut at = 0;
            loop {
                let mut p = at;
                let Some(tl) = rvarint(&buf, &mut p) else { break };
                if p + tl as usize > buf.len() { break; }
                p = at;
                let term = get_str(&buf, &mut p).unwrap();
                let mut v = [0u64; 7];
                if v.iter_mut().any(|x| match rvarint(&buf, &mut p) { Some(n) => { *x = n; false } None => true }) { break; }
                if p + v[6] as usize > buf.len() { break; }
                at = p + v[6] as usize;
                if is_word(&term) { mine.push((term, v[0])); }
            }
            buf.drain(..at);
        }
        anyhow::ensure!(buf.is_empty(), "{name}: {} bytes left over", buf.len());
        got[*i].lock().unwrap().append(&mut mine);
        if left[*i].fetch_sub(1, Relaxed) == 1 {
            let mut v = std::mem::take(&mut *got[*i].lock().unwrap());
            v.sort();
            let p = format!("{out}/{}.terms", ids[*i]);
            std::fs::write(format!("{p}.tmp"), pack(&v)?)?;
            std::fs::rename(format!("{p}.tmp"), &p)?;
            eprintln!("{:5.1}%  {:.0} MB/s  {} words in {}", done.load(Relaxed) as f64 * 100.0 / total as f64, done.load(Relaxed) as f64 / 1e6 / t0.elapsed().as_secs_f64(), v.len(), ids[*i]);
        }
        Ok(())
    })?;
    Ok(())
}

/// As dict_word() and Packer of crawler/src/words.rs.
fn is_word(t: &str) -> bool {
    let cjk = |c: char| matches!(c as u32, 0x3040..=0x30ff | 0x3400..=0x4dbf | 0x4e00..=0x9fff | 0xac00..=0xd7af | 0xf900..=0xfaff);
    let (n, digits) = (t.chars().count(), t.chars().filter(|c| c.is_numeric()).count());
    (2..=20).contains(&n) && digits <= 3 && digits < n && !t.chars().any(|c| cjk(c) || c == '_')
}

fn varint(mut n: u64, out: &mut Vec<u8>) {
    while n >= 0x80 { out.push((n as u8 & 0x7f) | 0x80); n >>= 7; }
    out.push(n as u8);
}

fn pack(v: &[(String, u64)]) -> Result<Vec<u8>, std::io::Error> {
    let (mut b, mut prev): (Vec<u8>, &[u8]) = (vec![], b"");
    for (w, n) in v {
        let w = w.as_bytes();
        let p = prev.iter().zip(w).take_while(|(a, b)| a == b).count();
        varint(p as u64, &mut b);
        varint((w.len() - p) as u64, &mut b);
        b.extend_from_slice(&w[p..]);
        varint(*n, &mut b);
        prev = w;
    }
    zstd::encode_all(&b[..], 12)
}
