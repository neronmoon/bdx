//! One file from several swarms as one group: reads it from the start for SECS and reports what each swarm brought.
//!   group_check <ih> <fi> <secs> <alt_ih>:<alt_fi> [...]
//! BDX_GROUP_CORRUPT=1 makes member 1 send wrong bytes: it must end up bad and the bytes read must stay right
//! (they are checked against the primary's own piece hashes at the end).
use std::time::{Duration, Instant};

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    let secs: u64 = a[3].parse().unwrap();
    let cache = format!("/tmp/bdx-group-{}", std::process::id());
    let s = bt::Session::start(cache.clone().into(), 0).await.unwrap();
    let t = s.torrent(bt::unhex(&a[1]).unwrap());
    let fi: usize = a[2].parse().unwrap();
    let info = t.wait_info(Duration::from_secs(60)).await.expect("no metadata");
    let size = info.files[fi].len;
    let g = s.group(&t, fi, size).unwrap();
    let grd = g.reader();
    let mut alts: Vec<(std::sync::Arc<bt::Torrent>, usize)> = a[4..].iter().map(|x| {
        let (h, f) = x.split_once(':').unwrap();
        (s.torrent(bt::unhex(h).unwrap()), f.parse().unwrap())
    }).collect();
    println!("file {} ({:.0} MB), {} other swarms", info.files[fi].path, size as f64 / 1048576.0, alts.len());
    let t0 = Instant::now();
    let mut pos = 0u64;
    let mut buf = vec![0u8; 256 << 10];
    let mut last = Instant::now();
    let mut first = None;
    while t0.elapsed() < Duration::from_secs(secs) && pos < size {
        alts.retain(|(at, af)| match at.info() {
            Some(i) => { if i.files.get(*af).map_or(false, |x| x.len == size) { g.add(at.clone(), *af); } false }
            None => true,
        });
        let left = Duration::from_secs(secs).saturating_sub(t0.elapsed()).max(Duration::from_millis(1));
        match grd.read(pos, &mut buf, left.min(Duration::from_secs(5))).await {
            Ok(n) if n > 0 => { if first.is_none() { first = Some(t0.elapsed()); } pos += n as u64; }
            _ => {}
        }
        if last.elapsed() > Duration::from_secs(5) {
            last = Instant::now();
            let sm: Vec<String> = g.summary().iter().map(|(ih, p, b, got)| format!("{ih}{}{} {:.0}MB", if *p { "✓" } else { "?" }, if *b { "✗" } else { "" }, *got as f64 / 1048576.0)).collect();
            println!("{:>4.0}s read {:>6.0} MB  {}", t0.elapsed().as_secs_f64(), pos as f64 / 1048576.0, sm.join("  "));
        }
    }
    let el = t0.elapsed().as_secs_f64();
    println!("first byte {:.1}s, read {:.0} MB in {:.0}s = {:.1} MB/s", first.map_or(-1.0, |x| x.as_secs_f64()), pos as f64 / 1048576.0, el, pos as f64 / 1048576.0 / el);
    for (ih, p, b, got) in g.summary() { println!("  swarm {ih} proven={p} bad={b} filled {:.1} MB", got as f64 / 1048576.0); }
    // the bytes read must be the primary's: check whole primary pieces inside what was read against its hashes
    let e = &info.files[fi];
    let (p0, p1) = (e.offset.div_ceil(info.piece_len), (e.offset + pos) / info.piece_len);
    let mut ok = 0; let mut badp = 0;
    let gf = std::fs::File::open(format!("{cache}/groups/{}-{fi}/data", a[1])).unwrap();
    use sha1::Digest; use std::os::unix::fs::FileExt;
    for p in p0..p1.min(p0 + 400) {
        let (ps, pl) = (p * info.piece_len, info.piece_len.min(info.total - p * info.piece_len));
        if ps + pl > e.offset + pos { break; }
        let mut v = vec![0u8; pl as usize];
        if gf.read_exact_at(&mut v, ps - e.offset).is_err() { continue; }
        if <[u8; 20]>::from(sha1::Sha1::digest(&v)) == info.hashes[p as usize] { ok += 1 } else { badp += 1 }
    }
    println!("RESULT pieces of the primary checked in the group file: {ok} ok, {badp} wrong");
    let _ = std::fs::remove_dir_all(&cache);
}
