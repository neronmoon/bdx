//! Are two torrent files the same bytes? Reads 1 MB at the start, the middle and the end of each and compares.
//!   cargo run --release --example same_check -- <ih1> <fi1> <ih2> <fi2>
use sha1::{Digest, Sha1};
use std::time::Duration;

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    let cache = format!("/tmp/bdx-same-{}", std::process::id());
    let s = bt::Session::start(cache.clone().into(), 0).await.unwrap();
    let side = |ih: &str, fi: &str| (s.torrent(bt::unhex(ih).unwrap()), fi.parse::<usize>().unwrap());
    let (t1, f1) = side(&a[1], &a[2]);
    let (t2, f2) = side(&a[3], &a[4]);
    let (Some(i1), Some(i2)) = (t1.wait_info(Duration::from_secs(60)).await, t2.wait_info(Duration::from_secs(60)).await) else {
        println!("RESULT no-metadata"); return;
    };
    let (e1, e2) = (i1.files[f1].clone(), i2.files[f2].clone());
    println!("A: {} ({} bytes, piece {} KB, offset in torrent {})", e1.path, e1.len, i1.piece_len >> 10, e1.offset);
    println!("B: {} ({} bytes, piece {} KB, offset in torrent {})", e2.path, e2.len, i2.piece_len >> 10, e2.offset);
    if e1.len != e2.len { println!("RESULT different-size"); return; }
    t1.want_file(f1); t2.want_file(f2);
    let (r1, r2) = (t1.reader(f1), t2.reader(f2));
    let mut all = true;
    for off in [0, e1.len / 2, e1.len.saturating_sub(1 << 20)] {
        let mut h = vec![];
        for r in [&r1, &r2] {
            let mut buf = vec![0u8; (1u64 << 20).min(e1.len - off) as usize];
            let mut got = 0;
            while got < buf.len() {
                match r.read(off + got as u64, &mut buf[got..], Duration::from_secs(90)).await { Ok(n) if n > 0 => got += n, _ => break }
            }
            h.push(if got == buf.len() { Some(<[u8; 20]>::from(Sha1::digest(&buf))) } else { None });
        }
        let same = matches!((&h[0], &h[1]), (Some(x), Some(y)) if x == y);
        all &= same;
        println!("  {:>6.0} MB: {}", off as f64 / 1048576.0, match (&h[0], &h[1]) { (Some(_), Some(_)) => if same { "same" } else { "DIFFERENT" }, _ => "no data in 90 s" });
    }
    println!("RESULT {}", if all { "same" } else { "not-proven" });
    let _ = std::fs::remove_dir_all(&cache);
}
