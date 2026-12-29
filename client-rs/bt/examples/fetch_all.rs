//! Downloads every file of a torrent, waits until all of it is verified, and writes the files out.
//!   cargo run --example fetch_all -- INFOHASH OUT_DIR SECS [PEER ...]

use std::os::unix::fs::FileExt;
use std::time::{Duration, Instant};

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    let (out, secs) = (std::path::PathBuf::from(&a[2]), a[3].parse().unwrap());
    let s = bt::Session::start(out.join("cache"), 0).await.unwrap();
    let t = s.torrent(bt::unhex(&a[1]).expect("infohash"));
    t.add_peers(a[4..].iter().map(|x| x.parse().expect("peer")));
    let t0 = Instant::now();
    let Some(info) = t.wait_info(Duration::from_secs(secs)).await else { println!("FAIL no metadata: {}", bt::peer::stats()); std::process::exit(1) };
    println!("metadata {:.1}s: {} files, {} pieces of {} KB, v2 {}", t0.elapsed().as_secs_f64(), info.files.len(), info.npieces(), info.piece_len >> 10, info.v2.is_some());
    for f in 0..info.files.len() { t.want_file(f); }
    let left = || (0..info.files.len()).filter(|f| { let x = t.status(Some(*f)); x.have < x.size }).count();
    while left() > 0 {
        if t0.elapsed().as_secs() > secs { println!("FAIL {} files not verified: {}", left(), t.diag(0)); std::process::exit(1); }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    println!("verified {:.1}s", t0.elapsed().as_secs_f64());
    for (i, e) in info.files.iter().enumerate() {
        let p = out.join("files").join(&e.path);
        std::fs::create_dir_all(p.parent().unwrap()).unwrap();
        let f = std::fs::File::create(p).unwrap();
        let (r, mut buf, mut at) = (t.reader(i), vec![0u8; 1 << 20], 0);
        while at < e.len {
            let n = r.read(at, &mut buf, Duration::from_secs(5)).await.expect("read");
            f.write_all_at(&buf[..n], at).unwrap();
            at += n as u64;
        }
    }
    println!("DONE");
}
