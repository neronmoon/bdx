//! Stream check for bdx-bt (same measurements as client/stream_check.py for libtorrent):
//!   cargo run --release --example stream_check -- <infohash> <file index> [cache dir]
//! metadata time, first byte, first 1 MB, a seek to the middle, the whole file, then mpv decoding 5 s.

use std::time::{Duration, Instant};

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    let ih = bt::unhex(&a[1]).expect("infohash");
    let fi: usize = a[2].parse().unwrap();
    let cache = a.get(3).cloned().unwrap_or_else(|| format!("/tmp/bdx-bt-check-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&cache);
    let s = bt::Session::start(cache.clone().into(), 0).await.unwrap();
    let port = bt::http::serve(s.clone(), 0).await.unwrap();
    let t0 = Instant::now();
    let t = s.torrent(ih);
    let st = t.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let x = st.status(Some(fi));
            eprintln!("   [{:5.1}s] conns {} seeds {} known {} trk-seeds {} {:.2} MB/s have {:.1}/{:.1} MB",
                      t0.elapsed().as_secs_f64(), x.peers, x.seeds, x.known, x.tracker_seeds, x.rate / 1048576.0, x.have as f64 / 1048576.0, x.size as f64 / 1048576.0);
        }
    });
    let info = t.wait_info(Duration::from_secs(90)).await.expect("no metadata");
    let e = info.files[fi].clone();
    println!("metadata {:.1}s  {}  {:.1} MB  piece {} KB", t0.elapsed().as_secs_f64(), e.path, e.len as f64 / 1048576.0, info.piece_len >> 10);
    let rd = t.reader(fi);
    t.want_file(fi);
    let mut buf = vec![0u8; 1 << 20];
    let t1 = Instant::now();
    let mut got = 0usize;
    let mut first = None;
    while got < buf.len().min(e.len as usize) {
        let n = rd.read(got as u64, &mut buf[got..], Duration::from_secs(120)).await.expect("read");
        if first.is_none() { first = Some(t1.elapsed().as_secs_f64()); }
        got += n;
    }
    println!("first byte {:.1}s (since start {:.1}s), first 1 MB {:.1}s", first.unwrap(), t0.elapsed().as_secs_f64() - t1.elapsed().as_secs_f64() + first.unwrap(), t1.elapsed().as_secs_f64());
    let rd2 = t.reader(fi);
    let t2 = Instant::now();
    let mut b2 = vec![0u8; 256 << 10];
    let n = rd2.read(e.len / 2, &mut b2, Duration::from_secs(120)).await.expect("seek read");
    println!("seek to middle: first {} bytes in {:.1}s", n, t2.elapsed().as_secs_f64());
    drop(rd2);
    let url = format!("http://127.0.0.1:{port}/stream/{}/{fi}", a[1]);
    let t3 = Instant::now();
    let st = tokio::process::Command::new("mpv").args(["--no-config", "--no-video", "--ao=null", "--length=5", "--msg-level=all=error", &url])
        .status().await.unwrap();
    println!("mpv 5 s: {} in {:.1}s", st, t3.elapsed().as_secs_f64());
    // the whole file
    let t4 = Instant::now();
    let mut pos = 0u64;
    let mut big = vec![0u8; 1 << 20];
    while pos < e.len {
        pos += rd.read(pos, &mut big, Duration::from_secs(120)).await.expect("read") as u64;
    }
    println!("whole file {:.1} MB in {:.1}s ({:.1} MB/s)", e.len as f64 / 1048576.0, t4.elapsed().as_secs_f64(), e.len as f64 / 1048576.0 / t4.elapsed().as_secs_f64());
    println!("{}", if st.success() { "PASS" } else { "FAIL" });
    let _ = std::fs::remove_dir_all(&cache);
    std::process::exit(if st.success() { 0 } else { 1 });
}
