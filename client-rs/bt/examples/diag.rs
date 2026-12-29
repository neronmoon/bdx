//! Why is a file slow: plays it like the player would (a reader at the start, the file wanted) and every 2 s
//! prints the swarm and connection state and read progress.
//!   cargo run --release --example diag -- <infohash> <file index> [seconds]
//! FULL=1: download the whole file (no player reads); PEERS=1: every known peer with how it went.

use std::time::{Duration, Instant};

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    let ih = bt::unhex(&a[1]).expect("infohash");
    let fi: usize = a[2].parse().unwrap();
    let secs: u64 = a.get(3).and_then(|x| x.parse().ok()).unwrap_or(40);
    let cache = format!("/tmp/bdx-diag-{}", std::process::id());
    let s = bt::Session::start(cache.clone().into(), 0).await.unwrap();
    bt::torrent::set_ahead(48 << 20);
    let t = s.torrent(ih);
    let t0 = Instant::now();
    println!("PORT {}", t.our_port());
    // a peer to start with (local checks)
    if let Some(a) = std::env::var("BDX_PEER").ok().and_then(|x| x.parse().ok()) { t.add_peers([a]); }
    let st = t.clone();
    let mon = tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(2)).await;
            let x = st.status(Some(fi));
            if std::env::var_os("QUIET").is_none() { println!("[{:5.1}s] {:5.1} MB/s  {}", t0.elapsed().as_secs_f64(), x.rate / 1048576.0, st.diag(fi)); }
            st.diag_peak();
        }
    });
    let info = t.wait_info(Duration::from_secs(60)).await;
    match &info { Some(i) => println!("metadata {:.1}s: {} ({} files) -> {}", t0.elapsed().as_secs_f64(), i.name, i.files.len(), i.files[fi].path),
                  None => println!("no metadata in 60 s") }
    if info.is_some() && std::env::var_os("FULL").is_some() {
        // plain download of the whole file until the time is up, counted from the start
        t.want_file(fi);
        tokio::time::sleep(Duration::from_secs(secs).saturating_sub(t0.elapsed())).await;
    } else if info.is_some() {
        t.want_file(fi);
        let rd = t.reader(fi);
        let mut buf = vec![0u8; 1 << 20];
        let mut pos = 0u64;
        let tr = Instant::now();
        let mut marks = vec![(1u64 << 20, "1 MB"), (8 << 20, "8 MB"), (32 << 20, "32 MB")];
        while tr.elapsed().as_secs() < secs && !marks.is_empty() {
            match rd.read(pos, &mut buf, Duration::from_secs(secs)).await { Ok(n) if n > 0 => pos += n as u64, _ => break }
            while let Some(&(m, l)) = marks.first() { if pos >= m { println!("read {l} in {:.1}s", tr.elapsed().as_secs_f64()); marks.remove(0); } else { break } }
        }
        let left = secs.saturating_sub(tr.elapsed().as_secs());
        tokio::time::sleep(Duration::from_secs(left.min(10))).await;
    }
    mon.abort();
    let x = t.status(Some(fi));
    println!("SUMMARY {} {} {}", &a[1][..8], t.diag_kv(fi, x.rate), bt::peer::stats());
    if std::env::var_os("PEERS").is_some() { print!("{}{}", t.diag_conns(), t.diag_peers()); }
    let _ = std::fs::remove_dir_all(&cache);
}
