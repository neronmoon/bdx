//! Download speed on a list of torrents in one session, the way a client runs them.
//!   cargo run --release --example bench -- LIST SECS     (LIST: "<infohash> <file index>" per line)
//! Prints one JSON line per torrent: seconds to metadata, to 1 MB and to the whole file, MB of the file received at the end.
//! The same output comes from exp/14-any-torrent/lt_bench.py (libtorrent), so the two compare directly.

use std::time::{Duration, Instant};

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    let secs: f64 = a[2].parse().unwrap();
    let list: Vec<([u8; 20], i64)> = std::fs::read_to_string(&a[1]).unwrap().lines().filter(|l| !l.starts_with('#')).filter_map(|l| {
        let mut w = l.split_whitespace();
        Some((bt::unhex(w.next()?)?, w.next()?.parse().ok()?))
    }).collect();
    if let Some(k) = std::env::var("BDX_UP").ok().and_then(|x| x.parse::<u64>().ok()) { bt::torrent::set_upload(k << 10); } // KB/s
    let cache = std::path::PathBuf::from(format!("/tmp/bdx-bench-{}", std::process::id()));
    let s = bt::Session::start(cache.clone(), 0).await.unwrap();
    tokio::time::sleep(Duration::from_secs(10)).await; // DHT warm-up, not counted
    let t0 = Instant::now();
    let ts: Vec<_> = list.iter().map(|(ih, _)| s.torrent(*ih)).collect();
    let mut r = vec![(None::<f64>, None::<f64>, None::<f64>, 0f64, 0f64); ts.len()];
    loop {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let el = t0.elapsed().as_secs_f64();
        for (i, t) in ts.iter().enumerate() {
            let Some(info) = t.info() else { continue };
            // -1 = the largest file
            let fi = if list[i].1 < 0 { (0..info.files.len()).max_by_key(|f| info.files[*f].len).unwrap_or(0) } else { (list[i].1 as usize).min(info.files.len() - 1) };
            if r[i].0.is_none() { t.want_file(fi); }
            let (got, size) = (t.file_got(fi) as f64 / 1048576.0, info.files[fi].len as f64 / 1048576.0);
            let x = &mut r[i];
            x.0.get_or_insert(el);
            if got >= size.min(1.0) { x.1.get_or_insert(el); }
            if got >= size - 0.001 { x.2.get_or_insert(el); }
            (x.3, x.4) = (got, size);
            t.diag_peak();
        }
        if el >= secs || r.iter().all(|x| x.2.is_some()) { break; }
    }
    let f = |x: Option<f64>| x.map_or("null".into(), |v| format!("{v:.1}"));
    for (i, t) in ts.iter().enumerate() {
        let x = &r[i];
        println!("{{\"ih\":\"{}\",\"meta\":{},\"mb1\":{},\"done\":{},\"mb\":{:.1},\"size\":{:.1},\"conns\":{}}}", &bt::hex(&t.ih)[..8], f(x.0), f(x.1), f(x.2), x.3, x.4, t.diag_peaks().0);
    }
    println!("# {}", bt::peer::stats());
    if std::env::var_os("PEERS").is_some() { for t in &ts { print!("{}{}", t.diag_conns(), t.diag_peers()); } }
    let _ = std::fs::remove_dir_all(&cache);
}
