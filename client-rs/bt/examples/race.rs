//! Warm-up race: first and last pieces of many files at once (one per line on stdin: "<infohash> <file index> <label>"),
//! logging when each one's metadata, first connection and head arrive.
//!   ... | cargo run --release --example race -- [seconds]

use std::io::BufRead;
use std::time::{Duration, Instant};

#[tokio::main]
async fn main() {
    let secs: f64 = std::env::args().nth(1).and_then(|x| x.parse().ok()).unwrap_or(20.0);
    let cache = format!("/tmp/bdx-bt-race-{}", std::process::id());
    let s = bt::Session::start(cache.clone().into(), 0).await.unwrap();
    let items: Vec<(String, usize, String)> = std::io::stdin().lock().lines().map_while(Result::ok).filter_map(|l| {
        let mut p = l.splitn(3, ' ');
        Some((p.next()?.to_string(), p.next()?.parse().ok()?, p.next().unwrap_or("").to_string()))
    }).collect();
    let t0 = Instant::now();
    let ts: Vec<_> = items.iter().map(|(ih, fi, _)| { let t = s.torrent(bt::unhex(ih).unwrap()); t.want_head(*fi); t }).collect();
    let mut ev = vec![[None::<f64>; 3]; items.len()];
    while t0.elapsed().as_secs_f64() < secs {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let e = (t0.elapsed().as_secs_f64() * 10.0).round() / 10.0;
        for (i, t) in ts.iter().enumerate() {
            let st = t.status(Some(items[i].1));
            for (k, ok) in [st.meta, st.peers > 0, st.head].into_iter().enumerate() {
                if ok && ev[i][k].is_none() { ev[i][k] = Some(e); }
            }
        }
    }
    println!("{:>5} {:>5} {:>5} {:>6} {:>6}  version", "meta", "peer", "head", "conns", "seeds");
    for (i, t) in ts.iter().enumerate() {
        let st = t.status(Some(items[i].1));
        let f = |x: Option<f64>| x.map(|x| format!("{x:.1}")).unwrap_or("-".into());
        println!("{:>5} {:>5} {:>5} {:>6} {:>6}  {}", f(ev[i][0]), f(ev[i][1]), f(ev[i][2]), st.peers, st.seeds, items[i].2);
    }
    let n = ev.iter().filter(|e| e[2].is_some()).count();
    println!("heads: {n}/{} in {secs:.0} s", items.len());
    let _ = std::fs::remove_dir_all(&cache);
    std::process::exit(0);
}
