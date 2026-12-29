//! peer_count FILE [jobs] [limit s]: how fast the live peer counts of a results page come. FILE: a line per result, its
//! torrents (hex) separated by spaces. Prints when the trackers and the DHT answered, and what each of them knew.
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

fn pct(v: &mut Vec<u128>, all: usize) -> String {
    v.sort();
    let at = |p: f64| { let i = ((all as f64 * p).ceil() as usize).max(1) - 1; v.get(i).map_or("-".into(), |x| x.to_string()) };
    format!("{}/{} answered; 25% {} 50% {} 75% {} 90% {} 100% {} ms", v.len(), all, at(0.25), at(0.5), at(0.75), at(0.9), at(1.0))
}

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    let (jobs, limit) = (a.get(2).map_or(16, |x| x.parse().unwrap()), a.get(3).map_or(8.0, |x| x.parse::<f64>().unwrap()));
    let rows: Vec<Vec<[u8; 20]>> = std::fs::read_to_string(&a[1]).unwrap().lines().map(|l| l.split(' ').filter_map(bt::unhex).collect()).collect();
    let mut all: Vec<[u8; 20]> = vec![];
    for h in rows.iter().flatten() { if !all.contains(h) { all.push(*h); } }
    let dht = bt::dht::Dht::start(0, std::env::var_os("NODES").map(Into::into)).await.unwrap();
    tokio::time::sleep(Duration::from_secs_f64(std::env::var("WARM").map_or(4.0, |x| x.parse().unwrap()))).await;
    println!("{} rows, {} torrents, {} nodes known, {jobs} searches at once", rows.len(), all.len(), dht.node_count());
    let t0 = Instant::now();
    let trk: Arc<Mutex<Vec<(u128, String, usize, usize)>>> = Default::default();
    let known: Arc<Mutex<std::collections::HashMap<[u8; 20], (u128, u32)>>> = Default::default();
    let mut js = tokio::task::JoinSet::new();
    for part in all.chunks(bt::tracker::SCRAPE_MAX) { for u in bt::tracker::TRACKERS {
        let (part, trk, known) = (part.to_vec(), trk.clone(), known.clone());
        js.spawn(async move {
            let r = bt::tracker::scrape(u, &part).await;
            let ms = t0.elapsed().as_millis();
            let got = r.as_ref().map_or(0, |r| r.iter().filter(|x| x.0 + x.1 > 0).count());
            trk.lock().unwrap().push((ms, u.to_string(), got, r.map_or(0, |r| r.len())));
            if let Some(r) = trk.lock().unwrap().last().map(|x| x.3) { let _ = r; }
            (u, ms, got)
        });
        let _ = &known;
    } }
    let next = Arc::new(Mutex::new(all.clone().into_iter()));
    let res: Arc<Mutex<Vec<(u128, u128, [u8; 20], Option<usize>)>>> = Default::default();
    let mut ds = tokio::task::JoinSet::new();
    for _ in 0..jobs { let (next, res, dht) = (next.clone(), res.clone(), dht.clone()); ds.spawn(async move { loop {
        let Some(h) = next.lock().unwrap().next() else { break };
        let t = Instant::now();
        let n = dht.count_peers(h, Duration::from_secs_f64(limit), |_| {}).await;
        res.lock().unwrap().push((t0.elapsed().as_millis(), t.elapsed().as_millis(), h, n));
    } }); }
    while js.join_next().await.is_some() {}
    while ds.join_next().await.is_some() {}
    let mut t = trk.lock().unwrap().clone(); t.sort();
    for (ms, u, got, n) in t { println!("  tracker {ms:5} ms  knows {got:3} of {n:3}  {u}"); }
    let r = res.lock().unwrap();
    println!("DHT: {}", pct(&mut r.iter().map(|x| x.0).collect(), all.len()));
    println!("DHT, one search: {}", pct(&mut r.iter().map(|x| x.1).collect(), all.len()));
    println!("DHT: with peers {}, none {}, no answer {}, peers in all {}", r.iter().filter(|x| x.3.is_some_and(|n| n > 0)).count(), r.iter().filter(|x| x.3 == Some(0)).count(), r.iter().filter(|x| x.3.is_none()).count(), r.iter().filter_map(|x| x.3).sum::<usize>());
    let done = |row: &Vec<[u8; 20]>| row.iter().map(|h| r.iter().find(|x| x.2 == *h).map_or(u128::MAX, |x| x.0)).max().unwrap_or(0);
    println!("rows whole by the DHT alone: {}", pct(&mut rows.iter().map(done).collect(), rows.len()));
}
