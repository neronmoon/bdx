//! Many real nodes on one machine: builds their segments, joins them, runs queries and compares with one store that has everything.
//!   many DIR DUMP QUERIES NODES COPIES CLIENTS CONNECTIONS [dead% [copy ms]]
use bdx_index::bencode::B;
use bdx_index::search::Query;
use bdx_net::{Config, Net, Seg};
use bdx_node::{ask::Asker, serve::Served, store::*};
use rayon::prelude::*;
use std::collections::HashSet;
use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

fn net(k: u32, seg: Seg, most: usize) -> Arc<Net> {
    let mut key = [7u8; 32];
    key[..4].copy_from_slice(&k.to_le_bytes());
    Net::start(Config { key: ed25519_dalek::SigningKey::from_bytes(&key), port: 0, seg, most, addr: vec![], way: Default::default() }).unwrap()
}
fn pick(v: &mut [f64], x: f64) -> f64 { v.sort_by(|a, b| a.total_cmp(b)); v[((v.len() - 1) as f64 * x) as usize] }

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let n = |i: usize| a[i].parse::<usize>().unwrap();
    let (dir, nodes, copies, clients, links) = (std::path::PathBuf::from(&a[0]), n(3), n(4), n(5), n(6));
    let dead = a.get(7).map_or(0, |d| d.parse::<usize>().unwrap());
    let len = (65536 * copies / nodes).min(65536) as u32;
    let t = Instant::now();
    let tors = bdx_index::build::load(&[a[1].clone().into()])?;
    let whole = Arc::new(Store::open(&dir.join("whole"))?);
    let all = Seg { from: 0, len: 65536 };
    if whole.is_empty() { whole.set_seg(all)?; for t in &tors { whole.put(t.clone())?; } whole.compact(true)?; }
    // places as in 4.2: half at random, half evenly
    let from = |i: usize| if i % 2 == 0 { (i * 65536 / nodes) as u16 } else { ((i as u32).wrapping_mul(2654435761) >> 16) as u16 };
    let stores: Vec<Arc<Store>> = (0..nodes).into_par_iter().map(|i| {
        let s = Store::open(&dir.join(format!("n{i}-{nodes}-{copies}"))).unwrap();
        let seg = Seg { from: from(i), len };
        if s.is_empty() { s.set_seg(seg).unwrap(); for t in tors.iter().filter(|t| seg.has(part_of(&t.ih))) { s.put(t.clone()).unwrap(); } s.compact(true).unwrap(); }
        Arc::new(s)
    }).collect();
    println!("{} torrents, {nodes} nodes of {} parts, {:.1} MB each; ready in {:.0?}", tors.len(), len, stores[0].size() as f64 / 1e6, t.elapsed());
    drop(tors);
    let mut nets = vec![];
    let mut served = vec![];
    for (i, s) in stores.iter().enumerate() { let n = net(i as u32, s.seg(), 800); served.push(Served::start(&n, s.clone(), 0)); nets.push(n); }
    let t = Instant::now();
    let mut askers = vec![];
    for c in 0..clients {
        let n = net(1_000_000 + c as u32, Seg::default(), 800);
        let mut order: Vec<usize> = (0..nodes).collect();
        for i in 0..nodes { order.swap(i, i + rand::random::<usize>() % (nodes - i)); }
        for some in order[..links.min(nodes)].chunks(50) {
            let mut run = tokio::task::JoinSet::new();
            for i in some { let (n, to) = (n.clone(), ([127, 0, 0, 1], nets[*i].port()).into()); run.spawn(async move { n.connect_to(to).await.is_ok() }); }
            while run.join_next().await.is_some() {}
        }
        println!("client {c}: {} connections, {:.1?}", n.peers().len(), t.elapsed());
        // the whole index answers after so long, like a copy on a CDN
        let copy = a.get(8).map(|ms| { let (w, ms) = (whole.clone(), ms.parse::<u64>().unwrap()); Arc::new(move |q: Query, k: usize| { let w = w.clone(); Box::pin(async move { tokio::time::sleep(Duration::from_millis(ms)).await; let f = tokio::task::spawn_blocking(move || w.find(&q, Seg { from: 0, len: 65536 }, k)).await??; Ok((f.hits, f.more)) }) as std::pin::Pin<Box<dyn Future<Output = anyhow::Result<_>> + Send>> }) as bdx_node::ask::Whole });
        askers.push(Asker::new(n, copy));
    }
    if dead > 0 { for i in 0..nodes * dead / 100 { nets[i * 100 / dead].send_dht(([127, 0, 0, 1], 9).into(), b"x")?; nets[i * 100 / dead].serve(Arc::new(|_, _| Box::pin(std::future::pending::<Result<B, _>>()))); } println!("{dead}% of nodes are silent"); }
    let qs: Vec<Query> = std::fs::read_to_string(&a[2])?.lines().map(Query::parse).filter(|q| !q.terms.is_empty()).collect();
    const LIMIT: usize = 20;
    let (mut ms, mut part, mut bad, mut full, mut asked, mut again, mut some, mut lost, mut rows) = (vec![], vec![], 0, 0, 0, 0, 0, 0, 0);
    let answers = std::sync::Mutex::new(vec![]);
    let next = std::sync::atomic::AtomicUsize::new(0);
    let took = Instant::now();
    let work = askers.iter().map(|k| { let (qs, answers, next) = (&qs, &answers, &next); async move { loop {
        let i = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let Some(q) = qs.get(i) else { break };
        let t = Instant::now();
        let r = k.find(q, LIMIT).await;
        answers.lock().unwrap().push((i, t.elapsed().as_secs_f64() * 1000.0, r));
        tokio::time::sleep(Duration::from_millis(20)).await;
    } } });
    let mut work: Vec<_> = work.map(Box::pin).collect();
    std::future::poll_fn(|cx| { work.retain_mut(|w| w.as_mut().poll(cx).is_pending()); if work.is_empty() { std::task::Poll::Ready(()) } else { std::task::Poll::Pending } }).await;
    let took = took.elapsed();
    drop(work);
    for (i, t, r) in answers.into_inner().unwrap() {
        let want = whole.find(&qs[i], all, LIMIT)?;
        let more = whole.find(&qs[i], all, 5000)?;
        let ok: HashSet<Ih> = more.hits.iter().map(|h| h.ih).collect();
        ms.push(t);
        part.push(r.checked as f64 / 655.36);
        full += (r.checked == 65536) as usize;
        asked += r.asked;
        again += r.again;
        some += !want.hits.is_empty() as usize;
        rows += want.hits.len();
        // the same popularity row by row: equal ones may stand in another order
        let (g, w): (Vec<u32>, Vec<u32>) = (r.hits.iter().map(|h| h.peers).collect(), want.hits.iter().map(|h| h.peers).collect());
        lost += want.hits.len() - r.hits.len().min(want.hits.len());
        if g != w || !more.more && r.hits.iter().any(|h| !ok.contains(&h.ih)) { bad += 1; if bad < 4 && r.checked == 65536 { println!("DIFFERS {:?}: {g:?} against {w:?}", qs[i].terms.iter().map(|t| &t.any).collect::<Vec<_>>()); } }
    }
    let k = ms.len();
    println!("{k} queries, {some} with answers, {:.0} per second; different {bad}, rows lost {lost} of {rows}; whole circle checked {:.1}%, least {:.2}%", k as f64 / took.as_secs_f64(), full as f64 * 100.0 / k as f64, pick(&mut part, 0.0));
    println!("ms p50 {:.0} p95 {:.0} max {:.0}; asked {:.0} nodes, again {:.1}", pick(&mut ms, 0.5), pick(&mut ms, 0.95), pick(&mut ms, 1.0), asked as f64 / k as f64, again as f64 / k as f64);
    Ok(())
}
