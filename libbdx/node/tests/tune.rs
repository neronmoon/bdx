//! What the user changes while the node works: upload, rest, space.
use bdx_node::node::*;
use bdx_node::store::*;
use std::net::Ipv4Addr;
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, Instant};

async fn until(what: &str, secs: u64, mut f: impl FnMut() -> bool) -> f64 {
    let t = Instant::now();
    while !f() { assert!(t.elapsed().as_secs() < secs, "not in time: {what}"); tokio::time::sleep(Duration::from_millis(50)).await; }
    eprintln!("{what}: {:?}", t.elapsed());
    t.elapsed().as_secs_f64()
}

#[tokio::test(flavor = "multi_thread")]
async fn while_it_works() {
    let d = std::env::temp_dir().join(format!("bdx-tune-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    let begin = |k: u8, join: Option<u16>| {
        let mut o = Options::new(&d.join(k.to_string()));
        (o.dht, o.open) = (false, false);
        o.rules.every = Duration::from_secs(1);
        o.rules.alone = Duration::from_secs(if k == 0 { 0 } else { 60 });
        o.rules.limit = 1 << 40;
        o.rules.ip = Some(Ipv4Addr::new(11, k, 3, 4).into());
        o.join = join.map(|p| (Ipv4Addr::LOCALHOST, p).into()).into_iter().collect();
        Node::start(o).unwrap()
    };
    let a = begin(0, None);
    until("the first keeps the whole circle", 60, || a.store.seg().len == 65536).await;
    // ~2 MB that do not compress
    let put = |n: &Arc<Node>, i: u32| {
        let mut ih = [0; 20];
        ih[..4].copy_from_slice(&i.wrapping_mul(2654435761).to_be_bytes());
        let files: Vec<(String, u64)> = (0..20).map(|_| (format!("{:032x}{:032x}{:032x}.mkv", rand::random::<u128>(), rand::random::<u128>(), rand::random::<u128>()), 5_000_000)).collect();
        n.store.put(tor(ih, &format!("Film {i}"), 1 << 20, &files, 5, 1_700_000_000).unwrap()).unwrap();
    };
    for i in 0..1000 { put(&a, i); }
    a.served.meter.all.store(true, Relaxed);
    a.served.meter.rate.store(200_000, Relaxed);
    let b = begin(1, Some(a.net.port()));
    until("the second has a part of it", 60, || b.store.len() > 0).await;
    // a search does not wait for what is being fetched
    let t = Instant::now();
    assert!(!b.find("film 77", 10).await.hits.is_empty());
    assert!(t.elapsed() < Duration::from_millis(1500), "a search took {:?}", t.elapsed());
    let slow = until("everything at 200 KB/s", 90, || b.store.len() == 1000).await;
    assert!(slow > 4.0, "faster than allowed: {slow}");

    // at rest nothing new is fetched
    b.keep.rest.store(true, Relaxed);
    a.served.meter.rate.store(0, Relaxed);
    tokio::time::sleep(Duration::from_secs(2)).await;
    for i in 1000..1100 { put(&a, i); }
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(b.store.len(), 1000);
    b.keep.rest.store(false, Relaxed);
    until("and then it is", 30, || b.store.len() == 1100).await;

    // no space any more: nothing is kept, others still answer
    b.keep.limit.store(0, Relaxed);
    until("everything is given up", 30, || b.store.seg().len == 0 && b.store.len() == 0).await;
    until("the other knows it", 10, || a.net.peers().iter().all(|p| p.card().seg.len == 0)).await;
    assert!(!b.find("film 1077", 10).await.hits.is_empty());
    b.keep.limit.store(1 << 40, Relaxed);
    until("and taken again", 60, || b.store.len() == 1100).await;
    a.stop();
    b.stop();
    let _ = std::fs::remove_dir_all(&d);
}
