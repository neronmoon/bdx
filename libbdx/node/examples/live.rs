//! A network that lives: nodes come, take places, fetch their parts from each other, disappear, come back, are split in two.
//!   live DUMP NODES [torrents]
use bdx_net::{Config, Net, Seg};
use bdx_node::{keep::*, place, serve::Served, store::*};
use rayon::prelude::*;
use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

struct Node { net: Arc<Net>, store: Arc<Store>, keep: Arc<Keeper>, _s: Arc<Served>, k: u32 }

fn rules(k: u32) -> Rules {
    // a day is 40 seconds; every node lives in a network of its own
    Rules { limit: 1 << 40, links: 60, every: Duration::from_secs(2), day: Duration::from_secs(40), calm: Duration::from_secs(3), ip: Some(std::net::Ipv4Addr::from(0x0b00_0000 + k * 7919 * 13).into()), alone: Duration::ZERO }
}
fn start(dir: &PathBuf, k: u32, first: &[u16]) -> Node {
    let mut key = [9u8; 32];
    key[..4].copy_from_slice(&k.to_le_bytes());
    key[31] = k as u8;
    let store = Arc::new(Store::open(&dir.join(format!("l{k}"))).unwrap());
    let net = Net::start(Config { key: ed25519_dalek::SigningKey::from_bytes(&key), port: 0, seg: store.seg(), most: 800, addr: vec![], way: Default::default() }).unwrap();
    let s = Served::start(&net, store.clone(), 0);
    let keep = Keeper::start(net.clone(), store.clone(), rules(k), first.iter().map(|p| ([127, 0, 0, 1], *p).into()).collect());
    Node { net, store, keep, _s: s, k }
}

/// How the network stands: copies, torrents that nobody has, holders of one part that disagree.
fn state(ns: &[Node], want: &BTreeMap<Ih, Sum>) -> (u16, f64, usize, usize, usize) {
    let c = place::copies(&ns.iter().map(|n| (n.store.seg(), [1, 0, 0, (n.k >> 24) as u8, (n.k >> 16) as u8, (n.k >> 8) as u8, n.k as u8])).collect::<Vec<_>>());
    let lost: usize = want.par_iter().filter(|(ih, _)| !ns.iter().any(|n| n.store.has(ih).is_some())).count();
    // records that a holder of the part lacks
    let lack: usize = ns.par_iter().map(|n| { let seg = n.store.seg(); want.iter().filter(|(ih, _)| seg.has(part_of(ih)) && n.store.has(ih).is_none()).count() }).sum();
    let wrong = ns.par_iter().map(|n| want.iter().filter(|(ih, s)| n.store.has(ih).is_some_and(|x| x != **s)).count()).sum();
    (*c.iter().min().unwrap(), c.iter().map(|x| *x as f64).sum::<f64>() / 65536.0, lost, lack, wrong)
}

async fn until(what: &str, ns: &[Node], want: &BTreeMap<Ih, Sum>, most: u64, copies: u16) -> bool {
    let t = Instant::now();
    loop {
        let s = tokio::task::block_in_place(|| state(ns, want));
        let raw: usize = ns.iter().map(|n| n.keep.raw()).sum();
        let ok = s.0 >= copies && s.2 == 0 && s.3 == 0 && s.4 == 0;
        if ok || t.elapsed().as_secs() > most {
            let len: Vec<u32> = ns.iter().map(|n| n.store.seg().len).collect();
            println!("{} {what}: {:.0} s; copies least {} mean {:.1}; nobody has {}, holders lack {}, wrong {}; parts to fetch {raw}; segments {}..{}; links {:.0}", if ok { "PASS" } else { "FAIL" }, t.elapsed().as_secs_f64(), s.0, s.1, s.2, s.3, s.4,
                len.iter().min().unwrap(), len.iter().max().unwrap(), ns.iter().map(|n| n.net.peers().len()).sum::<usize>() as f64 / ns.len() as f64);
            return ok;
        }
        tokio::time::sleep(Duration::from_millis(1000)).await;
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let nodes: u32 = a[1].parse()?;
    let dir = std::env::temp_dir().join(format!("bdx-live-{}", std::process::id()));
    let mut tors = bdx_index::build::load(&[a[0].clone().into()])?;
    // small torrents: the question is who has what, not how large it is
    tors.retain(|t| t.body().len() < 20_000);
    tors.truncate(a.get(2).map_or(20_000, |n| n.parse().unwrap()));
    let split = tors.split_off(tors.len() * 19 / 20);
    let late = tors.split_off(tors.len() * 9 / 10);
    let mut want: BTreeMap<Ih, Sum> = tors.iter().map(|t| (t.ih, sum(t))).collect();
    let mut good = true;

    // growth: one node has everything, the others come one after another
    let mut ns = vec![start(&dir, 0, &[])];
    ns[0].keep.stop();
    { let s = &ns[0].store; s.set_seg(Seg { from: 0, len: 65536 })?; for t in &tors { s.put(t.clone())?; } s.compact(true)?; }
    ns = vec![start(&dir, 0, &[])];
    let p0 = ns[0].net.port();
    for k in 1..nodes { ns.push(start(&dir, k, &[p0])); if k % 10 == 0 { tokio::time::sleep(Duration::from_millis(300)).await; } }
    // without the first one: the others must have it all
    good &= until("growth", &ns, &want, 240, 5).await;
    let port = |ns: &[Node], i: usize| ns[i % ns.len()].net.port();
    let (p1, p2) = (port(&ns, 5), port(&ns, 9));
    let first = ns.remove(0);
    first.keep.stop();
    drop(first);
    good &= until("the first one left", &ns, &want, 120, 4).await;

    // wave: a third is switched off at once, killed as they are
    let gone: Vec<Node> = { let mut g = vec![]; let mut i = 0; ns.retain_mut(|_| true); let mut left = vec![]; for n in ns { if i % 3 == 2 { g.push(n) } else { left.push(n) } i += 1; } ns = left; g };
    let ids: Vec<u32> = gone.iter().map(|n| n.k).collect();
    for n in &gone { n.keep.stop(); }
    drop(gone);
    let s = state(&ns, &want);
    println!("     a third is off: copies least {}, nobody has {}", s.0, s.2);
    // new torrents while they are away
    for (i, t) in late.iter().enumerate() { want.insert(t.ih, sum(t)); let mut n = 0; for x in ns.iter().cycle().skip(i % ns.len()).take(ns.len()) { if x.store.put(t.clone())? == Put::New { n += 1; if n == 2 { break; } } } if n == 0 { want.remove(&t.ih); } }
    good &= until("new torrents, a third is off", &ns, &want, 240, 3).await;
    for k in &ids { ns.push(start(&dir, *k, &[p1, p2])); }
    good &= until("they are back", &ns, &want, 240, 4).await;

    // churn: every two seconds one is killed and another comes back
    let t = Instant::now();
    let mut off: Vec<u32> = vec![];
    while t.elapsed().as_secs() < 60 {
        let i = rand::random::<usize>() % ns.len();
        let n = ns.swap_remove(i);
        off.push(n.k);
        n.keep.stop();
        drop(n);
        if off.len() > nodes as usize / 5 { let k = off.remove(0); let p = [port(&ns, 1), port(&ns, 2), port(&ns, 3)]; ns.push(start(&dir, k, &p)); }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    good &= until("churn", &ns, &want, 240, 3).await;
    // split: two halves that do not know of each other, new torrents in both, then one connection between them
    for n in &ns { n.keep.stop(); }
    let ks: Vec<u32> = ns.iter().map(|n| n.k).collect();
    drop(ns);
    let mut ns: Vec<Node> = vec![];
    let (mut pa, mut pb) = (vec![], vec![]);
    for (i, k) in ks.iter().enumerate() {
        let p = if i % 2 == 0 { &mut pa } else { &mut pb };
        let n = start(&dir, *k, p);
        if p.len() < 3 { p.push(n.net.port()); }
        ns.push(n);
    }
    tokio::time::sleep(Duration::from_secs(5)).await;
    for (i, t) in split.iter().enumerate() {
        // each torrent comes to one half only
        for n in ns.iter().skip(i % 2).step_by(2) { if n.store.put(t.clone())? == Put::New { want.insert(t.ih, sum(t)); break; } }
    }
    tokio::time::sleep(Duration::from_secs(15)).await;
    let s = state(&ns, &want);
    println!("     split in two: holders lack {}", s.3);
    ns[0].keep.add(([127, 0, 0, 1], pb[0]).into());
    let there = ([127, 0, 0, 1], pb[0]).into();
    ns[0].net.connect_to(there).await?;
    good &= until("together again", &ns, &want, 240, 3).await;
    println!("{}; {} records fetched", if good { "PASS" } else { "FAIL" }, ns.iter().map(|n| n.keep.fetched.load(std::sync::atomic::Ordering::Relaxed)).sum::<u64>());
    for n in &ns { n.keep.stop(); }
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
