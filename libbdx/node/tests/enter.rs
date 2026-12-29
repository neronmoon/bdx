//! Nodes that know nobody find each other through the DHT, here one small DHT node on this computer.
use bdx_index::bencode::B;
use bdx_node::node::*;
use bdx_node::store::*;
use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::time::Duration;

async fn dht() -> SocketAddr {
    let s = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let at = s.local_addr().unwrap();
    tokio::spawn(async move {
        let mut b = [0; 2000];
        let mut who: HashMap<Vec<u8>, Vec<SocketAddrV4>> = HashMap::new();
        loop {
            let (n, from) = s.recv_from(&mut b).await.unwrap();
            let Ok(m) = B::decode(&b[..n]) else { continue };
            let (Some(q), Some(a), Some(t)) = (m.get("q").and_then(|q| q.bytes()), m.get("a"), m.get("t")) else { continue };
            let mut r = B::dict([("id", B::str([7u8; 20])), ("nodes", B::str(b"")), ("token", B::str(b"x"))]);
            if let Some(k) = a.get("info_hash").and_then(|k| k.bytes()) {
                let l = who.entry(k.to_vec()).or_default();
                if q == b"announce_peer" { let SocketAddr::V4(f) = from else { continue }; assert_eq!(a.get("implied_port").and_then(|i| i.int()), Some(1)); if !l.contains(&f) { l.push(f); } }
                r.set("values", B::List(l.iter().map(|a| B::Bytes([&a.ip().octets()[..], &a.port().to_be_bytes()].concat())).collect()));
            }
            let _ = s.send_to(&B::dict([("r", r), ("t", t.clone()), ("y", B::str("r"))]).encode(), from).await;
        }
    });
    at
}

#[tokio::test(flavor = "multi_thread")]
async fn from_nothing() {
    let d = std::env::temp_dir().join(format!("bdx-enter-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    let at = dht().await;
    let begin = |k: u32| {
        let mut o = Options::new(&d.join(k.to_string()));
        o.routers = vec![at.to_string()];
        o.open = false;
        o.rules.every = Duration::from_secs(1);
        o.rules.alone = Duration::from_secs(if k == 0 { 0 } else { 60 });
        // few nodes: each may keep everything
        o.rules.limit = 1 << 40;
        o.rules.ip = Some(Ipv4Addr::new(11, k as u8, 3, 4).into());
        Node::start(o).unwrap()
    };
    let mut ns = vec![begin(0)];
    while ns[0].store.seg().len < 65536 { tokio::time::sleep(Duration::from_millis(100)).await; }
    for i in 0..500u32 {
        let mut ih = [0; 20];
        ih[..4].copy_from_slice(&i.wrapping_mul(2654435761).to_be_bytes());
        ns[0].store.put(tor(ih, &format!("Some film {i}"), 1 << 20, &[(format!("film {i}.mkv"), 5_000_000 + i as u64)], i % 100, 1_700_000_000).unwrap()).unwrap();
    }
    for k in 1..6 { ns.push(begin(k)); }
    // each knows all others and has every record of its segment
    let all: Vec<Ih> = (0..500u32).map(|i| { let mut ih = [0; 20]; ih[..4].copy_from_slice(&i.wrapping_mul(2654435761).to_be_bytes()); ih }).collect();
    let full = |ns: &[std::sync::Arc<Node>]| ns.iter().all(|n| { let s = n.store.seg(); s.len > 0 && n.net.peers().len() == 5 && all.iter().all(|ih| !s.has(part_of(ih)) || n.store.has(ih).is_some()) });
    for _ in 0..600 { if full(&ns) { break; } tokio::time::sleep(Duration::from_millis(100)).await; }
    assert!(full(&ns), "{:?}", ns.iter().map(|n| (n.store.len(), n.net.peers().len(), n.store.seg())).collect::<Vec<_>>());
    let r = ns[5].find("film 77", 10).await;
    assert_eq!((r.checked, r.hits.iter().filter(|h| h.name == "Some film 77").count()), (65536, 1));
    // a restart keeps the key and remembers the others
    let (id, seg) = (ns[5].net.id, ns[5].store.seg());
    ns.pop().unwrap().stop();
    let n = begin(5);
    assert_eq!((n.net.id, n.store.seg().from), (id, seg.from));
    assert!(n.store.len() > 0);
    assert!(n.keep.known() > 0);
    for n in &ns { n.stop(); }
    n.stop();
    let _ = std::fs::remove_dir_all(&d);
}
