//! How long the address of a peer lives, and whether it helps: for each torrent of a list (age, infohash, addresses) the
//! stored addresses are dialed, and apart from that the DHT is asked and its peers are dialed. Only handshakes: nothing is
//! downloaded and we are announced nowhere.
//!   peer_age LIST [torrents at once] > out.tsv     age, infohash, stored, of them answer, first s, DHT named, of them answer, first s,
//!   peers in the swarm by the trackers (asked without being announced)
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const DIAL: Duration = Duration::from_secs(5);
/// Peers of the DHT that are tried; more would only load the router.
const MOST: usize = 30;

async fn shake(mut s: Box<dyn bt::Io>, ih: [u8; 20], mse: bool) -> bool {
    if mse { match bt::mse::wrap(s, &ih, tokio::time::Instant::now() + Duration::from_secs(5)).await { Some(x) => s = x, None => return false } }
    let mut h = b"\x13BitTorrent protocol\0\0\0\0\0\x10\0\x04".to_vec();
    h.extend(ih);
    h.extend(b"-BX0001-");
    h.extend((0..12).map(|_| b'a' + rand::random::<u8>() % 26));
    let mut r = [0u8; 48];
    tokio::time::timeout(Duration::from_secs(5), async { s.write_all(&h).await?; s.read_exact(&mut r).await }).await.is_ok_and(|x| x.is_ok()) && r[0] == 19 && r[28..] == ih
}

/// Is there a client with this torrent? As the real one does: TCP and uTP, then once more with encryption.
async fn answers(utp: Arc<bt::utp::Utp>, a: SocketAddr, ih: [u8; 20]) -> bool {
    for mse in [false, true] {
        let tcp = async { match bt::peer::dial(a, None, DIAL).await { Some(s) => shake(Box::new(s), ih, mse).await, None => false } };
        let u = async { match utp.connect(a, DIAL).await { Some(s) => shake(Box::new(s), ih, mse).await, None => false } };
        tokio::pin!(tcp, u);
        let ok = tokio::select! { r = &mut tcp => r || u.await, r = &mut u => r || tcp.await };
        if ok { return true; }
    }
    false
}

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    let at_once = a.get(2).and_then(|n| n.parse().ok()).unwrap_or(10);
    let dir = std::env::temp_dir().join("bdx-peer-age");
    std::fs::create_dir_all(&dir).unwrap();
    let dht = bt::dht::Dht::start(0, Some(dir.join("nodes"))).await.unwrap();
    let utp = bt::utp::Utp::bind(0, false).await.unwrap();
    tokio::time::sleep(Duration::from_secs(15)).await;
    eprintln!("{} DHT nodes", dht.node_count());
    let list: Vec<Vec<String>> = std::fs::read_to_string(&a[1]).unwrap().lines().map(|l| l.split(' ').map(String::from).collect()).collect();
    let hashes: Vec<[u8; 20]> = list.iter().map(|p| bt::unhex(&p[1]).unwrap()).collect();
    let mut ask = tokio::task::JoinSet::new();
    for url in bt::tracker::TRACKERS {
        let hashes = hashes.clone();
        ask.spawn(async move { let mut v = vec![]; for c in hashes.chunks(bt::tracker::SCRAPE_MAX) { v.extend(bt::tracker::scrape(url, c).await.unwrap_or(vec![(0, 0); c.len()])); } v });
    }
    let mut known = vec![0; list.len()];
    while let Some(v) = ask.join_next().await { for (k, x) in known.iter_mut().zip(v.unwrap()) { *k = (*k).max(x.0 + x.1); } }
    eprintln!("the trackers know {} of {}", known.iter().filter(|k| **k > 0).count(), list.len());
    let sem = Arc::new(tokio::sync::Semaphore::new(at_once));
    let mut run = tokio::task::JoinSet::new();
    for (p, known) in list.into_iter().zip(known) {
        let (dht, utp, permit) = (dht.clone(), utp.clone(), sem.clone().acquire_owned().await.unwrap());
        run.spawn(async move {
            let ih = bt::unhex(&p[1]).unwrap();
            let stored: Vec<SocketAddr> = p[2].split(',').filter_map(|x| x.parse().ok()).collect();
            let old = async {
                let (t, mut j, mut n, mut first) = (Instant::now(), tokio::task::JoinSet::new(), 0, None);
                for x in stored.clone() { j.spawn(answers(utp.clone(), x, ih)); }
                while let Some(r) = j.join_next().await { if r.is_ok_and(|x| x) { n += 1; first.get_or_insert(t.elapsed().as_secs_f64()); } }
                (n, first)
            };
            let new = async {
                let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
                let (t, mut j, mut n, mut first, mut named) = (Instant::now(), tokio::task::JoinSet::new(), 0, None, std::collections::HashSet::new());
                let look = tokio::spawn(async move { dht.get_peers(ih, tx, Duration::from_secs(12), None).await });
                loop {
                    tokio::select! {
                        Some(x) = rx.recv() => if named.insert(x) && named.len() <= MOST { j.spawn(answers(utp.clone(), x, ih)); },
                        Some(r) = j.join_next() => if r.is_ok_and(|x| x) { n += 1; first.get_or_insert(t.elapsed().as_secs_f64()); },
                        else => break,
                    }
                }
                let _ = look.await;
                (named.len(), n, first)
            };
            // one after the other, or a peer named by both would refuse the second connection; who goes first is by chance
            let (o, d) = if rand::random() { let o = old.await; (o, new.await) } else { let d = new.await; (old.await, d) };
            let f = |x: Option<f64>| x.map_or("-".into(), |x| format!("{x:.2}"));
            println!("{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{known}", p[0], p[1], stored.len(), o.0, f(o.1), d.0, d.1, f(d.2));
            drop(permit);
        });
    }
    while run.join_next().await.is_some() {}
    std::process::exit(0);
}
