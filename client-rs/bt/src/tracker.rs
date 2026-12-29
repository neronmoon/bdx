//! UDP tracker announce (BEP 15): peers and swarm counts.

use crate::dht::compact_peer;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::UdpSocket;

pub const TRACKERS: &[&str] = &["udp://tracker.opentrackr.org:1337/announce", "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce", "udp://exodus.desync.com:6969/announce",
    "udp://open.demonii.com:1337/announce", "udp://explodie.org:6969/announce", "udp://tracker.dler.org:6969/announce",
    "udp://tracker.qu.ax:6969/announce", "udp://tracker.wildkat.net:6969/announce", "udp://tracker-udp.gbitt.info:80/announce",
    "udp://tracker2.dler.org:80/announce", "udp://open.tracker.cl:1337/announce", "udp://tracker.filemail.com:6969/announce",
    "udp://tracker.corpscorp.online:80/announce"];

pub struct Announce {
    pub seeders: u32,
    pub leechers: u32,
    pub peers: Vec<SocketAddr>,
}

async fn rt(s: &UdpSocket, req: &[u8], tid: u32, min: usize, wait: Duration) -> Option<Vec<u8>> {
    let mut buf = vec![0u8; 8192];
    // a lost packet is the usual reason for silence: ask again soon, then be patient
    for part in [3, 2, 1] {
        s.send(req).await.ok()?;
        if let Ok(Ok(n)) = tokio::time::timeout(wait / part, s.recv(&mut buf)).await {
            if n >= min && buf[4..8] == tid.to_be_bytes() { return Some(buf[..n].to_vec()); }
        }
    }
    None
}

/// The address of a tracker. Remembered, with one question at a time: the system answers on a thread of its own per question, a
/// dead name takes it for seconds, and hundreds of torrents asking about the same names left no threads for anything else.
async fn resolve(host: &str) -> Option<SocketAddr> {
    type Known = std::sync::Arc<tokio::sync::Mutex<Option<(std::time::Instant, Option<SocketAddr>)>>>;
    static KNOWN: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, Known>>> = std::sync::LazyLock::new(Default::default);
    let k = KNOWN.lock().unwrap().entry(host.to_string()).or_default().clone();
    let mut k = k.lock().await;
    if let Some((t, a)) = &*k { if t.elapsed() < Duration::from_secs(if a.is_some() { 1800 } else { 60 }) { return *a; } }
    let a = tokio::time::timeout(Duration::from_secs(3), tokio::net::lookup_host(host)).await.ok().and_then(|r| r.ok()).and_then(|mut r| r.find(|a| a.is_ipv4()));
    *k = Some((std::time::Instant::now(), a));
    a
}

/// Socket and connection id for the requests to one tracker.
async fn connect(url: &str, wait: Duration) -> Option<(UdpSocket, [u8; 8])> {
    let host = url.strip_prefix("udp://")?.split('/').next()?;
    let addr = resolve(host).await?;
    let s = UdpSocket::bind("0.0.0.0:0").await.ok()?;
    s.connect(addr).await.ok()?;
    let tid: u32 = rand::random();
    let mut c = 0x41727101980u64.to_be_bytes().to_vec();
    c.extend_from_slice(&0u32.to_be_bytes());
    c.extend_from_slice(&tid.to_be_bytes());
    let r = rt(&s, &c, tid, 16, wait).await?;
    if r[..4] != 0u32.to_be_bytes() { return None; }
    Some((s, r[8..16].try_into().ok()?))
}

/// Most torrents one scrape can ask about.
pub const SCRAPE_MAX: usize = 70;

/// Seeders and leechers of up to SCRAPE_MAX torrents, in their order; we are not announced. None if the tracker does not answer.
pub async fn scrape(url: &str, hashes: &[[u8; 20]]) -> Option<Vec<(u32, u32)>> {
    let wait = Duration::from_millis(1500);
    let (s, conn) = connect(url, wait).await?;
    let hashes = &hashes[..hashes.len().min(SCRAPE_MAX)];
    let tid: u32 = rand::random();
    let mut a = conn.to_vec();
    a.extend_from_slice(&2u32.to_be_bytes());
    a.extend_from_slice(&tid.to_be_bytes());
    for h in hashes { a.extend_from_slice(h); }
    let r = rt(&s, &a, tid, 8 + 12 * hashes.len(), wait).await?;
    if r[..4] != 2u32.to_be_bytes() { return None; }
    let n = |b: &[u8]| u32::from_be_bytes([b[0], b[1], b[2], b[3]]);
    Some(r[8..].chunks_exact(12).take(hashes.len()).map(|c| (n(c), n(&c[8..]))).collect())
}

/// One announce ("started"); None if the tracker does not answer.
pub async fn announce(url: &str, ih: &[u8; 20], peer_id: &[u8; 20], port: u16) -> Option<Announce> {
    let wait = Duration::from_millis(2500);
    let (s, conn) = connect(url, wait).await?;
    let tid: u32 = rand::random();
    let mut a = conn.to_vec();
    a.extend_from_slice(&1u32.to_be_bytes());
    a.extend_from_slice(&tid.to_be_bytes());
    a.extend_from_slice(ih);
    a.extend_from_slice(peer_id);
    a.extend_from_slice(&0u64.to_be_bytes()); // downloaded
    a.extend_from_slice(&(1u64 << 30).to_be_bytes()); // left
    a.extend_from_slice(&0u64.to_be_bytes()); // uploaded
    a.extend_from_slice(&2u32.to_be_bytes()); // started
    a.extend_from_slice(&0u32.to_be_bytes()); // ip
    a.extend_from_slice(&rand::random::<u32>().to_be_bytes()); // key
    a.extend_from_slice(&200i32.to_be_bytes()); // num_want
    a.extend_from_slice(&port.to_be_bytes());
    let r = rt(&s, &a, tid, 20, wait).await?;
    if r[..4] != 1u32.to_be_bytes() { return None; }
    let leechers = u32::from_be_bytes(r[12..16].try_into().ok()?);
    let seeders = u32::from_be_bytes(r[16..20].try_into().ok()?);
    let peers = r[20..].chunks_exact(6).filter_map(compact_peer).collect();
    Some(Announce { seeders, leechers, peers })
}
