//! UDP tracker announce (BEP 15): peers and swarm counts.

use crate::dht::compact_peer;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::net::UdpSocket;

pub const TRACKERS: &[&str] = &["udp://tracker.opentrackr.org:1337/announce", "udp://open.stealth.si:80/announce",
    "udp://tracker.torrent.eu.org:451/announce", "udp://exodus.desync.com:6969/announce",
    "udp://open.demonii.com:1337/announce", "udp://explodie.org:6969/announce", "udp://tracker.dler.org:6969/announce",
    "udp://tracker.qu.ax:6969/announce"];

pub struct Announce {
    pub seeders: u32,
    pub leechers: u32,
    pub peers: Vec<SocketAddr>,
}

async fn rt(s: &UdpSocket, req: &[u8], tid: u32, min: usize, wait: Duration) -> Option<Vec<u8>> {
    let mut buf = vec![0u8; 8192];
    for _ in 0..2 {
        s.send(req).await.ok()?;
        if let Ok(Ok(n)) = tokio::time::timeout(wait, s.recv(&mut buf)).await {
            if n >= min && buf[4..8] == tid.to_be_bytes() { return Some(buf[..n].to_vec()); }
        }
    }
    None
}

/// One announce ("started"); None if the tracker does not answer.
pub async fn announce(url: &str, ih: &[u8; 20], peer_id: &[u8; 20], port: u16) -> Option<Announce> {
    let host = url.strip_prefix("udp://")?.split('/').next()?;
    let addr = tokio::time::timeout(Duration::from_secs(3), tokio::net::lookup_host(host)).await.ok()?.ok()?.find(|a| a.is_ipv4())?;
    let s = UdpSocket::bind("0.0.0.0:0").await.ok()?;
    s.connect(addr).await.ok()?;
    let wait = Duration::from_millis(2500);
    let tid: u32 = rand::random();
    let mut c = 0x41727101980u64.to_be_bytes().to_vec();
    c.extend_from_slice(&0u32.to_be_bytes());
    c.extend_from_slice(&tid.to_be_bytes());
    let r = rt(&s, &c, tid, 16, wait).await?;
    if r[..4] != 0u32.to_be_bytes() { return None; }
    let conn = &r[8..16];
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
