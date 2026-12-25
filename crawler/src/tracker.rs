//! Public UDP trackers (BEP 15) as a hint: one scrape packet tells which of ~70 waiting infohashes have seeders now.
//! Most of the hashes in the disk queue are dead; measured 2026-12-25, 13 % of the never tried ones have a seeder on one
//! big tracker, and those gave metadata 8 times as often as the queue as a whole.
//! peers() announces us with port 0 and takes it back at once, so nobody dials us because of it.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::oneshot;

/// hashes per scrape packet (the protocol allows ~74)
pub const BATCH: usize = 70;
const TIMEOUT: Duration = Duration::from_secs(4);
/// a connection id is good for a minute
const CID_AGE: Duration = Duration::from_secs(50);
/// requests lost in a row before the tracker is taken for gone and left alone for GONE
const LOST_MAX: u64 = 20;
const GONE: Duration = Duration::from_secs(300);

#[derive(Default)]
pub struct Stats { pub asked: AtomicU64, pub seeded: AtomicU64, pub leeched: AtomicU64, pub lost: AtomicU64, pub errors: AtomicU64, pub announces: AtomicU64, pub peers: AtomicU64 }

struct Conn { addr: Option<SocketAddr>, cid: Option<([u8; 8], Instant)>, lost: u64 }

pub struct Tracker {
    sock: UdpSocket,
    host: String,
    conn: tokio::sync::Mutex<Conn>,
    wait: Mutex<HashMap<[u8; 4], oneshot::Sender<Vec<u8>>>>,
    peer_id: [u8; 20],
    /// the name must not lead into a private network
    strict: bool,
    stop: tokio::sync::Notify,
    pub stats: Stats,
}

fn be(b: &[u8], i: usize) -> u32 { b.get(i..i + 4).map_or(0, |x| u32::from_be_bytes(x.try_into().unwrap())) }

/// (seeders, leechers) for each hash asked for
fn parse_scrape(b: &[u8], n: usize) -> Option<Vec<(u32, u32)>> {
    if be(b, 0) != 2 || b.len() < 8 + 12 * n { return None; }
    Some((0..n).map(|i| (be(b, 8 + 12 * i), be(b, 16 + 12 * i))).collect())
}

fn parse_announce(b: &[u8]) -> Option<Vec<SocketAddr>> {
    if be(b, 0) != 1 || b.len() < 20 { return None; }
    Some(b[20..].chunks_exact(6).map(|c| SocketAddr::from(([c[0], c[1], c[2], c[3]], u16::from_be_bytes([c[4], c[5]])))).collect())
}

impl Tracker {
    pub async fn start(host: String, peer_id: [u8; 20], strict: bool) -> std::io::Result<Arc<Tracker>> {
        let t = Arc::new(Tracker { sock: UdpSocket::bind("0.0.0.0:0").await?, host, conn: tokio::sync::Mutex::new(Conn { addr: None, cid: None, lost: 0 }),
            wait: Default::default(), peer_id, strict, stop: Default::default(), stats: Stats::default() });
        let u = t.clone();
        tokio::spawn(async move {
            let mut b = vec![0u8; 4096];
            loop {
                let r = tokio::select! { r = u.sock.recv_from(&mut b) => r, _ = u.stop.notified() => return };
                let Ok((n, _)) = r else { tokio::time::sleep(Duration::from_millis(100)).await; continue };
                if n < 8 { continue; }
                // the transaction id is random: a stray packet finds no one waiting
                if let Some(tx) = u.wait.lock().unwrap().remove(&b[4..8]) { let _ = tx.send(b[..n].to_vec()); }
            }
        });
        Ok(t)
    }

    /// No more answers are taken in: lets go of the socket.
    pub fn stop(&self) { self.stop.notify_one(); }

    async fn ask(&self, to: SocketAddr, head: &[u8; 8], action: u32, body: &[u8]) -> Option<Vec<u8>> {
        let tid: [u8; 4] = rand::random();
        let (tx, rx) = oneshot::channel();
        self.wait.lock().unwrap().insert(tid, tx);
        let p = [&head[..], &action.to_be_bytes(), &tid, body].concat();
        let sent = self.sock.send_to(&p, to).await.is_ok();
        let r = if sent { tokio::time::timeout(TIMEOUT, rx).await.ok().and_then(|x| x.ok()) } else { None };
        self.wait.lock().unwrap().remove(&tid);
        r
    }

    /// address and a fresh connection id; callers wait here while the tracker is gone
    async fn connect(&self) -> Option<(SocketAddr, [u8; 8])> {
        let mut c = self.conn.lock().await;
        if c.lost >= LOST_MAX { tokio::time::sleep(GONE).await; (c.addr, c.cid, c.lost) = (None, None, 0); }
        if let (Some(a), Some((id, t))) = (c.addr, c.cid) { if t.elapsed() < CID_AGE { return Some((a, id)); } }
        let a = tokio::net::lookup_host(&self.host).await.ok().and_then(|mut v| v.find(|a| a.is_ipv4() && (!self.strict || crate::public(a.ip()))));
        let r = match a { Some(a) => self.ask(a, &0x0417_2710_1980u64.to_be_bytes(), 0, &[]).await, None => None };
        match r.filter(|b| b.len() >= 16 && be(b, 0) == 0) {
            Some(b) => { let id = b[8..16].try_into().unwrap(); (c.addr, c.cid) = (a, Some((id, Instant::now()))); Some((a?, id)) }
            // no tracker, no hurry: wait longer each time
            None => { c.lost += 5; c.cid = None; self.stats.lost.fetch_add(1, Relaxed); tokio::time::sleep(Duration::from_secs(5)).await; None }
        }
    }

    async fn request(&self, action: u32, body: &[u8]) -> Option<Vec<u8>> {
        let (a, id) = self.connect().await?;
        let r = self.ask(a, &id, action, body).await;
        let mut c = self.conn.lock().await;
        if r.is_some() { c.lost = 0; } else { c.lost += 1; self.stats.lost.fetch_add(1, Relaxed); }
        r
    }

    pub async fn scrape(&self, ihs: &[[u8; 20]]) -> Option<Vec<(u32, u32)>> {
        let b = self.request(2, &ihs.concat()).await?;
        let r = parse_scrape(&b, ihs.len());
        match &r {
            Some(v) => {
                self.stats.asked.fetch_add(v.len() as u64, Relaxed);
                self.stats.seeded.fetch_add(v.iter().filter(|x| x.0 > 0).count() as u64, Relaxed);
                self.stats.leeched.fetch_add(v.iter().filter(|x| x.0 == 0 && x.1 > 0).count() as u64, Relaxed);
            }
            None => { self.stats.errors.fetch_add(1, Relaxed); }
        }
        r
    }

    fn announce(&self, ih: &[u8; 20], event: u32, want: u32) -> Vec<u8> {
        let mut v = [&ih[..], &self.peer_id].concat();
        for x in [0u64, 1 << 20, 0] { v.extend_from_slice(&x.to_be_bytes()); }
        for x in [event, 0, 0x1234, want] { v.extend_from_slice(&x.to_be_bytes()); }
        // port 0: whoever gets our address before the "stopped" can't dial it. With a real port, though closed and taken
        // back at once, 140 connections/s came in. Some trackers refuse port 0: those are of no use here
        v.extend_from_slice(&[0, 0]);
        v
    }

    pub async fn peers(&self, ih: &[u8; 20]) -> Option<Vec<SocketAddr>> {
        self.stats.announces.fetch_add(1, Relaxed);
        let b = self.request(1, &self.announce(ih, 2, 50)).await;
        // event 3: stopped
        if let Some((a, id)) = self.connect().await {
            let tid: [u8; 4] = rand::random();
            let _ = self.sock.send_to(&[&id[..], &1u32.to_be_bytes(), &tid, &self.announce(ih, 3, 0)].concat(), a).await;
        }
        let Some(mut v) = parse_announce(&b?) else { self.stats.errors.fetch_add(1, Relaxed); return None };
        // our own entry has port 0 too
        v.retain(|a| a.port() != 0 && crate::public(a.ip()));
        self.stats.peers.fetch_add(v.len() as u64, Relaxed);
        Some(v)
    }

    pub fn report(&self) -> String {
        let g = |a: &AtomicU64| a.load(Relaxed);
        let s = &self.stats;
        format!("{}: asked={} seeded={} leeched={} announces={} peers={} lost={} errors={}", self.host, g(&s.asked), g(&s.seeded), g(&s.leeched), g(&s.announces), g(&s.peers), g(&s.lost), g(&s.errors))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// a tracker of its own: knows hashes starting with 1 (seeded) and 2 (one leecher)
    async fn fake() -> (String, Arc<AtomicU64>) {
        let s = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let a = s.local_addr().unwrap().to_string();
        let stopped = Arc::new(AtomicU64::new(0));
        let st = stopped.clone();
        tokio::spawn(async move {
            let mut b = [0u8; 2048];
            loop {
                let (n, from) = s.recv_from(&mut b).await.unwrap();
                let act = be(&b, 8);
                let mut r = [&act.to_be_bytes()[..], &b[12..16]].concat();
                match act {
                    0 => r.extend_from_slice(&[7; 8]),
                    2 => for h in b[16..n].chunks_exact(20) { for x in [(h[0] == 1) as u32 * 5, 0, (h[0] == 2) as u32] { r.extend_from_slice(&x.to_be_bytes()); } },
                    _ => {
                        if be(&b, 80) == 3 { st.fetch_add(1, Relaxed); }
                        r.extend_from_slice(&[0; 12]);
                        r.extend_from_slice(&[8, 8, 8, 8, 1, 0]);
                        r.extend_from_slice(&[9, 9, 9, 9]); r.extend_from_slice(&b[96..98]);
                    }
                }
                s.send_to(&r, from).await.unwrap();
            }
        });
        (a, stopped)
    }

    #[tokio::test]
    async fn asks_a_tracker() {
        let (a, stopped) = fake().await;
        let t = Tracker::start(a, [3; 20], false).await.unwrap();
        assert_eq!(t.scrape(&[[1; 20], [2; 20], [0; 20]]).await, Some(vec![(5, 0), (0, 1), (0, 0)]));
        // our own address (port 0) is left out
        assert_eq!(t.peers(&[1; 20]).await, Some(vec!["8.8.8.8:256".parse().unwrap()]));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(stopped.load(Relaxed), 1);
    }
}
