//! Trap: we announce ourselves in the DHT as a peer of the infohashes we looked up, so peers that
//! download them dial us. An incoming connection passes the peer's NAT (they opened it), so peers
//! we can't reach still give us metadata. Incoming streams (TCP on both families, uTP in listen
//! mode) are plain or MSE; MSE names the infohash only by HASH('req2', ih), so we keep that map for
//! everything announced. After the handshakes the usual ut_metadata session runs.

use crate::meta::{self, Io, Opts};
use crate::mse::{self, Prefixed};
use sha1::{Digest, Sha1};
use std::collections::{HashMap, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, Semaphore};
use tokio::time::Instant;

#[derive(Default)]
pub struct TrapStats {
    pub announced: AtomicU64,
    pub in_tcp: AtomicU64,
    pub in_utp: AtomicU64,
    pub in_v6: AtomicU64,
    pub in_mse: AtomicU64,
    pub in_plain: AtomicU64,
    pub in_unknown_ih: AtomicU64,
    pub in_hs: AtomicU64,
    pub in_dup: AtomicU64,
    pub in_ok: AtomicU64,
    pub in_busy: AtomicU64,
    pub in_spam: AtomicU64,
}

impl TrapStats {
    pub fn json(&self) -> serde_json::Value {
        let g = |a: &AtomicU64| a.load(Relaxed);
        serde_json::json!({"announced": g(&self.announced), "in_tcp": g(&self.in_tcp), "in_utp": g(&self.in_utp),
            "in_v6": g(&self.in_v6), "in_mse": g(&self.in_mse), "in_plain": g(&self.in_plain),
            "in_unknown_ih": g(&self.in_unknown_ih), "in_hs": g(&self.in_hs), "in_dup": g(&self.in_dup),
            "in_ok": g(&self.in_ok), "in_busy": g(&self.in_busy), "in_spam": g(&self.in_spam)})
    }
}

pub struct Trap {
    pub port: u16,
    /// HASH('req2', ih) -> ih, for every infohash we announced (oldest evicted past cap)
    req2: Mutex<(HashMap<[u8; 20], [u8; 20]>, VecDeque<[u8; 20]>)>,
    cap: usize,
    /// no IPv4 listener: announced in the IPv6 DHT only
    pub v6_only: bool,
    pub stats: TrapStats,
}

fn req2(ih: &[u8; 20]) -> [u8; 20] {
    let mut s = Sha1::new();
    s.update(b"req2");
    s.update(ih);
    s.finalize().into()
}

impl Trap {
    pub fn new(port: u16, cap: usize, v6_only: bool) -> Arc<Trap> {
        Arc::new(Trap { port, req2: Mutex::new((HashMap::new(), VecDeque::new())), cap, v6_only, stats: TrapStats::default() })
    }

    /// Registers an infohash we are about to announce.
    pub fn add(&self, ih: [u8; 20]) {
        let k = req2(&ih);
        let mut g = self.req2.lock().unwrap();
        if g.0.insert(k, ih).is_some() { return; }
        self.stats.announced.fetch_add(1, Relaxed);
        g.1.push_back(k);
        while g.1.len() > self.cap {
            if let Some(old) = g.1.pop_front() { g.0.remove(&old); }
        }
    }

    fn lookup(&self, r2: &[u8; 20]) -> Option<[u8; 20]> { self.req2.lock().unwrap().0.get(r2).copied() }
}

/// One incoming connection: handshakes (plain or MSE), then metadata. Returns (ih, info dict).
pub async fn serve(trap: Arc<Trap>, mut s: Box<dyn Io>, peer_id: [u8; 20], opts: &Opts,
                   is_done: impl Fn(&[u8; 20]) -> bool) -> Option<([u8; 20], Vec<u8>)> {
    let st = &trap.stats;
    let deadline = Instant::now() + Duration::from_secs(12);
    let mut first = vec![0u8; 20];
    tokio::time::timeout_at(deadline, s.read_exact(&mut first)).await.ok()?.ok()?;
    let (mut s, mse_ih): (Box<dyn Io>, Option<[u8; 20]>) = if first[0] == 19 && &first[1..20] == b"BitTorrent protocol" {
        st.in_plain.fetch_add(1, Relaxed);
        (Box::new(Prefixed::new(first, s)), None)
    } else {
        let t = trap.clone();
        let Some((e, ih)) = mse::accept(s, first, move |r| t.lookup(r), deadline).await else {
            st.in_unknown_ih.fetch_add(1, Relaxed);
            return None;
        };
        st.in_mse.fetch_add(1, Relaxed);
        (e, Some(ih))
    };
    // their BitTorrent handshake comes first on an incoming connection
    let mut hs = [0u8; 68];
    tokio::time::timeout_at(deadline, s.read_exact(&mut hs)).await.ok()?.ok()?;
    if hs[0] != 19 || &hs[1..20] != b"BitTorrent protocol" { return None; }
    let ih: [u8; 20] = hs[28..48].try_into().unwrap();
    if mse_ih.is_some_and(|m| m != ih) { return None; }
    st.in_hs.fetch_add(1, Relaxed);
    if is_done(&ih) { st.in_dup.fetch_add(1, Relaxed); return None; }
    let reserved: [u8; 8] = hs[20..28].try_into().unwrap();
    let mut ours = vec![19u8];
    ours.extend_from_slice(b"BitTorrent protocol");
    ours.extend_from_slice(&[0, 0, 0, 0, 0, 0x10, 0, 0]);
    ours.extend_from_slice(&ih);
    ours.extend_from_slice(&peer_id);
    tokio::time::timeout_at(deadline, s.write_all(&ours)).await.ok()?.ok()?;
    let g = meta::session_after(s, ih, reserved, deadline, opts, None).await;
    let info = g.info?;
    st.in_ok.fetch_add(1, Relaxed);
    Some((ih, info))
}

/// Connections per IP per 10-minute window without a single success before the IP is cut.
const SPAM_CONNS: u32 = 20;

/// Accepts on TCP (IPv4, and IPv6 if v6) and on the uTP socket in listen mode; every connection
/// goes through serve() and successes are sent to `found`. At most `conc` connections at once.
pub async fn run(trap: Arc<Trap>, utp: Option<Arc<crate::utp::Utp>>, v6: bool, conc: usize, peer_id: [u8; 20],
                 opts: Arc<Opts>, is_done: Arc<dyn Fn(&[u8; 20]) -> bool + Send + Sync>,
                 found: mpsc::UnboundedSender<([u8; 20], Vec<u8>)>) {
    let sem = Arc::new(Semaphore::new(conc));
    // per-IP (connections, successes) in the current window: an IP that keeps dialing us without
    // ever handing over metadata (other crawlers, leechers) is cut at accept, before any work
    let per_ip: Arc<Mutex<HashMap<IpAddr, (u32, u32)>>> = Arc::new(Mutex::new(HashMap::new()));
    let mut window = Instant::now();
    let (tx, mut rx) = mpsc::channel::<(SocketAddr, Box<dyn Io>, bool)>(64);
    let mut binds = if trap.v6_only { vec![] } else { vec![SocketAddr::from(([0, 0, 0, 0], trap.port))] };
    if v6 { binds.push(SocketAddr::from(([0u16; 8], trap.port))); }
    for b in binds {
        let sock = if b.is_ipv6() { tokio::net::TcpSocket::new_v6() } else { tokio::net::TcpSocket::new_v4() };
        let Ok(sock) = sock else { continue };
        if b.is_ipv6() { let _ = socket2::SockRef::from(&sock).set_only_v6(true); }
        let _ = sock.set_reuseaddr(true);
        if let Err(e) = sock.bind(b) { eprintln!("trap: bind tcp {b}: {e}"); continue; }
        let Ok(l): std::io::Result<TcpListener> = sock.listen(1024) else { continue };
        let tx = tx.clone();
        tokio::spawn(async move {
            loop {
                let Ok((c, from)) = l.accept().await else { continue };
                let _ = c.set_nodelay(true);
                if tx.send((crate::unmap(from), Box::new(c), false)).await.is_err() { break; }
            }
        });
    }
    if let Some(u) = utp {
        let (utx, mut urx) = mpsc::channel(256);
        u.listen(utx);
        let tx = tx.clone();
        tokio::spawn(async move {
            while let Some((from, s)) = urx.recv().await {
                if tx.send((from, Box::new(s), true)).await.is_err() { break; }
            }
        });
    }
    drop(tx);
    while let Some((from, s, is_utp)) = rx.recv().await {
        let st = &trap.stats;
        if is_utp { st.in_utp.fetch_add(1, Relaxed); } else { st.in_tcp.fetch_add(1, Relaxed); }
        if from.is_ipv6() { st.in_v6.fetch_add(1, Relaxed); }
        if window.elapsed() > Duration::from_secs(600) { per_ip.lock().unwrap().clear(); window = Instant::now(); }
        {
            let mut m = per_ip.lock().unwrap();
            if m.len() > 500_000 { m.clear(); }
            let e = m.entry(from.ip()).or_insert((0, 0));
            e.0 += 1;
            if e.0 > SPAM_CONNS && e.1 == 0 { st.in_spam.fetch_add(1, Relaxed); continue; }
        }
        let Ok(permit) = sem.clone().try_acquire_owned() else { st.in_busy.fetch_add(1, Relaxed); continue };
        let (trap, opts, is_done, found, per_ip) = (trap.clone(), opts.clone(), is_done.clone(), found.clone(), per_ip.clone());
        tokio::spawn(async move {
            let _p = permit;
            if let Some(r) = serve(trap, s, peer_id, &opts, |ih| is_done(ih)).await {
                if let Some(e) = per_ip.lock().unwrap().get_mut(&from.ip()) { e.1 += 1; }
                let _ = found.send(r);
            }
        });
    }
}
