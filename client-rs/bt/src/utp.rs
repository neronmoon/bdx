//! Minimal uTP (BEP 29), from crawler/src/utp.rs, over one shared UDP socket per address family: active connect,
//! passive accept from an expected address (BEP 55 holepunch), and listen mode for any SYN. Each connection is exposed as a tokio DuplexStream.
//! No congestion control on our side: we only send handshakes and small requests; the peer's
//! LEDBAT gets our timestamps and acks for every data packet.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

const DATA: u8 = 0;
const FIN: u8 = 1;
const STATE: u8 = 2;
const RESET: u8 = 3;
const SYN: u8 = 4;
const WND: u32 = 4 << 20;
const MAX_PAYLOAD: usize = 1200;

#[derive(Default)]
pub struct UtpStats {
    pub syn: AtomicU64,
    pub connected: AtomicU64,
    pub accepted: AtomicU64,
    /// unsolicited SYNs accepted in listen mode (peers dialing us)
    pub inbound: AtomicU64,
    /// NAT-opening packets sent (knock) and answers to them
    pub knocks: AtomicU64,
    pub knock_replies: AtomicU64,
}

pub struct Utp {
    sock4: UdpSocket,
    sock6: Option<UdpSocket>,
    conns: Mutex<HashMap<(SocketAddr, u16), mpsc::Sender<Vec<u8>>>>,
    listens: Mutex<HashMap<SocketAddr, oneshot::Sender<(u16, u16)>>>,
    /// listen mode: unsolicited SYNs become connections handed to this channel
    incoming: Mutex<Option<mpsc::Sender<(SocketAddr, DuplexStream)>>>,
    /// knocked addresses (connection id used) and who hears about answers
    knocked: Mutex<HashMap<SocketAddr, (u16, std::time::Instant)>>,
    on_reply: Mutex<Option<mpsc::UnboundedSender<SocketAddr>>>,
    t0: std::time::Instant,
    pub stats: UtpStats,
}

struct Hdr { typ: u8, conn_id: u16, ts: u32, seq: u16, ack: u16, off: usize }

fn parse(b: &[u8]) -> Option<Hdr> {
    if b.len() < 20 || b[0] & 0x0f != 1 { return None; }
    let mut ext = b[1];
    let mut off = 20;
    while ext != 0 {
        let next = *b.get(off)?;
        let len = *b.get(off + 1)? as usize;
        off += 2 + len;
        if off > b.len() { return None; }
        ext = next;
    }
    Some(Hdr {
        typ: b[0] >> 4,
        conn_id: u16::from_be_bytes([b[2], b[3]]),
        ts: u32::from_be_bytes([b[4], b[5], b[6], b[7]]),
        seq: u16::from_be_bytes([b[16], b[17]]),
        ack: u16::from_be_bytes([b[18], b[19]]),
        off,
    })
}

fn udp_socket(port: u16, v6: bool) -> std::io::Result<std::net::UdpSocket> {
    use socket2::{Domain, Socket, Type};
    let s = Socket::new(if v6 { Domain::IPV6 } else { Domain::IPV4 }, Type::DGRAM, None)?;
    // the default 208 KB receive buffer overflows at a few MB/s: lost packets halve the senders' rates
    let _ = s.set_recv_buffer_size(8 << 20);
    let _ = s.set_send_buffer_size(2 << 20);
    let bind = if v6 { let _ = s.set_only_v6(true); SocketAddr::from(([0u16; 8], port)) } else { SocketAddr::from(([0, 0, 0, 0], port)) };
    crate::os::no_resets(&s);
    s.bind(&bind.into())?;
    s.set_nonblocking(true)?;
    Ok(s.into())
}

fn unmap(a: SocketAddr) -> SocketAddr {
    match a {
        SocketAddr::V6(v6) => match v6.ip().to_ipv4_mapped() { Some(ip) => SocketAddr::new(std::net::IpAddr::V4(ip), v6.port()), None => a },
        _ => a,
    }
}

/// a <= b in 16-bit sequence space
fn le(a: u16, b: u16) -> bool { (b.wrapping_sub(a) as i16) >= 0 }

impl Utp {
    /// Binds port on IPv4 and, if v6, the same port on IPv6.
    pub async fn bind(port: u16, v6: bool) -> std::io::Result<Arc<Utp>> {
        let sock4 = UdpSocket::from_std(udp_socket(port, false)?)?;
        let port = sock4.local_addr()?.port();
        let sock6 = if v6 { Some(UdpSocket::from_std(udp_socket(port, true)?)?) } else { None };
        let u = Arc::new(Utp { sock4, sock6, conns: Mutex::new(HashMap::new()), listens: Mutex::new(HashMap::new()),
            incoming: Mutex::new(None), knocked: Mutex::new(HashMap::new()), on_reply: Mutex::new(None), t0: std::time::Instant::now(), stats: UtpStats::default() });
        let r = u.clone();
        tokio::spawn(async move { r.recv_loop(false).await });
        if u.sock6.is_some() { let r = u.clone(); tokio::spawn(async move { r.recv_loop(true).await }); }
        Ok(u)
    }

    /// The local UDP port (outgoing TCP binds it too, so relays see one port for both transports).
    pub fn port(&self) -> u16 { self.sock4.local_addr().map(|a| a.port()).unwrap_or(0) }

    /// Listen mode: every unsolicited SYN is accepted and the stream sent to tx.
    pub fn listen(&self, tx: mpsc::Sender<(SocketAddr, DuplexStream)>) { *self.incoming.lock().unwrap() = Some(tx); }

    /// Hears about addresses that answered a knock: they are reachable over uTP right now.
    pub fn on_knock_reply(&self, tx: mpsc::UnboundedSender<SocketAddr>) { *self.on_reply.lock().unwrap() = Some(tx); }

    /// One SYN to a peer we could not reach. Our NAT lets a remote address in only after we sent something to it, so
    /// a peer that was told our address (DHT, trackers, PEX) gets through while these keep going out; and if its own
    /// NAT is open for us at that moment, it answers and we dial it.
    pub async fn knock(&self, addr: SocketAddr) {
        if addr.is_ipv6() && self.sock6.is_none() { return; }
        let id: u16 = {
            let mut k = self.knocked.lock().unwrap();
            if k.len() > 20_000 { k.retain(|_, x| x.1.elapsed() < Duration::from_secs(120)); }
            let e = k.entry(addr).or_insert_with(|| (rand::random(), std::time::Instant::now()));
            e.1 = std::time::Instant::now();
            e.0
        };
        let c = Conn { recv_id: id, send_id: id.wrapping_add(1), seq_nr: 1, ack_nr: 0, diff: 0, connected: false };
        self.stats.knocks.fetch_add(1, Relaxed);
        self.send(addr, &c, SYN, 1, &[]).await;
    }

    fn now_us(&self) -> u32 { self.t0.elapsed().as_micros() as u32 }

    async fn recv_loop(self: Arc<Self>, v6: bool) {
        let mut buf = vec![0u8; 65536];
        let sock = if v6 { self.sock6.as_ref().unwrap() } else { &self.sock4 };
        loop {
            let Ok((n, from)) = sock.recv_from(&mut buf).await else { continue };
            let from = unmap(from);
            let Some(h) = parse(&buf[..n]) else { continue };
            let now = self.now_us().to_be_bytes();
            buf[8..12].copy_from_slice(&now);
            // a retransmitted SYN of a connection we already accepted carries recv_id - 1
            let key = if h.typ == SYN { (from, h.conn_id.wrapping_add(1)) } else { (from, h.conn_id) };
            let tx = self.conns.lock().unwrap().get(&key).cloned();
            if let Some(tx) = tx {
                if tx.try_send(buf[..n].to_vec()).is_err() && tx.is_closed() {
                    self.conns.lock().unwrap().remove(&key);
                }
                continue;
            }
            if h.typ == STATE {
                let hit = { let mut k = self.knocked.lock().unwrap(); if k.get(&from).is_some_and(|x| x.0 == h.conn_id) { k.remove(&from) } else { None } };
                if let Some((id, _)) = hit {
                    self.stats.knock_replies.fetch_add(1, Relaxed);
                    // drop the half-open connection this made on their side, then dial for real
                    let c = Conn { recv_id: id, send_id: id.wrapping_add(1), seq_nr: 2, ack_nr: h.seq, diff: self.now_us().wrapping_sub(h.ts), connected: true };
                    self.send(from, &c, RESET, 2, &[]).await;
                    if let Some(tx) = self.on_reply.lock().unwrap().as_ref() { let _ = tx.send(from); }
                }
                continue;
            }
            if h.typ == SYN {
                if let Some(l) = self.listens.lock().unwrap().remove(&from) { let _ = l.send((h.conn_id, h.seq)); continue; }
                let inc = self.incoming.lock().unwrap().clone();
                if let Some(inc) = inc {
                    if inc.capacity() == 0 { continue; } // trap handler saturated: drop, the peer retries
                    self.stats.inbound.fetch_add(1, Relaxed);
                    let c = Conn { recv_id: h.conn_id.wrapping_add(1), send_id: h.conn_id, seq_nr: rand::random(), ack_nr: h.seq, diff: self.now_us().wrapping_sub(h.ts), connected: true };
                    let u = self.clone();
                    tokio::spawn(async move {
                        if let Some(s) = u.start(from, c, Some(()), Duration::from_secs(5)).await { let _ = inc.send((from, s)).await; }
                    });
                }
            }
        }
    }

    /// Active open. Resolves once the peer has answered our SYN.
    pub async fn connect(self: &Arc<Self>, addr: SocketAddr, timeout: Duration) -> Option<DuplexStream> {
        if addr.is_ipv6() && self.sock6.is_none() { return None; }
        let recv_id: u16 = rand::random();
        let c = Conn { recv_id, send_id: recv_id.wrapping_add(1), seq_nr: rand::random(), ack_nr: 0, diff: 0, connected: false };
        self.stats.syn.fetch_add(1, Relaxed);
        self.start(addr, c, None, timeout).await
    }

    /// Passive open: waits for a SYN from addr (the other side of a holepunch).
    pub async fn accept(self: &Arc<Self>, addr: SocketAddr, timeout: Duration) -> Option<DuplexStream> {
        let (tx, rx) = oneshot::channel();
        self.listens.lock().unwrap().insert(addr, tx);
        let r = tokio::time::timeout(timeout, rx).await;
        self.listens.lock().unwrap().remove(&addr);
        let (conn_id, syn_seq) = r.ok()?.ok()?;
        let c = Conn { recv_id: conn_id.wrapping_add(1), send_id: conn_id, seq_nr: rand::random(), ack_nr: syn_seq, diff: 0, connected: true };
        self.stats.accepted.fetch_add(1, Relaxed);
        self.start(addr, c, Some(()), timeout).await
    }

    async fn start(self: &Arc<Self>, addr: SocketAddr, c: Conn, passive: Option<()>, timeout: Duration) -> Option<DuplexStream> {
        // deep queues: a dropped packet is a loss to the sender's LEDBAT, which then halves its rate
        let (ptx, prx) = mpsc::channel(4096);
        self.conns.lock().unwrap().insert((addr, c.recv_id), ptx);
        let (mine, theirs) = tokio::io::duplex(4 << 20);
        let (ready_tx, ready_rx) = oneshot::channel();
        let u = self.clone();
        let key = (addr, c.recv_id);
        tokio::spawn(async move {
            run(&u, addr, c, prx, theirs, passive.is_some(), ready_tx).await;
            u.conns.lock().unwrap().remove(&key);
        });
        match tokio::time::timeout(timeout, ready_rx).await {
            Ok(Ok(true)) => { if passive.is_none() { self.stats.connected.fetch_add(1, Relaxed); } Some(mine) }
            _ => None,
        }
    }

    /// An ACK; with holes in what arrived, it lists what did (selective ack), so the sender resends only the lost packets.
    async fn ack(&self, addr: SocketAddr, c: &Conn, ooo: &BTreeMap<u16, Vec<u8>>) {
        if ooo.is_empty() { return self.send(addr, c, STATE, c.seq_nr, &[]).await; }
        let mut mask = vec![0u8; 4];
        for s in ooo.keys() {
            let i = s.wrapping_sub(c.ack_nr.wrapping_add(2)) as usize;
            if i >= 64 * 8 { continue; }
            if i / 8 >= mask.len() { mask.resize((i / 8 + 1).next_multiple_of(4), 0); }
            mask[i / 8] |= 1 << (i % 8);
        }
        let mut p = Vec::with_capacity(22 + mask.len());
        p.push(STATE << 4 | 1);
        p.push(1);
        p.extend_from_slice(&c.send_id.to_be_bytes());
        p.extend_from_slice(&self.now_us().to_be_bytes());
        p.extend_from_slice(&c.diff.to_be_bytes());
        p.extend_from_slice(&WND.to_be_bytes());
        p.extend_from_slice(&c.seq_nr.to_be_bytes());
        p.extend_from_slice(&c.ack_nr.to_be_bytes());
        p.push(0);
        p.push(mask.len() as u8);
        p.extend_from_slice(&mask);
        let sock = match (addr, &self.sock6) { (SocketAddr::V6(_), Some(s6)) => s6, _ => &self.sock4 };
        let _ = sock.send_to(&p, addr).await;
    }

    async fn send(&self, addr: SocketAddr, c: &Conn, typ: u8, seq: u16, payload: &[u8]) {
        let mut p = Vec::with_capacity(20 + payload.len());
        p.push(typ << 4 | 1);
        p.push(0);
        p.extend_from_slice(&(if typ == SYN { c.recv_id } else { c.send_id }).to_be_bytes());
        let now = self.now_us();
        p.extend_from_slice(&now.to_be_bytes());
        p.extend_from_slice(&c.diff.to_be_bytes());
        p.extend_from_slice(&WND.to_be_bytes());
        p.extend_from_slice(&seq.to_be_bytes());
        p.extend_from_slice(&c.ack_nr.to_be_bytes());
        p.extend_from_slice(payload);
        let sock = match (addr, &self.sock6) { (SocketAddr::V6(_), Some(s6)) => s6, _ => &self.sock4 };
        let _ = sock.send_to(&p, addr).await;
    }
}

struct Conn { recv_id: u16, send_id: u16, seq_nr: u16, ack_nr: u16,
              /// one-way delay of their last packet (our clock minus theirs): their congestion control runs on it
              diff: u32, connected: bool }

struct Out { seq: u16, typ: u8, data: Vec<u8>, sent: Instant, tries: u32 }

async fn run(u: &Utp, addr: SocketAddr, mut c: Conn, mut rx: mpsc::Receiver<Vec<u8>>, app: DuplexStream,
             passive: bool, ready: oneshot::Sender<bool>) {
    let mut ready = Some(ready);
    let (mut app_r, mut app_w) = tokio::io::split(app);
    let mut base: Option<u32> = None;
    let mut unacked: VecDeque<Out> = VecDeque::new();
    let mut ooo: BTreeMap<u16, Vec<u8>> = BTreeMap::new();
    let mut last_rx = Instant::now();
    let mut app_open = true;
    if passive {
        // SYN-ACK: state packet carrying our initial seq_nr (state packets don't advance it)
        u.send(addr, &c, STATE, c.seq_nr, &[]).await;
        if let Some(r) = ready.take() { let _ = r.send(true); }
    } else {
        let seq = c.seq_nr;
        u.send(addr, &c, SYN, seq, &[]).await;
        unacked.push_back(Out { seq, typ: SYN, data: vec![], sent: Instant::now(), tries: 0 });
        c.seq_nr = c.seq_nr.wrapping_add(1);
    }
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    let mut buf = vec![0u8; MAX_PAYLOAD];
    loop {
        tokio::select! {
            p = rx.recv() => {
                let Some(p) = p else { break };
                let Some(h) = parse(&p) else { continue };
                last_rx = Instant::now();
                // bytes 8..12 hold the arrival time (put there by recv_loop), so our queues don't look like network delay
                c.diff = u32::from_be_bytes([p[8], p[9], p[10], p[11]]).wrapping_sub(h.ts);
                // over the lowest delay seen here: time spent in queues on the way
                if (c.diff.wrapping_sub(base.unwrap_or(c.diff.wrapping_add(1))) as i32) < 0 { base = Some(c.diff); }
                if h.typ == DATA { crate::share::delay(addr, c.diff.wrapping_sub(base.unwrap())); }
                if h.typ == RESET { break; }
                while unacked.front().is_some_and(|o| le(o.seq, h.ack)) {
                    if c.connected || h.typ == STATE { unacked.pop_front(); } else { break; }
                }
                match h.typ {
                    STATE if !c.connected => {
                        c.connected = true;
                        c.ack_nr = h.seq.wrapping_sub(1);
                        unacked.retain(|o| o.typ != SYN);
                        if let Some(r) = ready.take() { let _ = r.send(true); }
                    }
                    SYN if passive => { u.send(addr, &c, STATE, c.seq_nr, &[]).await; }
                    DATA | FIN if c.connected => {
                        let d = h.seq.wrapping_sub(c.ack_nr.wrapping_add(1)) as i16;
                        if d == 0 {
                            let mut fin = h.typ == FIN;
                            let mut chunks = vec![p[h.off..].to_vec()];
                            c.ack_nr = h.seq;
                            while let Some(x) = ooo.remove(&c.ack_nr.wrapping_add(1)) {
                                c.ack_nr = c.ack_nr.wrapping_add(1);
                                if x.is_empty() { fin = true; }
                                chunks.push(x);
                            }
                            u.ack(addr, &c, &ooo).await;
                            for ch in chunks {
                                if !ch.is_empty() && app_w.write_all(&ch).await.is_err() { app_open = false; }
                            }
                            if fin || !app_open { break; }
                        } else if d > 0 && d < 2048 {
                            ooo.insert(h.seq, if h.typ == FIN { vec![] } else { p[h.off..].to_vec() });
                            u.ack(addr, &c, &ooo).await;
                        } else {
                            u.ack(addr, &c, &ooo).await;
                        }
                    }
                    _ => {}
                }
            }
            r = app_r.read(&mut buf), if c.connected && app_open && unacked.len() < 64 => {
                match r {
                    Ok(n) if n > 0 => {
                        let seq = c.seq_nr;
                        u.send(addr, &c, DATA, seq, &buf[..n]).await;
                        unacked.push_back(Out { seq, typ: DATA, data: buf[..n].to_vec(), sent: Instant::now(), tries: 0 });
                        c.seq_nr = c.seq_nr.wrapping_add(1);
                    }
                    _ => { app_open = false; let seq = c.seq_nr; u.send(addr, &c, FIN, seq, &[]).await; break; }
                }
            }
            _ = tick.tick() => {
                let now = Instant::now();
                if now - last_rx > Duration::from_secs(15) { break; }
                // the caller stopped waiting for this connect: stop sending SYNs
                if ready.as_ref().is_some_and(|r| r.is_closed()) { break; }
                let mut dead = false;
                for o in unacked.iter_mut() {
                    let rto = Duration::from_millis(800) * (1 << o.tries.min(4));
                    if now - o.sent > rto {
                        if o.tries >= 5 { dead = true; break; }
                        o.tries += 1;
                        o.sent = now;
                        u.send(addr, &c, o.typ, o.seq, &o.data).await;
                    }
                }
                if dead { break; }
            }
        }
    }
    if let Some(r) = ready.take() { let _ = r.send(false); }
    if c.connected && app_open { u.send(addr, &c, RESET, c.seq_nr, &[]).await; }
}
