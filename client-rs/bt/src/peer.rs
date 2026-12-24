//! One peer connection: handshake (extension protocol + fast extension), BEP 9 metadata, interested at once
//! (so the unchoke timer starts before metadata is there), a request pipeline sized to the peer's speed.

use crate::bencode::{decode, decode_prefix};
use crate::torrent::{Torrent, BLOCK};
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::time::Instant;
use crate::Io;

const OUR_UT: u8 = 1;
const OUR_PEX: u8 = 2;
const OUR_HP: u8 = 3;
const REQ_TIMEOUT: Duration = Duration::from_secs(15);

/// Dial and handshake outcomes in this process (for diagnostics): timeout, refused/unreachable, connected;
/// handshake closed by the peer, handshake timeout, wrong reply, handshake ok.
/// Then: uTP connected, PEX peers new to us, holepunch rendezvous sent, connect received, holepunch connected.
pub static STATS: [std::sync::atomic::AtomicU64; 13] = [const { std::sync::atomic::AtomicU64::new(0) }; 13];
pub fn count(i: usize) { STATS[i].fetch_add(1, std::sync::atomic::Ordering::Relaxed); }

pub fn stats() -> String {
    let g = |i: usize| STATS[i].load(std::sync::atomic::Ordering::Relaxed);
    format!("dial_timeout={} dial_err={} tcp_ok={} hs_closed={} hs_timeout={} hs_bad={} hs_ok={} mse_ok={} utp_ok={} pex_new={} hp_req={} hp_connect={} hp_ok={}",
            g(0), g(1), g(2), g(3), g(4), g(5), g(6), g(7), g(8), g(9), g(10), g(11), g(12))
}

/// TCP connect; from local port lp when given (our uTP port: with a port-preserving NAT, a holepunch relay
/// connected over TCP then tells the far side the UDP port that is really ours). Falls back to any port.
pub async fn dial(a: SocketAddr, lp: Option<u16>) -> Option<TcpStream> {
    let bound = async {
        let lp = lp.filter(|_| a.is_ipv4())?;
        let s = tokio::net::TcpSocket::new_v4().ok()?;
        s.set_reuseaddr(true).ok()?;
        s.set_reuseport(true).ok()?;
        s.bind(SocketAddr::from(([0, 0, 0, 0], lp))).ok()?;
        Some(s.connect(a))
    }.await;
    let conn = async {
        match bound {
            Some(f) => match f.await {
                Err(e) if matches!(e.kind(), std::io::ErrorKind::AddrInUse | std::io::ErrorKind::AddrNotAvailable) => TcpStream::connect(a).await,
                r => r,
            },
            None => TcpStream::connect(a).await,
        }
    };
    let s = match tokio::time::timeout(Duration::from_secs(4), conn).await {
        Err(_) => { count(0); return None; }
        Ok(Err(_)) => { count(1); return None; }
        Ok(Ok(s)) => { count(2); s }
    };
    let _ = s.set_nodelay(true);
    Some(s)
}

fn msg(id: u8, payload: &[u8]) -> Vec<u8> {
    let mut m = ((payload.len() + 1) as u32).to_be_bytes().to_vec();
    m.push(id);
    m.extend_from_slice(payload);
    m
}

fn ext(id: u8, payload: &[u8]) -> Vec<u8> {
    let mut p = vec![id];
    p.extend_from_slice(payload);
    msg(20, &p)
}

fn request(p: u32, off: u32, len: u32) -> Vec<u8> {
    let mut b = p.to_be_bytes().to_vec();
    b.extend_from_slice(&off.to_be_bytes());
    b.extend_from_slice(&len.to_be_bytes());
    msg(6, &b)
}

/// Why a connection attempt failed.
#[derive(Debug, PartialEq, Clone, Copy)]
pub enum Fail { Dial, Closed, Timeout, Bad }

/// Transport of a connection.
#[derive(Debug, PartialEq, Clone, Copy)]
pub enum Tr { Tcp, Utp }

/// TCP and uTP at once (or the one that worked before); the first to connect wins.
async fn dial_any(t: &Arc<Torrent>, a: SocketAddr, pref: Option<Tr>) -> Option<(Box<dyn Io>, Tr)> {
    let lp = t.utp.as_ref().map(|u| u.port());
    let tcp = async { dial(a, lp).await.map(|s| (Box::new(s) as Box<dyn Io>, Tr::Tcp)) };
    let u = t.utp.clone();
    let utp = async move {
        let s = u?.connect(a, Duration::from_secs(4)).await?;
        count(8);
        Some((Box::new(s) as Box<dyn Io>, Tr::Utp))
    };
    let pref = match std::env::var("BDX_TR").as_deref() { Ok("utp") => Some(Tr::Utp), Ok("tcp") => Some(Tr::Tcp), _ => pref };
    match (pref, t.utp.is_some()) {
        (Some(Tr::Tcp), _) | (None, false) => tcp.await,
        (Some(Tr::Utp), true) => utp.await,
        (Some(Tr::Utp), false) => None,
        (None, true) => {
            tokio::pin!(tcp, utp);
            tokio::select! {
                r = &mut tcp => match r { Some(x) => Some(x), None => utp.await },
                // our uTP is much slower than TCP: keep it only for peers TCP can't reach
                r = &mut utp => match r {
                    Some(x) => match tokio::time::timeout(Duration::from_millis(1500), &mut tcp).await { Ok(Some(y)) => Some(y), _ => Some(x) },
                    None => tcp.await,
                },
            }
        }
    }
}

/// Dials a peer (TCP or uTP; through MSE when mse) and exchanges BitTorrent handshakes.
pub async fn connect(t: &Arc<Torrent>, a: SocketAddr, mse: bool, pref: Option<Tr>) -> Result<(Box<dyn Io>, [u8; 68], Tr), Fail> {
    let (s, tr) = dial_any(t, a, pref).await.ok_or(Fail::Dial)?;
    handshake(t, s, mse).await.map(|(s, r)| (s, r, tr))
}

/// BitTorrent handshake over a connected stream (through MSE when mse).
pub async fn handshake(t: &Arc<Torrent>, s: Box<dyn Io>, mse: bool) -> Result<(Box<dyn Io>, [u8; 68]), Fail> {
    let mut s: Box<dyn Io> = if mse {
        match crate::mse::wrap(s, &t.ih, Instant::now() + Duration::from_secs(8)).await { Some(x) => x, None => { count(3); return Err(Fail::Closed); } }
    } else { Box::new(s) };
    // handshake: extension protocol (bit 20) and fast extension (bit 2)
    let mut hs = vec![19u8];
    hs.extend_from_slice(b"BitTorrent protocol");
    hs.extend_from_slice(&[0, 0, 0, 0, 0, 0x10, 0, 0x04]);
    hs.extend_from_slice(&t.ih);
    hs.extend_from_slice(&t.peer_id);
    let mut r = [0u8; 68];
    let ok = tokio::time::timeout(Duration::from_secs(6), async {
        s.write_all(&hs).await?;
        s.read_exact(&mut r).await
    }).await;
    match ok {
        Err(_) => { count(4); Err(Fail::Timeout) }
        Ok(Err(_)) => { count(3); Err(Fail::Closed) }
        Ok(Ok(_)) if r[0] != 19 || r[28..48] != t.ih => { count(5); Err(Fail::Bad) }
        _ => { count(6); if mse { count(7); } Ok((s, r)) }
    }
}

/// The far side of a holepunch: uTP connect and accept at once (our SYN opens our NAT, theirs may land).
/// (Boxed: a connection spawns these, and they run connections.)
pub fn hp_try(t: Arc<Torrent>, a: SocketAddr) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
    Box::pin(hp_try_inner(t, a))
}

async fn hp_try_inner(t: Arc<Torrent>, a: SocketAddr) {
    let Some(u) = t.utp.clone() else { return };
    if !t.hp_start(a) { return; }
    let (c, l) = (u.connect(a, Duration::from_secs(5)), u.accept(a, Duration::from_secs(5)));
    tokio::pin!(c, l);
    let s = tokio::select! {
        r = &mut c => match r { Some(s) => Some(s), None => l.await },
        r = &mut l => match r { Some(s) => Some(s), None => c.await },
    };
    let r = match s { Some(s) => handshake(&t, Box::new(s), false).await.ok(), None => None };
    t.hp_done(a, r.is_some());
    if let Some((s, r)) = r {
        count(12);
        run(t, s, r, a, Tr::Utp).await;
    }
}

/// Runs a handshaken connection until it fails or is not useful; the torrent learns about it through conn_add/conn_drop.
pub async fn run(t: Arc<Torrent>, s: Box<dyn Io>, r: [u8; 68], addr: SocketAddr, tr: Tr) {
    let (peer_ext, peer_fast) = (r[25] & 0x10 != 0, r[27] & 0x04 != 0);
    let id = t.conn_add(addr, tr == Tr::Utp);
    let good = session(&t, id, s, peer_ext, peer_fast).await;
    t.conn_drop(id, good);
}

async fn session(t: &Arc<Torrent>, id: u64, s: Box<dyn Io>, peer_ext: bool, _peer_fast: bool) -> bool {
    let (mut rd, mut wr) = tokio::io::split(s);
    let (tx, mut rx) = mpsc::channel::<Vec<u8>>(256);
    let reader = tokio::spawn(async move {
        loop {
            let mut l = [0u8; 4];
            if rd.read_exact(&mut l).await.is_err() { return; }
            let n = u32::from_be_bytes(l) as usize;
            if n == 0 { continue; }
            if n > (1 << 20) + 64 { return; }
            let mut m = vec![0u8; n];
            if rd.read_exact(&mut m).await.is_err() { return; }
            if tx.send(m).await.is_err() { return; }
        }
    });
    let mut out: Vec<u8> = vec![];
    if peer_ext {
        // p: our port (the uTP one, outgoing TCP uses it too), so PEX and holepunch carry an address that reaches us
        let p = t.utp.as_ref().map(|u| format!("1:pi{}e", u.port())).unwrap_or_default();
        out.extend(ext(0, format!("d1:md12:ut_holepunchi3e11:ut_metadatai1e6:ut_pexi2ee{p}4:reqqi500e1:v8:bdx-bt/0e").as_bytes()));
    }
    out.extend(msg(2, &[])); // interested
    let mut got_any = false;
    let mut their_ut: u8 = 0;
    let mut their_hp: u8 = 0;
    let mut sent: HashMap<(u32, u32), Instant> = HashMap::new();
    let mut last_data = Instant::now();
    let mut last_send = Instant::now();
    let mut depth: usize = 24;
    let mut win_t = Instant::now();
    let mut win_b = 0u64;
    let mut idle_since: Option<Instant> = None;
    let mut meta_asked = false;
    let result = loop {
        if !out.is_empty() {
            if tokio::time::timeout(Duration::from_secs(20), wr.write_all(&out)).await.map_or(true, |r| r.is_err()) { break got_any; }
            out.clear();
            last_send = Instant::now();
        }
        let wake = t.wake.notified();
        let m = tokio::select! {
            m = rx.recv() => match m { Some(m) => Some(m), None => break got_any },
            _ = wake => None,
            _ = tokio::time::sleep(Duration::from_millis(500)) => None,
        };
        if let Some(m) = m {
            match m[0] {
                0 => {
                    let mut st = t.st.lock().unwrap();
                    if let Some(c) = st.conns.get_mut(&id) { c.unchoked = false; }
                    drop(st);
                    let v: Vec<_> = sent.drain().map(|x| x.0).collect();
                    t.unrequest(id, &v);
                }
                1 => { if let Some(c) = t.st.lock().unwrap().conns.get_mut(&id) { c.unchoked = true; } }
                4 if m.len() >= 5 => {
                    let p = u32::from_be_bytes(m[1..5].try_into().unwrap()) as usize;
                    let mut st = t.st.lock().unwrap();
                    if let Some(c) = st.conns.get_mut(&id) {
                        if let Some(b) = c.bits.as_mut() { if p < b.len() { b[p] = true; } }
                        else {
                            let raw = c.raw_bits.get_or_insert_with(Vec::new);
                            if raw.len() <= p / 8 { raw.resize(p / 8 + 1, 0); }
                            raw[p / 8] |= 0x80 >> (p % 8);
                        }
                    }
                }
                5 => {
                    let mut st = t.st.lock().unwrap();
                    let np = st.info.as_ref().map(|i| i.npieces());
                    if let Some(c) = st.conns.get_mut(&id) {
                        match np {
                            Some(np) => c.bits = Some((0..np).map(|i| m.get(1 + i as usize / 8).map_or(false, |x| x & (0x80 >> (i % 8)) != 0)).collect()),
                            None => c.raw_bits = Some(m[1..].to_vec()),
                        }
                    }
                }
                7 if m.len() >= 9 => {
                    let p = u32::from_be_bytes(m[1..5].try_into().unwrap());
                    let off = u32::from_be_bytes(m[5..9].try_into().unwrap());
                    sent.remove(&(p, off / BLOCK as u32));
                    t.on_block(id, p, off, &m[9..]);
                    got_any = true;
                    last_data = Instant::now();
                    win_b += (m.len() - 9) as u64;
                }
                14 => { if let Some(c) = t.st.lock().unwrap().conns.get_mut(&id) { c.have_all = true; } }
                15 => {
                    let mut st = t.st.lock().unwrap();
                    let np = st.info.as_ref().map(|i| i.npieces()).unwrap_or(0);
                    if let Some(c) = st.conns.get_mut(&id) { c.bits = Some(vec![false; np as usize]); c.raw_bits = Some(vec![]); }
                }
                16 if m.len() >= 13 => {
                    let p = u32::from_be_bytes(m[1..5].try_into().unwrap());
                    let b = u32::from_be_bytes(m[5..9].try_into().unwrap()) / BLOCK as u32;
                    sent.remove(&(p, b));
                    t.unrequest(id, &[(p, b)]);
                }
                20 if m.len() >= 2 => {
                    if m[1] == 0 {
                        if let Some(d) = decode(&m[2..]) {
                            their_ut = d.get(b"m").and_then(|x| x.get(b"ut_metadata")).and_then(|x| x.int()).unwrap_or(0).clamp(0, 255) as u8;
                            their_hp = d.get(b"m").and_then(|x| x.get(b"ut_holepunch")).and_then(|x| x.int()).unwrap_or(0).clamp(0, 255) as u8;
                            t.conn_set_hp(id, their_hp > 0);
                            let size = d.get(b"metadata_size").and_then(|x| x.int()).unwrap_or(0).max(0) as usize;
                            if let Some(q) = d.get(b"reqq").and_then(|x| x.int()) { depth = depth.min(q.max(4) as usize); }
                            if their_ut > 0 && size > 0 && size < (16 << 20) {
                                let mut st = t.st.lock().unwrap();
                                if st.info.is_none() && st.meta_size != size {
                                    st.meta_size = size;
                                    st.meta_pieces = vec![None; size.div_ceil(16384)];
                                }
                            }
                        }
                    } else if m[1] == OUR_PEX {
                        if let Some(d) = decode(&m[2..]) {
                            let mut v: Vec<(SocketAddr, u8)> = vec![];
                            let added = d.get(b"added").and_then(|x| x.bytes()).unwrap_or(&[]);
                            let flags = d.get(b"added.f").and_then(|x| x.bytes()).unwrap_or(&[]);
                            for (i, c) in added.chunks_exact(6).enumerate() {
                                let a = SocketAddr::from(([c[0], c[1], c[2], c[3]], u16::from_be_bytes([c[4], c[5]])));
                                v.push((a, flags.get(i).copied().unwrap_or(0)));
                            }
                            t.pex_add(id, v);
                        }
                    } else if m[1] == OUR_HP {
                        // BEP 55: 0 rendezvous (we don't relay), 1 connect (dial it now), 2 error
                        if let Some((typ, a)) = hp_parse(&m[2..]) {
                            if typ == 1 { count(11); tokio::spawn(hp_try(t.clone(), a)); }
                            else if typ == 0 && their_hp > 0 { out.extend(ext(their_hp, &hp_msg(2, a, 3))); }
                        }
                    } else if m[1] == OUR_UT {
                        if let Some((d, used)) = decode_prefix(&m[2..]) {
                            if d.get(b"msg_type").and_then(|x| x.int()) == Some(1) {
                                let i = d.get(b"piece").and_then(|x| x.int()).unwrap_or(-1);
                                let done = {
                                    let mut st = t.st.lock().unwrap();
                                    if i >= 0 && (i as usize) < st.meta_pieces.len() { st.meta_pieces[i as usize] = Some(m[2 + used..].to_vec()); }
                                    if !st.meta_pieces.is_empty() && st.meta_pieces.iter().all(|x| x.is_some()) {
                                        let data: Vec<u8> = st.meta_pieces.iter().flatten().flatten().copied().collect();
                                        if data.len() == st.meta_size && <[u8; 20]>::from(Sha1::digest(&data)) == t.ih { Some(data) }
                                        else { st.meta_pieces.iter_mut().for_each(|x| *x = None); None }
                                    } else { None }
                                };
                                if let Some(data) = done { t.set_info(data); }
                                got_any = true;
                            }
                        }
                    }
                }
                _ => {}
            }
        }
        // metadata: ask this peer for every piece once
        if !meta_asked && their_ut > 0 {
            let st = t.st.lock().unwrap();
            if st.info.is_none() && st.meta_size > 0 {
                for (i, p) in st.meta_pieces.iter().enumerate() {
                    if p.is_none() { out.extend(ext(their_ut, format!("d8:msg_typei0e5:piecei{i}ee").as_bytes())); }
                }
                meta_asked = true;
            }
        }
        // holepunch rendezvous asked of this peer (it is connected to them, we could not reach them)
        if their_hp > 0 {
            for a in t.hp_take(id) { count(10); out.extend(ext(their_hp, &hp_msg(0, a, 0))); }
        }
        // pipeline depth from this peer's speed: ~1.5 s of data in flight
        let now = Instant::now();
        let dt = now.duration_since(win_t).as_secs_f64();
        if dt >= 1.0 {
            let rate = win_b as f64 / dt;
            depth = ((rate * 1.5 / BLOCK as f64) as usize).clamp(16, 250);
            win_t = now;
            win_b = 0;
        }
        // late requests: give them back to the picker
        let late: Vec<_> = sent.iter().filter(|(_, t0)| now.duration_since(**t0) > REQ_TIMEOUT).map(|(k, _)| *k).collect();
        if !late.is_empty() {
            for k in &late { sent.remove(k); }
            t.unrequest(id, &late);
        }
        if sent.len() < depth {
            for (p, off, len) in t.pick(id, depth - sent.len()) {
                sent.insert((p, off / BLOCK as u32), now);
                out.extend(request(p, off, len));
            }
        }
        if t.is_banned(id) { break false; }
        // drop a connection that gives nothing: choked for a minute, or nothing left to want
        if sent.is_empty() {
            let since = *idle_since.get_or_insert(now);
            if now.duration_since(since) > Duration::from_secs(90) && now.duration_since(last_data) > Duration::from_secs(90) { break got_any; }
        } else { idle_since = None; }
        if out.is_empty() && now.duration_since(last_send) > Duration::from_secs(60) { out.extend_from_slice(&0u32.to_be_bytes()); }
    };
    reader.abort();
    result
}

/// BEP 55 message (IPv4): type, addr type 0, address, port, and an error code for type 2.
fn hp_msg(typ: u8, a: SocketAddr, err: u32) -> Vec<u8> {
    let mut m = vec![typ, 0];
    if let std::net::IpAddr::V4(ip) = a.ip() { m.extend_from_slice(&ip.octets()); } else { m[1] = 1; if let std::net::IpAddr::V6(ip) = a.ip() { m.extend_from_slice(&ip.octets()); } }
    m.extend_from_slice(&a.port().to_be_bytes());
    if typ == 2 { m.extend_from_slice(&err.to_be_bytes()); }
    m
}

/// Parses a BEP 55 payload: (type, address).
fn hp_parse(p: &[u8]) -> Option<(u8, SocketAddr)> {
    let (typ, at) = (*p.first()?, *p.get(1)?);
    let (ip, rest): (std::net::IpAddr, &[u8]) = match at {
        0 => { let o: [u8; 4] = p.get(2..6)?.try_into().ok()?; (o.into(), &p[6..]) }
        1 => { let o: [u8; 16] = p.get(2..18)?.try_into().ok()?; (o.into(), &p[18..]) }
        _ => return None,
    };
    Some((typ, SocketAddr::new(ip, u16::from_be_bytes([*rest.first()?, *rest.get(1)?]))))
}
