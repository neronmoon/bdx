//! Peer wire session over any stream (TCP or uTP): BitTorrent handshake with the extension bit,
//! BEP 10 extended handshake, BEP 9 ut_metadata (hash checked),
//! BEP 11 ut_pex (peers the remote is connected to, IPv4 and IPv6), BEP 55 ut_holepunch (rendezvous
//! through it, both address families). session_after() serves trapped incoming connections too.

use crate::bencode::{decode, decode_prefix, B};
use sha1::{Digest, Sha1};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;
use tokio::time::Instant;

pub trait Io: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Io for T {}

const OUR_UT: u8 = 1;
const OUR_PEX: u8 = 2;
const OUR_HP: u8 = 3;
const MAX_META: usize = 16 << 20;
// keys sorted, as bencode requires
const EXT_HS: &[u8] = b"d1:md12:ut_holepunchi3e11:ut_metadatai1e6:ut_pexi2ee1:v4:bdx0e";

pub struct Meta {
    pub name: String,
    pub piece_len: i64,
    pub files: Vec<(String, i64)>,
    /// BEP 52 (v2 and hybrid torrents): merkle root of each file's content, hex, in file order ("" when absent).
    /// The same root means the same bytes in any torrent.
    pub roots: Vec<String>,
}

/// Why a session ended without metadata.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Fail { Handshake, NoExt, NoMeta, Reject, Timeout, Bad }

pub struct Got {
    pub info: Option<Vec<u8>>,
    pub fail: Option<Fail>,
    /// (peer, BEP 11 flags) from ut_pex
    pub pex: Vec<(SocketAddr, u8)>,
    pub peer_hp: bool,
    /// the peer had answered with its extensions when the session ended
    pub asked: bool,
    /// the peer closed the connection (otherwise it went silent)
    pub closed: bool,
}

impl Got {
    pub fn none(fail: Option<Fail>) -> Got { Got { info: None, fail, pex: vec![], peer_hp: false, asked: false, closed: false } }
}

#[derive(Clone)]
pub struct Opts {
    /// our extension handshake goes out right behind the BitTorrent handshake, not after the peer's answer
    pub early: bool,
    /// say that we have no pieces (BEP 6) and are interested, as a downloading client does
    pub fast: bool,
    /// a peer silent for this long after the handshake is dropped
    pub idle: Duration,
    /// after metadata failed, how long to keep waiting for a PEX message
    pub pex_wait: Duration,
    /// after metadata succeeded, ask the peer to relay holepunches to these many PEX peers
    pub hp_targets: usize,
    /// a peer without metadata that can relay holepunches is asked to introduce us to these peers of the job and to its PEX peers
    /// tests: act as if this peer had no metadata
    pub no_meta: bool,
    pub rescue: Option<std::sync::Arc<Vec<SocketAddr>>>,
    pub hp_wait: Duration,
    /// set when a peer says that it has the metadata: the job waits for it (LONG)
    pub long: Option<std::sync::Arc<std::sync::atomic::AtomicBool>>,
}

/// Holepunch events sent back to the caller: connect (peer to dial now) or error code.
#[allow(dead_code)]
pub enum HpEv { Rendezvous(SocketAddr), Connect(SocketAddr), Error(SocketAddr, u32) }

enum In { Msg(Vec<u8>), Late, Closed }

/// The next message; b keeps what has come of it when the time is up, so reading can go on later.
async fn read_msg<S: Io>(s: &mut S, b: &mut Vec<u8>, deadline: Instant) -> In {
    loop {
        if b.len() >= 4 {
            let n = u32::from_be_bytes([b[0], b[1], b[2], b[3]]) as usize;
            if n > (1 << 20) + 1024 { return In::Closed; }
            if b.len() >= 4 + n {
                let m = b[4..4 + n].to_vec();
                b.drain(..4 + n);
                if n == 0 { continue; }
                return In::Msg(m);
            }
        }
        b.reserve(2048);
        match tokio::time::timeout_at(deadline, s.read_buf(b)).await {
            Err(_) => return In::Late,
            Ok(Ok(0) | Err(_)) => return In::Closed,
            Ok(Ok(_)) => {}
        }
    }
}

/// A peer that has said it has the metadata is worth waiting for: a busy one answers after 8 s and more. This long at most
/// after the job's time, and this long without a new piece.
pub const LONG: Duration = Duration::from_secs(30);
const PATIENCE: Duration = Duration::from_secs(20);
/// Pieces asked for at once: rTorrent and others answer the first request of a volley and forget the rest. So two at first,
/// more with every piece that comes; after a silence of STALL the first missing one again, from then on one at a time.
const ASK_FIRST: usize = 2;
const ASK_MOST: usize = 8;
const STALL: Duration = Duration::from_secs(3);

async fn ask<S: Io>(s: &mut S, ut: u8, i: usize) -> Option<()> { send_ext(s, ut, format!("d8:msg_typei0e5:piecei{i}ee").as_bytes()).await }

async fn send_ext<S: Io>(s: &mut S, ext: u8, payload: &[u8]) -> Option<()> {
    let mut m = Vec::with_capacity(6 + payload.len());
    m.extend_from_slice(&((payload.len() + 2) as u32).to_be_bytes());
    m.push(20);
    m.push(ext);
    m.extend_from_slice(payload);
    s.write_all(&m).await.ok()
}

/// BitTorrent handshake only; true if the peer answered for the same infohash.
pub async fn handshake<S: Io>(s: &mut S, ih: &[u8; 20], peer_id: &[u8; 20], deadline: Instant) -> Option<[u8; 8]> {
    handshake_with(s, ih, peer_id, deadline, false, false).await.map(|r| r.0)
}

/// The same with the options of Opts; also returns the peer's id.
pub async fn handshake_with<S: Io>(s: &mut S, ih: &[u8; 20], peer_id: &[u8; 20], deadline: Instant, early: bool, fast: bool) -> Option<([u8; 8], [u8; 20])> {
    let mut hs = vec![19u8];
    hs.extend_from_slice(b"BitTorrent protocol");
    hs.extend_from_slice(&[0, 0, 0, 0, 0, 0x10, 0, if fast { 4 } else { 0 }]);
    hs.extend_from_slice(ih);
    hs.extend_from_slice(peer_id);
    if early { hs.extend_from_slice(&opening(fast, true)); }
    tokio::time::timeout_at(deadline, s.write_all(&hs)).await.ok()?.ok()?;
    let mut r = [0u8; 68];
    tokio::time::timeout_at(deadline, s.read_exact(&mut r)).await.ok()?.ok()?;
    if r[0] != 19 || &r[28..48] != ih { return None; }
    Some((r[20..28].try_into().unwrap(), r[48..68].try_into().unwrap()))
}

/// What we send after the handshake: have-none (only when both sides support it), the extension handshake, interested.
fn opening(fast: bool, peer_fast: bool) -> Vec<u8> {
    let mut m = vec![];
    if fast && peer_fast { m.extend_from_slice(&[0, 0, 0, 1, 15]); }
    m.extend_from_slice(&((EXT_HS.len() + 2) as u32).to_be_bytes());
    m.extend_from_slice(&[20, 0]);
    m.extend_from_slice(EXT_HS);
    if fast { m.extend_from_slice(&[0, 0, 0, 1, 2]); }
    m
}

fn compact4(b: &[u8]) -> impl Iterator<Item = SocketAddr> + '_ {
    b.chunks_exact(6).map(|c| SocketAddr::new(IpAddr::V4(Ipv4Addr::new(c[0], c[1], c[2], c[3])), u16::from_be_bytes([c[4], c[5]])))
}

fn compact6(b: &[u8]) -> impl Iterator<Item = SocketAddr> + '_ {
    b.chunks_exact(18).map(|c| {
        let ip: [u8; 16] = c[..16].try_into().unwrap();
        SocketAddr::new(IpAddr::V6(Ipv6Addr::from(ip)), u16::from_be_bytes([c[16], c[17]]))
    })
}

/// BEP 55 message: type, addr type (0 = IPv4, 1 = IPv6), address, port.
fn hp_msg(typ: u8, a: SocketAddr) -> Vec<u8> {
    let mut m = vec![typ];
    match a.ip() {
        IpAddr::V4(ip) => { m.push(0); m.extend_from_slice(&ip.octets()); }
        IpAddr::V6(ip) => { m.push(1); m.extend_from_slice(&ip.octets()); }
    }
    m.extend_from_slice(&a.port().to_be_bytes());
    m
}

/// Parses a BEP 55 payload (after the extended message id): (type, address, error code).
fn hp_parse(p: &[u8]) -> Option<(u8, SocketAddr, u32)> {
    let (typ, at) = (*p.first()?, *p.get(1)?);
    let (ip, rest): (IpAddr, &[u8]) = match at {
        0 => { let o: [u8; 4] = p.get(2..6)?.try_into().ok()?; (IpAddr::V4(Ipv4Addr::from(o)), &p[6..]) }
        1 => { let o: [u8; 16] = p.get(2..18)?.try_into().ok()?; (IpAddr::V6(Ipv6Addr::from(o)), &p[18..]) }
        _ => return None,
    };
    let port = u16::from_be_bytes([*rest.first()?, *rest.get(1)?]);
    let err = rest.get(2..6).map(|e| u32::from_be_bytes(e.try_into().unwrap())).unwrap_or(0);
    Some((typ, SocketAddr::new(ip, port), err))
}

/// Asks the peer to relay holepunches to peers not asked for yet, at most max in all. false: the connection is gone.
async fn introduce<S: Io>(s: &mut S, ext: u8, to: impl Iterator<Item = SocketAddr>, max: usize, asked: &mut Vec<SocketAddr>, tx: &mpsc::UnboundedSender<HpEv>) -> bool {
    for a in to {
        if asked.len() >= max { break; }
        if asked.contains(&a) { continue; }
        if send_ext(s, ext, &hp_msg(0, a)).await.is_none() { return false; }
        asked.push(a);
        let _ = tx.send(HpEv::Rendezvous(a));
    }
    true
}

pub async fn session<S: Io>(mut s: S, ih: [u8; 20], peer_id: [u8; 20], deadline: Instant, o: &Opts,
                            hp_tx: Option<mpsc::UnboundedSender<HpEv>>) -> Got {
    // have-none may only be sent to a peer that supports it, which we don't know yet when sending early
    let Some((reserved, _)) = handshake_with(&mut s, &ih, &peer_id, deadline, o.early && !o.fast, o.fast).await else { return Got::none(Some(Fail::Handshake)) };
    session_after(s, ih, reserved, deadline, o, hp_tx).await
}

/// The rest of a session once both BitTorrent handshakes are done (outgoing or trapped incoming).
pub async fn session_after<S: Io>(mut s: S, ih: [u8; 20], reserved: [u8; 8], deadline: Instant, o: &Opts,
                                  hp_tx: Option<mpsc::UnboundedSender<HpEv>>) -> Got {
    let mut g = Got::none(None);
    if reserved[5] & 0x10 == 0 { g.fail = Some(Fail::NoExt); return g; }
    if (!o.early || o.fast) && s.write_all(&opening(o.fast, reserved[7] & 4 != 0)).await.is_err() { g.fail = Some(Fail::Timeout); g.closed = true; return g; }

    let mut pieces: Vec<Option<Vec<u8>>> = vec![];
    let mut size = 0usize;
    let mut their_hp = 0u8;
    // once metadata is settled (got it or it can't come), we only linger for PEX / holepunch
    let mut linger_until: Option<Instant> = None;
    let mut hp_sent = 0usize;
    let mut asked: Vec<SocketAddr> = vec![];
    let mut buf = vec![];
    // the metadata transfer: the peer's message id, next piece to ask for, unanswered requests, how many at once
    let (mut ut, mut next, mut out, mut most) = (0u8, 0usize, 0usize, ASK_FIRST);
    let (mut stall, mut rejects) = (STALL, 0);
    let (mut asked_at, mut came_at, mut long_end) = (Instant::now(), Instant::now(), deadline);
    loop {
        let waiting = !pieces.is_empty() && g.info.is_none() && linger_until.is_none();
        // with metadata in hand, the holepunch linger may outlive the job deadline (the job waits for it)
        let dl = match linger_until { Some(l) if g.info.is_some() => l, Some(l) => l.min(deadline), None if waiting => long_end.min(came_at + PATIENCE).min(asked_at + stall), None => deadline.min(Instant::now() + o.idle) };
        let m = match read_msg(&mut s, &mut buf, dl).await {
            In::Msg(m) => m,
            In::Late if waiting && Instant::now() < long_end.min(came_at + PATIENCE) => {
                (most, out, asked_at, stall) = (1, 1, Instant::now(), stall * 2);
                let i = pieces.iter().position(|p| p.is_none()).unwrap_or(0);
                if ask(&mut s, ut, i).await.is_none() { g.fail = Some(Fail::Timeout); g.closed = true; return g; }
                continue;
            }
            r => {
                if g.info.is_none() && g.fail.is_none() { g.fail = Some(Fail::Timeout); g.closed = matches!(r, In::Closed); }
                return g;
            }
        };
        if std::env::var_os("BDX_DEBUG").is_some() { eprintln!("msg id={} sub={:?} len={}", m[0], m.get(1), m.len()); }
        if m[0] != 20 || m.len() < 2 { continue; }
        if m[1] == 0 {
            let Some(d) = decode(&m[2..]) else { g.fail = Some(Fail::Bad); return g };
            g.asked = true;
            let mm = d.get(b"m");
            their_hp = mm.and_then(|x| x.get(b"ut_holepunch")).and_then(|x| x.int()).unwrap_or(0).clamp(0, 255) as u8;
            g.peer_hp = their_hp > 0;
            let their = mm.and_then(|x| x.get(b"ut_metadata")).and_then(|x| x.int()).unwrap_or(0);
            size = d.get(b"metadata_size").and_then(|x| x.int()).unwrap_or(0).max(0) as usize;
            if their <= 0 || their > 255 || size == 0 || size > MAX_META || o.no_meta {
                g.fail = Some(Fail::NoMeta);
                linger_until = Some(Instant::now() + o.pex_wait);
                if let (Some(tx), Some(v), true) = (&hp_tx, &o.rescue, their_hp > 0) {
                    linger_until = Some(Instant::now() + o.hp_wait);
                    if !introduce(&mut s, their_hp, v.iter().copied(), o.hp_targets, &mut asked, tx).await { return g; }
                }
                continue;
            }
            if waiting { continue; } // its extensions once more
            pieces = vec![None; size.div_ceil(16384)];
            (ut, asked_at, came_at, long_end) = (their as u8, Instant::now(), Instant::now(), deadline + LONG);
            if let Some(l) = &o.long { l.store(true, std::sync::atomic::Ordering::Relaxed); }
            while out < most && next < pieces.len() {
                if ask(&mut s, ut, next).await.is_none() { g.fail = Some(Fail::Timeout); g.closed = true; return g; }
                (next, out) = (next + 1, out + 1);
            }
        } else if m[1] == OUR_UT && g.info.is_none() {
            let Some((d, used)) = decode_prefix(&m[2..]) else { continue };
            match d.get(b"msg_type").and_then(|x| x.int()) {
                Some(1) => {
                    let i = d.get(b"piece").and_then(|x| x.int()).unwrap_or(-1);
                    if i >= 0 && (i as usize) < pieces.len() && pieces[i as usize].is_none() {
                        pieces[i as usize] = Some(m[2 + used..].to_vec());
                        out = out.saturating_sub(1);
                        (asked_at, came_at) = (Instant::now(), Instant::now());
                        if rejects == 0 && stall == STALL { most = (most + 1).min(ASK_MOST); }
                        while out < most {
                            while next < pieces.len() && pieces[next].is_some() { next += 1; }
                            // after a silence: whatever is missing, asked for before or not
                            let Some(i) = (if stall == STALL && rejects == 0 { (next < pieces.len()).then_some(next) } else { pieces.iter().position(|p| p.is_none()) }) else { break };
                            if ask(&mut s, ut, i).await.is_none() { g.fail = Some(Fail::Timeout); g.closed = true; return g; }
                            (next, out) = (next.max(i + 1), out + 1);
                        }
                    }
                }
                // it gave some and then refused: too fast for it; the same piece again after a pause
                Some(2) if waiting && rejects < 3 && pieces.iter().any(|p| p.is_some()) => { rejects += 1; (most, asked_at, stall) = (1, Instant::now(), STALL); }
                Some(2) if g.fail.is_none() => {
                    g.fail = Some(Fail::Reject);
                    linger_until = Some(Instant::now() + o.pex_wait);
                    if let (Some(tx), Some(v), true) = (&hp_tx, &o.rescue, their_hp > 0) {
                        linger_until = Some(Instant::now() + o.hp_wait);
                        if !introduce(&mut s, their_hp, v.iter().copied(), o.hp_targets, &mut asked, tx).await { return g; }
                    }
                }
                _ => {}
            }
            if !pieces.is_empty() && pieces.iter().all(|p| p.is_some()) {
                let data: Vec<u8> = std::mem::take(&mut pieces).into_iter().flatten().flatten().collect();
                if data.len() != size || !hash_ok(&data, &ih) { g.fail = Some(Fail::Bad); return g; }
                g.info = Some(data);
                if hp_tx.is_none() || o.rescue.is_some() || their_hp == 0 || o.hp_targets == 0 { return g; }
                linger_until = Some(Instant::now() + o.hp_wait);
            }
        } else if m[1] == OUR_PEX {
            let Some(d) = decode(&m[2..]) else { continue };
            let added = d.get(b"added").and_then(|x| x.bytes()).unwrap_or(&[]);
            let flags = d.get(b"added.f").and_then(|x| x.bytes()).unwrap_or(&[]);
            for (i, a) in compact4(added).enumerate() {
                g.pex.push((a, flags.get(i).copied().unwrap_or(0)));
            }
            let added6 = d.get(b"added6").and_then(|x| x.bytes()).unwrap_or(&[]);
            let flags6 = d.get(b"added6.f").and_then(|x| x.bytes()).unwrap_or(&[]);
            for (i, a) in compact6(added6).enumerate() {
                g.pex.push((a, flags6.get(i).copied().unwrap_or(0)));
            }
            if g.info.is_none() && g.fail.is_some() { // the PEX we lingered for
                let (Some(tx), Some(_), true) = (&hp_tx, &o.rescue, their_hp > 0) else { return g };
                // it is connected to these; the ones flagged as holepunch-capable first
                let mut v: Vec<(SocketAddr, u8)> = g.pex.clone();
                v.sort_by_key(|x| x.1 & 0x08 == 0);
                if !introduce(&mut s, their_hp, v.into_iter().map(|x| x.0), 2 * o.hp_targets, &mut asked, tx).await { return g; }
            }
        } else if m[1] == OUR_HP {
            if let (Some(tx), Some((typ, a, err))) = (&hp_tx, hp_parse(&m[2..])) {
                match typ {
                    1 => { let _ = tx.send(HpEv::Connect(a)); }
                    2 => { let _ = tx.send(HpEv::Error(a, err)); }
                    _ => {}
                }
            }
        }
        // holepunch: after metadata, ask this peer to introduce us to PEX peers it marks as holepunch-capable
        if g.info.is_some() && o.rescue.is_none() && their_hp > 0 && hp_sent < o.hp_targets {
            if let Some(tx) = &hp_tx {
                let cands: Vec<SocketAddr> = g.pex.iter().filter(|(_, f)| f & 0x08 != 0).map(|(a, _)| *a).skip(hp_sent).take(o.hp_targets - hp_sent).collect();
                for a in cands {
                    if send_ext(&mut s, their_hp, &hp_msg(0, a)).await.is_none() { return g; }
                    let _ = tx.send(HpEv::Rendezvous(a));
                    hp_sent += 1;
                }
            }
        }
    }
}

fn text(d: &B, k: &str) -> Option<String> {
    let v = d.get(format!("{k}.utf-8").as_bytes()).or_else(|| d.get(k.as_bytes()))?;
    Some(String::from_utf8_lossy(v.bytes()?).into_owned())
}

/// Walks a BEP 52 file tree: (path, length) and the pieces root of every file.
fn walk(n: &B, pre: &str, out: &mut Vec<(String, i64)>, roots: &mut Vec<(String, String)>) {
    if let B::D(kv) = n {
        for (k, v) in kv {
            if k.is_empty() {
                out.push((pre.to_string(), v.get(b"length").and_then(|x| x.int()).unwrap_or(0)));
                if let Some(r) = v.get(b"pieces root").and_then(|x| x.bytes()) {
                    roots.push((pre.to_string(), r.iter().map(|b| format!("{b:02x}")).collect()));
                }
            } else {
                let ks = String::from_utf8_lossy(k);
                let p = if pre.is_empty() { ks.into_owned() } else { format!("{pre}/{ks}") };
                walk(v, &p, out, roots);
            }
        }
    }
}

/// Is it the info of this hash? In the DHT and at trackers a v2 torrent goes by the first 20 bytes of its SHA-256 (BEP 52).
pub fn hash_ok(info: &[u8], ih: &[u8; 20]) -> bool {
    Sha1::digest(info)[..] == ih[..] || sha2::Sha256::digest(info)[..20] == ih[..]
}

pub fn parse(info: &[u8]) -> Option<Meta> {
    let d = decode(info)?;
    let name = text(&d, "name")?;
    let piece_len = d.get(b"piece length").and_then(|x| x.int()).unwrap_or(0);
    let mut files = vec![];
    if let Some(fl) = d.get(b"files").and_then(|x| x.list()) {
        for f in fl {
            let len = f.get(b"length").and_then(|x| x.int()).unwrap_or(0);
            let p = f.get(b"path.utf-8").or_else(|| f.get(b"path")).and_then(|x| x.list()).unwrap_or(&[]);
            let path: Vec<String> = p.iter().filter_map(|x| x.bytes()).map(|b| String::from_utf8_lossy(b).into_owned()).collect();
            files.push((path.join("/"), len));
        }
    } else if let Some(fv2) = d.get(b"file tree") {
        // v2-only torrent: walk the file tree
        walk(fv2, "", &mut files, &mut vec![]);
    } else {
        files.push((name.clone(), d.get(b"length").and_then(|x| x.int()).unwrap_or(0)));
    }
    // hybrid torrents carry the v2 file tree too: roots by path, in the order of files
    let mut roots = vec![];
    if let Some(ft) = d.get(b"file tree") {
        let mut rs = vec![];
        walk(ft, "", &mut vec![], &mut rs);
        if !rs.is_empty() {
            let m: std::collections::HashMap<String, String> = rs.into_iter().collect();
            // single-file v2: the tree's only path is the torrent name
            roots = files.iter().map(|(p, _)| m.get(p).or_else(|| if files.len() == 1 { m.values().next() } else { None }).cloned().unwrap_or_default()).collect();
        }
    }
    Some(Meta { name, piece_len, files, roots })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A peer with n pieces: volley - how many requests it answers of those that come together; refuses the nth piece once.
    async fn peer(mut s: tokio::io::DuplexStream, info: Vec<u8>, volley: usize, mut refuse: Option<usize>) {
        let mut b = vec![];
        let far = || Instant::now() + Duration::from_secs(1000);
        let hs = format!("d1:md11:ut_metadatai7ee13:metadata_sizei{}ee", info.len());
        send_ext(&mut s, 0, hs.as_bytes()).await.unwrap();
        loop {
            let mut got = vec![];
            match read_msg(&mut s, &mut b, far()).await { In::Msg(m) => got.push(m), _ => return }
            while let In::Msg(m) = read_msg(&mut s, &mut b, Instant::now() + Duration::from_millis(50)).await { got.push(m); }
            for m in got.into_iter().filter(|m| m[1] == 7).take(volley) {
                let i = decode(&m[2..]).unwrap().get(b"piece").unwrap().int().unwrap() as usize;
                if refuse == Some(i) { refuse = None; send_ext(&mut s, OUR_UT, format!("d8:msg_typei2e5:piecei{i}ee").as_bytes()).await.unwrap(); continue; }
                let mut p = format!("d8:msg_typei1e5:piecei{i}e10:total_sizei{}ee", info.len()).into_bytes();
                p.extend_from_slice(&info[i * 16384..((i + 1) * 16384).min(info.len())]);
                send_ext(&mut s, OUR_UT, &p).await.unwrap();
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn metadata_comes_from_peers_that_forget_or_refuse_requests() {
        let info: Vec<u8> = (0..16384 * 5 + 77).map(|i| (i % 251) as u8).collect();
        let ih: [u8; 20] = Sha1::digest(&info).into();
        for (volley, refuse) in [(100, None), (1, None), (2, Some(3)), (100, Some(4))] {
            let o = Opts { early: false, fast: false, idle: Duration::from_secs(6), pex_wait: Duration::ZERO, hp_targets: 0, no_meta: false, rescue: None, hp_wait: Duration::ZERO, long: None };
            let (a, b) = tokio::io::duplex(1 << 20);
            tokio::spawn(peer(b, info.clone(), volley, refuse));
            let g = session_after(a, ih, [0, 0, 0, 0, 0, 0x10, 0, 0], Instant::now() + Duration::from_secs(15), &o, None).await;
            assert!(g.info.as_ref() == Some(&info), "volley {volley}, refuses {refuse:?}: {:?}", g.fail.is_some());
        }
    }
}
