//! BEP 44 mutable items over the BitTorrent DHT, used as a BEP 46 pointer: a collector signs
//! {"ih": <infohash of its newest index snapshot>} with its ed25519 key; anyone who knows the public key finds the
//! newest snapshot without any server. Blocking, IPv4, own UDP socket (separate from the crawler's).
use crate::bencode::{decode, B};
use ed25519_dalek::{Signer, Verifier};
use std::collections::{HashMap, BTreeMap, HashSet};
use std::net::{SocketAddr, ToSocketAddrs, UdpSocket};
use std::time::{Duration, Instant};

/// DHT nodes to start from besides the routers (IPv4), set by the program that knows some.
pub static SEEDS: std::sync::Mutex<Vec<SocketAddr>> = std::sync::Mutex::new(vec![]);

const ROUTERS: [&str; 4] = ["router.bittorrent.com:6881", "dht.transmissionbt.com:6881", "router.utorrent.com:6881", "dht.libtorrent.org:25401"];

fn bs(o: &mut Vec<u8>, s: &[u8]) { o.extend(format!("{}:", s.len()).bytes()); o.extend_from_slice(s); }

/// Canonical bencode of a decoded value (valid DHT values are canonical, so this gives back their bytes).
pub fn enc(v: &B, o: &mut Vec<u8>) {
    match v {
        B::I(x) => o.extend(format!("i{x}e").bytes()),
        B::S(s) => bs(o, s),
        B::L(l) => { o.push(b'l'); for x in l { enc(x, o); } o.push(b'e'); }
        B::D(d) => { o.push(b'd'); for (k, x) in d { bs(o, k); enc(x, o); } o.push(b'e'); }
    }
}

/// The bytes a BEP 44 signature covers.
pub fn sign_buf(salt: &[u8], seq: i64, v: &[u8]) -> Vec<u8> {
    let mut o = vec![];
    if !salt.is_empty() { o.extend_from_slice(b"4:salt"); bs(&mut o, salt); }
    o.extend(format!("3:seqi{seq}e1:v").bytes());
    o.extend_from_slice(v);
    o
}

pub fn target(k: &[u8; 32], salt: &[u8]) -> [u8; 20] {
    use sha1::Digest;
    let mut h = sha1::Sha1::new();
    h.update(k);
    h.update(salt);
    h.finalize().into()
}

fn xor(a: &[u8; 20], b: &[u8; 20]) -> [u8; 20] { let mut o = [0u8; 20]; for i in 0..20 { o[i] = a[i] ^ b[i]; } o }

fn q_get(id: &[u8; 20], t: &[u8; 20]) -> Vec<u8> {
    let mut o = b"d1:ad2:id".to_vec();
    bs(&mut o, id);
    o.extend_from_slice(b"6:target");
    bs(&mut o, t);
    o.extend_from_slice(b"e1:q3:get1:t2:gt1:y1:qe");
    o
}

#[allow(clippy::too_many_arguments)]
fn q_put(id: &[u8; 20], token: &[u8], k: &[u8; 32], salt: &[u8], seq: i64, sig: &[u8; 64], v: &[u8]) -> Vec<u8> {
    let mut o = b"d1:ad2:id".to_vec();
    bs(&mut o, id);
    o.extend_from_slice(b"1:k");
    bs(&mut o, k);
    if !salt.is_empty() { o.extend_from_slice(b"4:salt"); bs(&mut o, salt); }
    o.extend(format!("3:seqi{seq}e3:sig").bytes());
    bs(&mut o, sig);
    o.extend_from_slice(b"5:token");
    bs(&mut o, token);
    o.extend_from_slice(b"1:v");
    o.extend_from_slice(v);
    o.extend_from_slice(b"e1:q3:put1:t2:pt1:y1:qe");
    o
}

/// A verified item: seq and the bencoded value.
#[derive(Clone, Debug)]
pub struct Item { pub seq: i64, pub v: Vec<u8> }

/// Iterative get towards target(k, salt): the closest responders (with their write tokens) and the newest valid item.
fn walk(sock: &UdpSocket, id: &[u8; 20], k: &[u8; 32], salt: &[u8], secs: u64, quick: bool) -> (Vec<(SocketAddr, Vec<u8>)>, Option<Item>) {
    let t = target(k, salt);
    let vk = ed25519_dalek::VerifyingKey::from_bytes(k).ok();
    let mut cand: BTreeMap<[u8; 20], SocketAddr> = BTreeMap::new();
    let mut asked: HashSet<SocketAddr> = HashSet::new();
    let mut resp: BTreeMap<[u8; 20], (SocketAddr, Vec<u8>)> = BTreeMap::new();
    let mut best: Option<Item> = None;
    for r in ROUTERS {
        if let Ok(a) = r.to_socket_addrs() { for x in a.filter(|x| x.is_ipv4()) { asked.insert(x); let _ = sock.send_to(&q_get(id, &t), x); } }
    }
    let end = Instant::now() + Duration::from_secs(secs);
    let mut last_send = Instant::now();
    let mut found_at: Option<Instant> = None;
    let mut buf = [0u8; 2048];
    while Instant::now() < end {
        // a reader stops soon after the first valid item (the wait lets a newer seq arrive); a writer needs the full walk
        if quick && found_at.is_some_and(|t| t.elapsed() > Duration::from_millis(1500)) { break; }
        // next wave: the 8 closest not yet asked, while they can still beat the 8th closest responder
        if last_send.elapsed() > Duration::from_millis(400) {
            let kth = resp.keys().nth(7).copied();
            let wave: Vec<SocketAddr> = cand.iter().filter(|(d, a)| !asked.contains(*a) && kth.map_or(true, |k| **d < k)).take(8).map(|(_, a)| *a).collect();
            if wave.is_empty() && last_send.elapsed() > Duration::from_millis(1500) { break; }
            for a in wave { asked.insert(a); let _ = sock.send_to(&q_get(id, &t), a); }
            last_send = Instant::now();
        }
        sock.set_read_timeout(Some(Duration::from_millis(100))).ok();
        let Ok((n, from)) = sock.recv_from(&mut buf) else { continue };
        let Some(m) = decode(&buf[..n]) else { continue };
        let Some(r) = m.get(b"r") else { continue };
        if let Some(nodes) = r.get(b"nodes").and_then(|x| x.bytes()) {
            for c in nodes.chunks_exact(26) {
                let nid: [u8; 20] = c[..20].try_into().unwrap();
                let a = SocketAddr::from(([c[20], c[21], c[22], c[23]], u16::from_be_bytes([c[24], c[25]])));
                if a.port() != 0 { cand.entry(xor(&nid, &t)).or_insert(a); }
            }
        }
        if let (Some(rid), Some(tok)) = (r.get(b"id").and_then(|x| x.bytes()), r.get(b"token").and_then(|x| x.bytes())) {
            if let Ok(rid) = <[u8; 20]>::try_from(rid) { resp.insert(xor(&rid, &t), (from, tok.to_vec())); }
        }
        // an item: valid only with our key and a good signature
        if let (Some(v), Some(seq), Some(sig), Some(rk)) = (r.get(b"v"), r.get(b"seq").and_then(|x| x.int()), r.get(b"sig").and_then(|x| x.bytes()), r.get(b"k").and_then(|x| x.bytes())) {
            if rk == k && sig.len() == 64 {
                let mut vb = vec![];
                enc(v, &mut vb);
                let s = ed25519_dalek::Signature::from_bytes(sig.try_into().unwrap());
                if vk.as_ref().is_some_and(|vk| vk.verify(&sign_buf(salt, seq, &vb), &s).is_ok()) && best.as_ref().map_or(true, |b| seq > b.seq) {
                    best = Some(Item { seq, v: vb });
                    found_at.get_or_insert(Instant::now());
                }
            }
        }
    }
    (resp.into_values().take(8).collect(), best)
}

fn sock() -> std::io::Result<UdpSocket> { UdpSocket::bind("0.0.0.0:0") }

/// The newest item stored under the key (and salt), if any node near it has one.
pub fn get(k: &[u8; 32], salt: &[u8], secs: u64) -> Option<Item> {
    let id: [u8; 20] = rand::random();
    walk(&sock().ok()?, &id, k, salt, secs, true).1
}

/// Stores v (bencoded) under the signing key; seq is raised above any seq already stored. Returns (seq, acks).
pub fn put(seed: &[u8; 32], salt: &[u8], seq: i64, v: &[u8], secs: u64) -> std::io::Result<(i64, usize)> {
    let sk = ed25519_dalek::SigningKey::from_bytes(seed);
    let k = sk.verifying_key().to_bytes();
    let s = sock()?;
    let id: [u8; 20] = rand::random();
    let (near, cur) = walk(&s, &id, &k, salt, secs, false);
    let seq = cur.map_or(seq, |c| if c.v == v { c.seq.max(seq) } else { (c.seq + 1).max(seq) });
    let sig = sk.sign(&sign_buf(salt, seq, v)).to_bytes();
    for (a, tok) in &near { let _ = s.send_to(&q_put(&id, tok, &k, salt, seq, &sig, v), a); }
    // acks: answers of type r to our puts
    let mut acks = 0;
    let end = Instant::now() + Duration::from_secs(3);
    let mut buf = [0u8; 2048];
    s.set_read_timeout(Some(Duration::from_millis(200))).ok();
    while Instant::now() < end && acks < near.len() {
        if let Ok((n, _)) = s.recv_from(&mut buf) {
            if let Some(m) = decode(&buf[..n]) {
                if m.get(b"t").and_then(|x| x.bytes()) == Some(b"pt") && m.get(b"r").is_some() { acks += 1; }
            }
        }
    }
    Ok((seq, acks))
}

/// Nodes that answered earlier lookups: later ones start from them instead of the bootstrap routers.
static GOOD: std::sync::Mutex<Vec<([u8; 20], SocketAddr)>> = std::sync::Mutex::new(Vec::new());

/// Does anyone share this infohash? Some(true) as soon as a trustworthy node returns a peer, Some(false) when the closest
/// nodes answered and none has one, None when too few nodes answered to tell (no network, blocked UDP).
/// Many DHT nodes return peers for any infohash, so a node that names peers is asked at once for a decoy (the same
/// infohash with a random tail, which nobody can have announced): peers for the decoy too mean its answer is worthless.
pub fn alive(ih: &[u8; 20], secs: u64) -> Option<bool> {
    let s = sock().ok()?;
    let id: [u8; 20] = rand::random();
    let query = |ih: &[u8; 20], tid: &[u8; 2]| {
        let mut q = b"d1:ad2:id".to_vec();
        bs(&mut q, &id);
        q.extend_from_slice(b"9:info_hash");
        bs(&mut q, ih);
        q.extend_from_slice(b"e1:q9:get_peers1:t2:");
        q.extend_from_slice(tid);
        q.extend_from_slice(b"1:y1:qe");
        q
    };
    let q = query(ih, b"gp");
    let mut decoy = *ih;
    for b in decoy[8..].iter_mut() { *b = rand::random(); }
    let dq = query(&decoy, b"dq");
    // nodes that named peers and have not answered the decoy yet
    let mut claims: HashMap<SocketAddr, Instant> = HashMap::new();
    let mut cand: BTreeMap<[u8; 20], SocketAddr> = GOOD.lock().unwrap().iter().map(|(n, a)| (xor(n, ih), *a)).collect();
    let mut asked: HashSet<SocketAddr> = HashSet::new();
    let mut resp: BTreeMap<[u8; 20], SocketAddr> = BTreeMap::new();
    if cand.len() < 50 {
        // nodes known from crawling: the public routers often don't answer
        { use rand::seq::SliceRandom; for a in SEEDS.lock().unwrap().choose_multiple(&mut rand::thread_rng(), 40) { let _ = s.send_to(&q, a); } }
        for r in ROUTERS { if let Ok(a) = r.to_socket_addrs() { for x in a.filter(|x| x.is_ipv4()) { let _ = s.send_to(&q, x); } } }
    }
    s.set_read_timeout(Some(Duration::from_millis(100))).ok();
    let end = Instant::now() + Duration::from_secs(secs);
    let mut last: Option<Instant> = None;
    let mut buf = [0u8; 2048];
    while Instant::now() < end {
        if last.map_or(true, |t| t.elapsed() > Duration::from_millis(400)) {
            let kth = resp.keys().nth(7).copied();
            let wave: Vec<SocketAddr> = cand.iter().filter(|(d, a)| !asked.contains(*a) && kth.map_or(true, |k| **d < k)).take(12).map(|(_, a)| *a).collect();
            claims.retain(|_, t| t.elapsed() < Duration::from_millis(1500));
            if wave.is_empty() && claims.is_empty() && resp.len() >= 8 && last.is_some_and(|t| t.elapsed() > Duration::from_millis(1500)) { break; }
            if !wave.is_empty() || last.is_none() { last = Some(Instant::now()); }
            for a in wave { asked.insert(a); let _ = s.send_to(&q, a); }
        }
        let Ok((n, from)) = s.recv_from(&mut buf) else { continue };
        let Some(m) = decode(&buf[..n]) else { continue };
        let Some(r) = m.get(b"r") else { continue };
        let peers = r.get(b"values").and_then(|x| x.list()).is_some_and(|v| v.iter().any(|p| p.bytes().is_some_and(|b| b.len() == 6 || b.len() == 18)));
        if m.get(b"t").and_then(|x| x.bytes()) == Some(b"dq") {
            if claims.remove(&from).is_some() && !peers { return Some(true); }
            continue;
        }
        if peers { claims.insert(from, Instant::now()); let _ = s.send_to(&dq, from); }
        for c in r.get(b"nodes").and_then(|x| x.bytes()).unwrap_or(&[]).chunks_exact(26) {
            let nid: [u8; 20] = c[..20].try_into().unwrap();
            let a = SocketAddr::from(([c[20], c[21], c[22], c[23]], u16::from_be_bytes([c[24], c[25]])));
            if a.port() != 0 { cand.entry(xor(&nid, ih)).or_insert(a); }
        }
        if let Some(rid) = r.get(b"id").and_then(|x| x.bytes()).and_then(|x| <[u8; 20]>::try_from(x).ok()) {
            resp.insert(xor(&rid, ih), from);
            let mut g = GOOD.lock().unwrap();
            if g.len() < 2000 { g.push((rid, from)); } else { let i = rand::random::<usize>() % 2000; g[i] = (rid, from); }
        }
    }
    (resp.len() >= 8).then_some(false)
}
