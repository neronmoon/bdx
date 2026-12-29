//! A small DHT client (BEP 5) on the port of the node: finds and announces, stores nothing, so it says "ro" (BEP 43).
//! It is the way to the first acquaintance; everything else nodes learn from each other.
use crate::Net;
use bdx_index::bencode::B;
use std::collections::{HashMap, HashSet};
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::Instant;

const ROUTERS: [&str; 5] = ["router.bittorrent.com:6881", "dht.transmissionbt.com:6881", "router.utorrent.com:6881", "dht.libtorrent.org:25401", "dht.aelitis.com:6881"];
const ALPHA: usize = 16;
const K: usize = 8;
const KNOWN: usize = 2000;
/// A node silent for longer holds no place in a lookup, though its late answer still counts.
const SOON: Duration = Duration::from_millis(500);
const PATIENT: Duration = Duration::from_millis(1500);

pub type Key = [u8; 20];

pub struct Dht {
    net: Weak<Net>,
    id: Key,
    asked: Mutex<HashMap<u16, (SocketAddr, oneshot::Sender<B>)>>,
    nodes: Mutex<HashMap<SocketAddr, Key>>,
    file: Option<PathBuf>,
    first: Vec<String>,
    /// Copies of the index to tell of; empty: we are not asked.
    offers: Mutex<Vec<B>>,
    /// Questions sent so far.
    pub sent: std::sync::atomic::AtomicU64,
}

/// What a node answers about the torrents it has (BEP 51).
pub struct Samples { pub hashes: Vec<Key>, pub nodes: Vec<(Key, SocketAddr)>, pub interval: Duration }

fn xor(a: &Key, b: &Key) -> Key { std::array::from_fn(|i| a[i] ^ b[i]) }

fn v4(c: &[u8]) -> Option<SocketAddr> {
    let c: [u8; 6] = c.try_into().ok()?;
    let ip = Ipv4Addr::new(c[0], c[1], c[2], c[3]);
    let port = u16::from_be_bytes([c[4], c[5]]);
    (port > 0 && !ip.is_unspecified() && !ip.is_multicast() && !ip.is_broadcast()).then_some((ip, port).into())
}

/// Forgets a question that nobody waits for any more.
struct Asked<'a>(&'a Dht, u16);
impl Drop for Asked<'_> { fn drop(&mut self) { self.0.asked.lock().unwrap().remove(&self.1); } }

/// What a lookup brings.
#[derive(Default)]
struct Looked { found: Vec<SocketAddr>, tokens: Vec<(SocketAddr, Vec<u8>)>, nodes: Vec<(Key, SocketAddr)>, /// who named which peers
    who: Vec<(SocketAddr, Vec<SocketAddr>)> }

impl Dht {
    /// file: nodes of the last run; first: whom to ask when there are none (the usual routers if empty).
    pub fn start(net: &Arc<Net>, file: Option<PathBuf>, first: Vec<String>) -> Arc<Dht> {
        let saved = file.as_ref().and_then(|p| std::fs::read(p).ok()).unwrap_or_default();
        let nodes = saved.chunks_exact(26).filter_map(|c| Some((v4(&c[20..])?, c[..20].try_into().ok()?))).collect();
        let first = if first.is_empty() { ROUTERS.map(String::from).to_vec() } else { first };
        let d = Arc::new(Dht { net: Arc::downgrade(net), id: rand::random(), asked: Default::default(), nodes: Mutex::new(nodes), file, first, offers: Default::default(), sent: Default::default() });
        let mut rx = net.take_dht();
        let w = Arc::downgrade(&d);
        tokio::spawn(async move { while let Some((from, b)) = rx.recv().await { let Some(d) = w.upgrade() else { return }; d.heard(from, &b); } });
        let w = Arc::downgrade(&d);
        tokio::spawn(async move {
            // the table is filled from all over the space
            for i in 0..16u8 { let Some(d) = w.upgrade() else { return }; let mut t: Key = rand::random(); t[0] = i << 4 | t[0] & 15; d.lookup(t, false, Duration::from_secs(4)).await; }
            loop { if let Some(d) = w.upgrade() { d.save(); } else { return } tokio::time::sleep(Duration::from_secs(600)).await; }
        });
        d
    }

    pub fn len(&self) -> usize { self.nodes.lock().unwrap().len() }
    pub fn is_empty(&self) -> bool { self.len() == 0 }

    pub fn save(&self) {
        let (Some(p), b) = (&self.file, self.nodes.lock().unwrap().iter().filter_map(|(a, id)| {
            let SocketAddr::V4(a) = a else { return None };
            Some([&id[..], &a.ip().octets(), &a.port().to_be_bytes()].concat())
        }).collect::<Vec<_>>()) else { return };
        // too few: we are offline, the old list is better
        if b.len() >= 50 { let t = p.with_extension("new"); if std::fs::write(&t, b.concat()).is_ok() { let _ = std::fs::rename(t, p); } }
    }

    fn heard(&self, from: SocketAddr, b: &[u8]) {
        let Ok((m, _)) = B::prefix(b) else { return };
        match m.get("y").and_then(|y| y.bytes()) {
            Some(b"r") => {
                let Some(t) = m.get("t").and_then(|t| t.bytes()).and_then(|t| Some(u16::from_be_bytes(t.try_into().ok()?))) else { return };
                let tx = {
                    let mut a = self.asked.lock().unwrap();
                    if a.get(&t).is_none_or(|x| x.0 != from) { return; }
                    a.remove(&t).unwrap().1
                };
                let Some(id) = m.get("r").and_then(|r| r.get("id")).and_then(|i| i.bytes()).and_then(|i| i.try_into().ok()) else { return };
                { let mut n = self.nodes.lock().unwrap(); if n.len() < KNOWN || n.contains_key(&from) { n.insert(from, id); } }
                // how it sees us (BEP 42)
                if let (Some(a), Some(n)) = (m.get("ip").and_then(|i| i.bytes()).and_then(v4), self.net.upgrade()) { n.outside(from, a); }
                if let B::Dict(mut d) = m { if let Some(r) = d.remove(&b"r"[..]) { let _ = tx.send(r); } }
            }
            Some(b"q") if m.get("q").and_then(|q| q.bytes()) == Some(b"ping") => {
                let Some(t) = m.get("t").filter(|t| t.bytes().is_some_and(|t| t.len() <= 16)) else { return };
                let r = B::dict([("r", B::dict([("id", B::str(self.id))])), ("t", t.clone()), ("y", B::str("r"))]);
                if let Some(n) = self.net.upgrade() { let _ = n.send_dht(from, &r.encode()); }
            }
            // where copies of the index are, for those who cannot speak QUIC
            Some(b"q") if m.get("q").and_then(|q| q.bytes()) == Some(b"bdx_mirrors") => {
                let Some(t) = m.get("t").filter(|t| t.bytes().is_some_and(|t| t.len() <= 16)) else { return };
                let mut l = self.offers.lock().unwrap().clone();
                if l.is_empty() { return; }
                // never longer than the question: with a forged address of the sender nobody is flooded through us
                loop {
                    let r = B::dict([("r", B::dict([("id", B::str(self.id)), ("mirrors", B::List(l.clone()))])), ("t", t.clone()), ("y", B::str("r"))]).encode();
                    if r.len() <= b.len() { if let Some(n) = self.net.upgrade() { let _ = n.send_dht(from, &r); } return; }
                    if l.pop().is_none() { return; }
                }
            }
            _ => {}
        }
    }

    pub fn offer(&self, l: Vec<B>) { *self.offers.lock().unwrap() = l; }

    /// Cards of copies, from those announced under this key; nothing in them is checked yet.
    pub async fn mirrors(self: &Arc<Self>, key: Key) -> Vec<B> {
        let mut run = tokio::task::JoinSet::new();
        for a in self.find(key, false, Duration::from_secs(8)).await.into_iter().take(16) {
            let d = self.clone();
            run.spawn(async move { d.ask(a, "bdx_mirrors", B::dict([("pad", B::Bytes(vec![0; 1100]))])).await });
        }
        let mut v = vec![];
        while let Some(r) = run.join_next().await { if let Ok(Some(r)) = r { v.extend(r.get("mirrors").and_then(|l| l.list()).unwrap_or(&[]).iter().take(16).cloned()); } }
        v
    }

    async fn ask(&self, to: SocketAddr, q: &str, mut a: B) -> Option<B> {
        a.set("id", B::str(self.id));
        let (tx, rx) = oneshot::channel();
        let t = { let mut m = self.asked.lock().unwrap(); if m.len() > 60000 { return None; } let t = loop { let t = rand::random(); if !m.contains_key(&t) { break t; } }; m.insert(t, (to, tx)); t };
        let _asked = Asked(self, t);
        let m = B::dict([("a", a), ("q", B::str(q)), ("ro", B::Int(1)), ("t", B::str(t.to_be_bytes())), ("y", B::str("q"))]);
        self.sent.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.net.upgrade()?.send_dht(to, &m.encode()).ok()?;
        let r = tokio::time::timeout(PATIENT, rx).await.ok().and_then(|r| r.ok());
        if r.is_none() { self.nodes.lock().unwrap().remove(&to); }
        r
    }

    async fn start_from(&self, t: &Key) -> Vec<([u8; 20], SocketAddr)> {
        let mut v: Vec<_> = self.nodes.lock().unwrap().iter().map(|(a, id)| (xor(id, t), *a)).collect();
        v.sort();
        v.truncate(64);
        if v.len() < 16 {
            let mut run = tokio::task::JoinSet::new();
            for r in self.first.clone() { run.spawn(async move { tokio::time::timeout(Duration::from_secs(3), tokio::net::lookup_host(r)).await.ok()?.ok().map(|i| i.filter(|a| a.is_ipv4()).collect::<Vec<_>>()) }); }
            while let Some(r) = run.join_next().await { if let Ok(Some(l)) = r { v.extend(l.into_iter().map(|a| ([0xff; 20], a))); } }
        }
        v
    }

    /// Who is announced under a key; with announce we are too, on the nodes closest to it.
    pub async fn find(self: &Arc<Self>, key: Key, announce: bool, limit: Duration) -> Vec<SocketAddr> {
        let Looked { found, tokens, .. } = self.lookup(key, true, limit).await;
        if announce {
            for (a, tok) in tokens.into_iter().take(K) {
                let d = self.clone();
                // the port is the one they see: our router may have changed it
                let port = d.net.upgrade().map_or(1, |n| n.port());
                let b = B::dict([("implied_port", B::Int(1)), ("info_hash", B::str(key)), ("port", B::Int(port as i64)), ("token", B::Bytes(tok))]);
                tokio::spawn(async move { if d.ask(a, "announce_peer", b.clone()).await.is_none() { d.ask(a, "announce_peer", b).await; } });
            }
        }
        found
    }

    /// Nodes closest to a place.
    pub async fn near(self: &Arc<Self>, target: Key, limit: Duration) -> Vec<(Key, SocketAddr)> { self.lookup(target, false, limit).await.nodes }

    /// How many peers there are; None: the DHT did not answer, which says nothing about the torrent.
    /// Many nodes name peers for any hash at all. So each that did is asked about a hash that nobody can have announced, the same
    /// one with a random tail; peers for that too mean that its answer is worth nothing.
    pub async fn count(self: &Arc<Self>, key: Key, limit: Duration) -> Option<usize> {
        let l = self.lookup(key, true, limit).await;
        let mut run = tokio::task::JoinSet::new();
        for (a, named) in l.who {
            let me = self.clone();
            let mut decoy = key;
            for b in &mut decoy[8..] { *b = rand::random(); }
            run.spawn(async move {
                let q = B::dict([("info_hash", B::str(decoy))]);
                let r = match me.ask(a, "get_peers", q.clone()).await { Some(r) => Some(r), None => me.ask(a, "get_peers", q).await };
                (named, r.map(|r| r.get("values").and_then(|v| v.list()).is_some_and(|v| !v.is_empty())))
            });
        }
        let (mut good, mut unsure) = (HashSet::new(), false);
        while let Some(r) = run.join_next().await { match r { Ok((named, Some(false))) => good.extend(named), Ok((_, None)) => unsure = true, _ => {} } }
        // one that named peers and then fell silent may have been honest
        (!good.is_empty() || !unsure && !l.nodes.is_empty() && l.nodes.len() >= K.min(self.len())).then_some(good.len())
    }

    /// Peers that this one node knows.
    pub async fn peers_at(&self, node: SocketAddr, ih: Key) -> Vec<SocketAddr> {
        let r = self.ask(node, "get_peers", B::dict([("info_hash", B::str(ih))])).await;
        r.as_ref().and_then(|r| r.get("values")).and_then(|v| v.list()).unwrap_or(&[]).iter().filter_map(|v| v4(v.bytes()?)).collect()
    }

    pub async fn samples(&self, node: SocketAddr, target: Key) -> Option<Samples> {
        let r = self.ask(node, "sample_infohashes", B::dict([("target", B::str(target))])).await?;
        Some(Samples {
            hashes: r.get("samples").and_then(|s| s.bytes()).unwrap_or(&[]).chunks_exact(20).take(100).map(|c| c.try_into().unwrap()).collect(),
            nodes: r.get("nodes").and_then(|n| n.bytes()).unwrap_or(&[]).chunks_exact(26).take(32).filter_map(|c| Some((c[..20].try_into().unwrap(), v4(&c[20..])?))).collect(),
            interval: Duration::from_secs(r.get("interval").and_then(|i| i.int()).unwrap_or(0).clamp(0, 21600) as u64),
        })
    }

    async fn lookup(self: &Arc<Self>, target: Key, peers: bool, limit: Duration) -> Looked {
        let mut who = vec![];
        let mut cand = self.start_from(&target).await;
        let end = Instant::now() + limit;
        let (mut asked, mut found, mut had) = (HashSet::new(), vec![], HashSet::new());
        let mut answered: Vec<(Key, SocketAddr, Option<Vec<u8>>)> = vec![];
        let mut out: HashMap<SocketAddr, (Instant, Key)> = HashMap::new();
        let mut run = tokio::task::JoinSet::new();
        loop {
            cand.sort();
            cand.dedup_by(|a, b| a.1 == b.1);
            answered.sort();
            let kth = answered.get(K - 1).map(|x| x.0);
            let near = |d: &Key| kth.is_none_or(|k| *d < k);
            let now = Instant::now();
            let busy = out.values().filter(|x| now - x.0 < SOON).count();
            let next: Vec<_> = cand.iter().filter(|c| !asked.contains(&c.1) && near(&c.0)).take(ALPHA.saturating_sub(busy)).copied().collect();
            let more = !next.is_empty();
            for (d, a) in next {
                asked.insert(a);
                out.insert(a, (now, d));
                let me = self.clone();
                run.spawn(async move { (a, if peers { me.ask(a, "get_peers", B::dict([("info_hash", B::str(target))])).await } else { me.ask(a, "find_node", B::dict([("target", B::str(target))])).await }) });
            }
            let wait = if kth.is_some() { SOON } else { PATIENT };
            if now >= end || !more && !out.values().any(|x| near(&x.1) && now - x.0 < wait) { break; }
            let wake = out.values().flat_map(|x| [x.0 + SOON, x.0 + PATIENT]).filter(|t| *t > now).min().unwrap_or(end).min(end);
            let (a, r) = match tokio::time::timeout_at(wake, run.join_next()).await { Ok(Some(Ok(x))) => x, Ok(None) => break, _ => continue };
            out.remove(&a);
            let Some(r) = r else { continue };
            if let Some(id) = r.get("id").and_then(|x| x.bytes()).and_then(|x| Key::try_from(x).ok()) { answered.push((xor(&id, &target), a, r.get("token").and_then(|t| t.bytes()).map(|t| t.to_vec()))); }
            for c in r.get("nodes").and_then(|n| n.bytes()).unwrap_or(&[]).chunks_exact(26).take(32) {
                if let Some(na) = v4(&c[20..]).filter(|a| !asked.contains(a)) { cand.push((xor(&c[..20].try_into().unwrap(), &target), na)); }
            }
            let named: Vec<SocketAddr> = r.get("values").and_then(|v| v.list()).unwrap_or(&[]).iter().filter_map(|v| v4(v.bytes()?)).collect();
            if !named.is_empty() { who.push((a, named.clone())); }
            for p in named { if had.insert(p) { found.push(p); } }
        }
        run.detach_all();
        answered.sort();
        let nodes = answered.iter().map(|a| (xor(&a.0, &target), a.1)).collect();
        Looked { found, tokens: answered.into_iter().filter_map(|(_, a, t)| Some((a, t?))).collect(), nodes, who }
    }
}
