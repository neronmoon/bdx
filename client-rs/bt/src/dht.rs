//! DHT client (BEP 5): iterative get_peers over a small table of known nodes, which is saved between runs.
//! Announces our port on the nodes closest to an infohash (so peers can find us); answers pings only, stores nothing.

use crate::bencode::{bstr, decode, B};
use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant;

const ROUTERS: &[&str] = &["router.bittorrent.com:6881", "dht.transmissionbt.com:6881", "router.utorrent.com:6881",
                           "dht.libtorrent.org:25401", "dht.aelitis.com:6881"];
const ALPHA: usize = 16;
const K: usize = 8;
const MAX_NODES: usize = 3000;
/// Nodes kept between runs: with many of them a lookup starts next to its target.
const SAVED: usize = 2000;
/// Most replies come within this. A node silent for longer holds no place in a lookup, though its late reply still counts.
const SOON: Duration = Duration::from_millis(500);
/// When a node is given up.
const PATIENT: Duration = Duration::from_millis(1500);

pub struct Dht {
    sock: Arc<UdpSocket>,
    id: [u8; 20],
    pending: Mutex<HashMap<u16, oneshot::Sender<B>>>,
    next_tid: Mutex<u16>,
    /// known good nodes: address -> (node id, last reply)
    nodes: Mutex<HashMap<SocketAddr, ([u8; 20], Instant)>>,
    save: Option<PathBuf>,
    born: Instant,
}

fn xor(a: &[u8; 20], b: &[u8; 20]) -> [u8; 20] {
    let mut o = [0u8; 20];
    for i in 0..20 { o[i] = a[i] ^ b[i]; }
    o
}

fn compact_nodes(b: &[u8]) -> Vec<([u8; 20], SocketAddr)> {
    b.chunks_exact(26).filter_map(|c| {
        let id: [u8; 20] = c[..20].try_into().ok()?;
        let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(c[20], c[21], c[22], c[23])), u16::from_be_bytes([c[24], c[25]]));
        (a.port() != 0).then_some((id, a))
    }).collect()
}

pub fn compact_peer(c: &[u8]) -> Option<SocketAddr> {
    if c.len() != 6 { return None; }
    let a = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(c[0], c[1], c[2], c[3])), u16::from_be_bytes([c[4], c[5]]));
    (a.port() != 0).then_some(a)
}

impl Dht {
    /// Binds the UDP socket, loads saved nodes and bootstraps in the background.
    pub async fn start(port: u16, save: Option<PathBuf>) -> std::io::Result<Arc<Dht>> {
        let sock = match UdpSocket::bind(("0.0.0.0", port)).await {
            Ok(s) => s,
            Err(_) => UdpSocket::bind(("0.0.0.0", 0)).await?,
        };
        let d = Arc::new(Dht { sock: Arc::new(sock), id: rand::random(), pending: Mutex::new(HashMap::new()),
                               next_tid: Mutex::new(rand::random()), nodes: Mutex::new(HashMap::new()), save, born: Instant::now() });
        // as good as known until they fail to answer
        { let mut n = d.nodes.lock().unwrap(); for (a, id) in d.saved() { if let Some(id) = id { n.insert(a, (id, Instant::now())); } } }
        let r = d.clone();
        tokio::spawn(async move { r.recv_loop().await });
        let b = d.clone();
        tokio::spawn(async move { b.bootstrap().await });
        let s = d.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(60)).await;
                s.save_nodes();
            }
        });
        // a few questions now and then, also when nothing is searched for: so we know whether we are online
        let s = d.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(20)).await;
                let mut to: Vec<SocketAddr> = s.nodes.lock().unwrap().keys().copied().collect();
                for _ in 0..to.len().min(8) {
                    let a = to.swap_remove(rand::random::<u32>() as usize % to.len());
                    let s = s.clone();
                    tokio::spawn(async move { let t: [u8; 20] = rand::random(); s.query(a, "find_node", &[("target", &t)], Duration::from_secs(3)).await; });
                }
            }
        });
        Ok(d)
    }

    /// Nodes that answered in the last quarter of an hour, and how long ago the last answer came.
    pub fn alive(&self) -> (usize, Option<Duration>) {
        let n = self.nodes.lock().unwrap();
        // those of the last run count from their first answer in this one
        let heard = || n.values().map(|x| x.1).filter(|t| t.duration_since(self.born) > Duration::from_millis(50));
        (heard().filter(|t| t.elapsed() < Duration::from_secs(900)).count(), heard().max().map(|t| t.elapsed()))
    }

    pub fn node_count(&self) -> usize { self.nodes.lock().unwrap().len() }

    fn save_nodes(&self) {
        let Some(p) = &self.save else { return };
        let mut v: Vec<_> = self.nodes.lock().unwrap().iter().map(|(a, (id, t))| (*t, *a, *id)).collect();
        // too few to replace a good list: we are offline or have just started
        if v.len() < 100 && p.metadata().is_ok_and(|m| m.len() > 20_000) { return; }
        v.sort_by(|a, b| b.0.cmp(&a.0));
        let s: String = v.iter().take(SAVED).map(|(_, a, id)| format!("{a} {}\n", crate::hex(id))).collect();
        let _ = std::fs::write(p, s);
    }

    /// Nodes of the last run: address and, since they are saved too, id.
    fn saved(&self) -> Vec<(SocketAddr, Option<[u8; 20]>)> {
        let s = self.save.as_ref().and_then(|p| std::fs::read_to_string(p).ok()).unwrap_or_default();
        s.lines().filter_map(|l| { let mut w = l.split_whitespace(); Some((w.next()?.parse().ok()?, w.next().and_then(crate::unhex))) }).collect()
    }

    async fn recv_loop(self: Arc<Self>) {
        let mut buf = vec![0u8; 2048];
        loop {
            let Ok((n, from)) = self.sock.recv_from(&mut buf).await else { continue };
            let Some(m) = decode(&buf[..n]) else { continue };
            match m.get(b"y").and_then(|y| y.bytes()) {
                Some(b"r") | Some(b"e") => {
                    if let Some(id) = m.get(b"r").and_then(|r| r.get(b"id")).and_then(|x| x.bytes()) {
                        if let Ok(id) = <[u8; 20]>::try_from(id) {
                            let mut nodes = self.nodes.lock().unwrap();
                            if nodes.len() < MAX_NODES || nodes.contains_key(&from) { nodes.insert(from, (id, Instant::now())); }
                        }
                    }
                    let tid = m.get(b"t").and_then(|t| t.bytes()).filter(|t| t.len() == 2).map(|t| u16::from_be_bytes([t[0], t[1]]));
                    if let Some(tid) = tid {
                        if let Some(tx) = self.pending.lock().unwrap().remove(&tid) { let _ = tx.send(m); }
                    }
                }
                Some(b"q") if m.get(b"q").and_then(|q| q.bytes()) == Some(b"ping") => {
                    if let Some(t) = m.get(b"t").and_then(|t| t.bytes()) {
                        let mut out = b"d1:rd2:id20:".to_vec();
                        out.extend_from_slice(&self.id);
                        out.extend_from_slice(b"e1:t");
                        bstr(&mut out, t);
                        out.extend_from_slice(b"1:y1:re");
                        let _ = self.sock.send_to(&out, from).await;
                    }
                }
                _ => {}
            }
        }
    }

    /// One KRPC query; the reply dict ("r") or None after the timeout.
    pub async fn query(&self, to: SocketAddr, q: &str, args: &[(&str, &[u8])], timeout: Duration) -> Option<B> {
        let tid = { let mut t = self.next_tid.lock().unwrap(); *t = t.wrapping_add(1); *t };
        let mut m = b"d1:ad2:id20:".to_vec();
        m.extend_from_slice(&self.id);
        for (k, v) in args { bstr(&mut m, k.as_bytes()); bstr(&mut m, v); }
        m.extend_from_slice(b"e1:q");
        bstr(&mut m, q.as_bytes());
        m.extend_from_slice(b"1:t2:");
        m.extend_from_slice(&tid.to_be_bytes());
        m.extend_from_slice(b"1:y1:qe");
        let (tx, rx) = oneshot::channel();
        self.pending.lock().unwrap().insert(tid, tx);
        // also when the search is dropped halfway
        struct Asked<'a>(&'a Mutex<HashMap<u16, oneshot::Sender<B>>>, u16);
        impl Drop for Asked<'_> { fn drop(&mut self) { self.0.lock().unwrap().remove(&self.1); } }
        let _asked = Asked(&self.pending, tid);
        if self.sock.send_to(&m, to).await.is_err() { return None; }
        let r = tokio::time::timeout(timeout, rx).await.ok().and_then(|r| r.ok());
        if r.is_none() { self.nodes.lock().unwrap().remove(&to); }
        let r = r?;
        match r { B::D(_) => { let mut r = r; take_r(&mut r) } _ => None }
    }

    async fn seeds(&self) -> Vec<SocketAddr> {
        let mut v: Vec<SocketAddr> = vec![];
        v.extend(self.saved().into_iter().map(|x| x.0).take(100));
        for r in ROUTERS {
            if let Ok(Ok(it)) = tokio::time::timeout(Duration::from_secs(3), tokio::net::lookup_host(*r)).await {
                v.extend(it.filter(|a| a.is_ipv4()));
            }
        }
        v
    }

    async fn bootstrap(self: Arc<Self>) {
        let seeds = if self.node_count() < 100 { self.seeds().await } else { vec![] };
        // find_node toward our own id and toward ids all over the space fills the table
        let mut run = tokio::task::JoinSet::new();
        for i in 0..=16u8 {
            let mut target: [u8; 20] = if i == 16 { self.id } else { rand::random() };
            if i < 16 { target[0] = i << 4 | target[0] & 15; }
            let (me, mut start) = (self.clone(), seeds.clone());
            run.spawn(async move { start.extend(me.closest(&target, 32)); me.lookup(target, false, &start, None, Duration::from_secs(6)).await; });
        }
        while run.join_next().await.is_some() {}
        self.save_nodes();
    }

    /// Peers of an infohash, sent to tx as they come; ends after the search settles or the time limit.
    /// With a port, we are then announced as a peer on the closest nodes that answered.
    pub async fn get_peers(self: &Arc<Self>, ih: [u8; 20], tx: mpsc::UnboundedSender<SocketAddr>, limit: Duration, announce: Option<u16>) {
        let mut start: Vec<SocketAddr> = self.closest(&ih, 64);
        if start.len() < 16 { start.extend(self.seeds().await); }
        let toks = self.lookup(ih, true, &start, Some(tx), limit).await;
        let Some(port) = announce.filter(|p| *p != 0) else { return };
        for (a, tok) in toks.into_iter().take(12) {
            let me = self.clone();
            tokio::spawn(async move { me.announce(a, &ih, port, &tok).await });
        }
    }

    /// How many different peers the DHT knows for an infohash; None if no node answered. `so_far` is told the number as it
    /// grows. Dropping the future stops the search.
    pub async fn count_peers(self: &Arc<Self>, ih: [u8; 20], limit: Duration, so_far: impl Fn(usize)) -> Option<usize> {
        let mut start = self.closest(&ih, 64);
        if start.len() < 16 { start.extend(self.seeds().await); }
        let (tx, mut rx) = mpsc::unbounded_channel();
        let mut n = 0;
        let search = self.lookup(ih, true, &start, Some(tx), limit);
        tokio::pin!(search);
        let toks = loop {
            tokio::select! {
                biased;
                Some(_) = rx.recv() => { n += 1; while rx.try_recv().is_ok() { n += 1; } so_far(n); }
                t = &mut search => break t,
            }
        };
        while rx.try_recv().is_ok() { n += 1; }
        (n > 0 || !toks.is_empty()).then_some(n)
    }

    async fn announce(&self, to: SocketAddr, ih: &[u8; 20], port: u16, token: &[u8]) {
        let mut m = b"d1:ad2:id20:".to_vec();
        m.extend_from_slice(&self.id);
        m.extend_from_slice(b"9:info_hash20:");
        m.extend_from_slice(ih);
        m.extend_from_slice(format!("4:porti{port}e5:token").as_bytes());
        bstr(&mut m, token);
        m.extend_from_slice(b"e1:q13:announce_peer1:t2:an1:y1:qe");
        // UDP: twice, a lost announce costs us every peer that would have come from that node
        for _ in 0..2 { let _ = self.sock.send_to(&m, to).await; tokio::time::sleep(Duration::from_millis(700)).await; }
    }

    fn closest(&self, t: &[u8; 20], n: usize) -> Vec<SocketAddr> {
        let nodes = self.nodes.lock().unwrap();
        let mut v: Vec<_> = nodes.iter().map(|(a, (id, _))| (xor(id, t), *a)).collect();
        v.sort();
        v.into_iter().take(n).map(|x| x.1).collect()
    }

    async fn lookup(self: &Arc<Self>, target: [u8; 20], peers: bool, start: &[SocketAddr],
                    tx: Option<mpsc::UnboundedSender<SocketAddr>>, limit: Duration) -> Vec<(SocketAddr, Vec<u8>)> {
        let mut toks: HashMap<SocketAddr, Vec<u8>> = HashMap::new();
        let end = Instant::now() + limit;
        // candidates by distance; nodes of unknown ids are asked while there is nothing better
        let mut cand: Vec<([u8; 20], SocketAddr)> = {
            let nodes = self.nodes.lock().unwrap();
            start.iter().map(|a| (nodes.get(a).map_or([0xff; 20], |x| xor(&x.0, &target)), *a)).collect()
        };
        let mut asked: HashSet<SocketAddr> = HashSet::new();
        let mut answered: Vec<([u8; 20], SocketAddr)> = vec![];
        let mut sent_peers: HashSet<SocketAddr> = HashSet::new();
        let mut inflight = tokio::task::JoinSet::new();
        // asked and silent so far: since when, how close
        let mut out: HashMap<SocketAddr, (Instant, [u8; 20])> = HashMap::new();
        loop {
            cand.sort();
            cand.dedup_by(|a, b| a.1 == b.1);
            // stop when the K closest answered nodes are closer than every unasked candidate
            answered.sort();
            let kth = answered.get(K - 1).map(|x| x.0);
            let near = |d: &[u8; 20]| kth.is_none_or(|k| *d < k);
            let now = Instant::now();
            let busy = out.values().filter(|x| now - x.0 < SOON).count();
            let mut next: Vec<_> = cand.iter().filter(|c| !asked.contains(&c.1) && near(&c.0)).take(ALPHA + 1).cloned().collect();
            let more = next.len() > ALPHA.saturating_sub(busy);
            next.truncate(ALPHA.saturating_sub(busy));
            for (d, a) in next {
                asked.insert(a);
                out.insert(a, (now, d));
                let me = self.clone();
                inflight.spawn(async move {
                    let (q, key) = if peers { ("get_peers", "info_hash") } else { ("find_node", "target") };
                    (a, me.query(a, q, &[(key, &target)], PATIENT).await)
                });
            }
            // nobody closer is left to ask, and those asked have had their time
            let wait = if kth.is_some() { SOON } else { PATIENT };
            if now >= end || !more && !out.values().any(|x| near(&x.1) && now - x.0 < wait) { break; }
            let wake = out.values().flat_map(|x| [x.0 + SOON, x.0 + PATIENT]).filter(|t| *t > now).min().unwrap_or(end).min(end);
            let (a, r) = match tokio::time::timeout_at(wake, inflight.join_next()).await {
                Ok(Some(Ok(x))) => x,
                Ok(None) => break,
                _ => continue,
            };
            out.remove(&a);
            let Some(r) = r else { continue };
            if let Some(id) = r.get(b"id").and_then(|x| x.bytes()).and_then(|x| <[u8; 20]>::try_from(x).ok()) {
                answered.push((xor(&id, &target), a));
            }
            if let Some(t) = r.get(b"token").and_then(|x| x.bytes()) { toks.insert(a, t.to_vec()); }
            if let Some(n) = r.get(b"nodes").and_then(|x| x.bytes()) {
                for (id, na) in compact_nodes(n) {
                    if !asked.contains(&na) { cand.push((xor(&id, &target), na)); }
                }
            }
            if let (Some(tx), Some(vals)) = (&tx, r.get(b"values").and_then(|x| x.list())) {
                for v in vals {
                    if let Some(p) = v.bytes().and_then(compact_peer) {
                        if sent_peers.insert(p) && tx.send(p).is_err() { return vec![]; }
                    }
                }
            }
        }
        // the silent ones are still found out and forgotten
        inflight.detach_all();
        answered.sort();
        answered.into_iter().filter_map(|(_, a)| toks.remove(&a).map(|t| (a, t))).collect()
    }
}

fn take_r(m: &mut B) -> Option<B> {
    if let B::D(v) = m {
        let i = v.iter().position(|(k, _)| k == b"r")?;
        return Some(v.swap_remove(i).1);
    }
    None
}
