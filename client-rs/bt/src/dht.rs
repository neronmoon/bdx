//! DHT client (BEP 5): iterative get_peers over a small table of known nodes, which is saved between runs.
//! Answers pings only; it does not store or announce anything.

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
const ALPHA: usize = 8;
const K: usize = 8;
const MAX_NODES: usize = 3000;

pub struct Dht {
    sock: Arc<UdpSocket>,
    id: [u8; 20],
    pending: Mutex<HashMap<u16, oneshot::Sender<B>>>,
    next_tid: Mutex<u16>,
    /// known good nodes: address -> (node id, last reply)
    nodes: Mutex<HashMap<SocketAddr, ([u8; 20], Instant)>>,
    save: Option<PathBuf>,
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
                               next_tid: Mutex::new(rand::random()), nodes: Mutex::new(HashMap::new()), save });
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
        Ok(d)
    }

    pub fn node_count(&self) -> usize { self.nodes.lock().unwrap().len() }

    fn save_nodes(&self) {
        let Some(p) = &self.save else { return };
        let mut v: Vec<_> = self.nodes.lock().unwrap().iter().map(|(a, (_, t))| (*t, *a)).collect();
        v.sort_by(|a, b| b.0.cmp(&a.0));
        let s: String = v.iter().take(500).map(|(_, a)| format!("{a}\n")).collect();
        let _ = std::fs::write(p, s);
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
        if self.sock.send_to(&m, to).await.is_err() {
            self.pending.lock().unwrap().remove(&tid);
            return None;
        }
        let r = tokio::time::timeout(timeout, rx).await.ok().and_then(|r| r.ok());
        if r.is_none() {
            self.pending.lock().unwrap().remove(&tid);
            self.nodes.lock().unwrap().remove(&to);
        }
        let r = r?;
        match r { B::D(_) => { let mut r = r; take_r(&mut r) } _ => None }
    }

    async fn seeds(&self) -> Vec<SocketAddr> {
        let mut v: Vec<SocketAddr> = vec![];
        if let Some(p) = &self.save {
            if let Ok(s) = std::fs::read_to_string(p) { v.extend(s.lines().filter_map(|l| l.trim().parse::<SocketAddr>().ok())); }
        }
        for r in ROUTERS {
            if let Ok(Ok(it)) = tokio::time::timeout(Duration::from_secs(3), tokio::net::lookup_host(*r)).await {
                v.extend(it.filter(|a| a.is_ipv4()));
            }
        }
        v
    }

    async fn bootstrap(self: Arc<Self>) {
        let seeds = self.seeds().await;
        let me = self.id;
        // find_node toward our own id and a few random ids fills the table
        for target in [me, rand::random(), rand::random()] {
            self.lookup(target, false, &seeds, None, Duration::from_secs(6)).await;
        }
        self.save_nodes();
    }

    /// Peers of an infohash, sent to tx as they come; ends after the search settles or the time limit.
    pub async fn get_peers(self: &Arc<Self>, ih: [u8; 20], tx: mpsc::UnboundedSender<SocketAddr>, limit: Duration) {
        let mut start: Vec<SocketAddr> = self.closest(&ih, 64);
        if start.len() < 16 { start.extend(self.seeds().await); }
        self.lookup(ih, true, &start, Some(tx), limit).await;
    }

    fn closest(&self, t: &[u8; 20], n: usize) -> Vec<SocketAddr> {
        let nodes = self.nodes.lock().unwrap();
        let mut v: Vec<_> = nodes.iter().map(|(a, (id, _))| (xor(id, t), *a)).collect();
        v.sort();
        v.into_iter().take(n).map(|x| x.1).collect()
    }

    async fn lookup(self: &Arc<Self>, target: [u8; 20], peers: bool, start: &[SocketAddr],
                    tx: Option<mpsc::UnboundedSender<SocketAddr>>, limit: Duration) {
        let end = Instant::now() + limit;
        // candidates by distance; unknown ids (seeds) sort first with distance zero... use max so known ones lead
        let mut cand: Vec<([u8; 20], SocketAddr)> = start.iter().map(|a| {
            let id = self.nodes.lock().unwrap().get(a).map(|x| x.0);
            (id.map(|i| xor(&i, &target)).unwrap_or([0u8; 20]), *a)
        }).collect();
        let mut asked: HashSet<SocketAddr> = HashSet::new();
        let mut answered: Vec<([u8; 20], SocketAddr)> = vec![];
        let mut sent_peers: HashSet<SocketAddr> = HashSet::new();
        let mut inflight = tokio::task::JoinSet::new();
        loop {
            cand.sort();
            cand.dedup_by(|a, b| a.1 == b.1);
            // stop when the K closest answered nodes are closer than every unasked candidate
            answered.sort();
            let kth = answered.get(K - 1).map(|x| x.0);
            let next: Vec<_> = cand.iter().filter(|c| !asked.contains(&c.1) && kth.map_or(true, |k| c.0 < k)).take(ALPHA).cloned().collect();
            for (_, a) in next {
                if inflight.len() >= ALPHA { break; }
                asked.insert(a);
                let me = self.clone();
                inflight.spawn(async move {
                    let (q, key) = if peers { ("get_peers", "info_hash") } else { ("find_node", "target") };
                    (a, me.query(a, q, &[(key, &target)], Duration::from_millis(1500)).await)
                });
            }
            if inflight.is_empty() || Instant::now() >= end { break; }
            let Ok(Some(Ok((a, r)))) = tokio::time::timeout_at(end, inflight.join_next()).await else { break };
            let Some(r) = r else { continue };
            if let Some(id) = r.get(b"id").and_then(|x| x.bytes()).and_then(|x| <[u8; 20]>::try_from(x).ok()) {
                answered.push((xor(&id, &target), a));
            }
            if let Some(n) = r.get(b"nodes").and_then(|x| x.bytes()) {
                for (id, na) in compact_nodes(n) {
                    if !asked.contains(&na) { cand.push((xor(&id, &target), na)); }
                }
            }
            if let (Some(tx), Some(vals)) = (&tx, r.get(b"values").and_then(|x| x.list())) {
                for v in vals {
                    if let Some(p) = v.bytes().and_then(compact_peer) {
                        if sent_peers.insert(p) && tx.send(p).is_err() { return; }
                    }
                }
            }
        }
    }
}

fn take_r(m: &mut B) -> Option<B> {
    if let B::D(v) = m {
        let i = v.iter().position(|(k, _)| k == b"r")?;
        return Some(v.swap_remove(i).1);
    }
    None
}
