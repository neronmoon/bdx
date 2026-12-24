//! The index read over BitTorrent, for when no HTTP mirror answers: the publisher's newest manifest is found through the
//! DHT (a BEP 44/46 item signed with its key), segments and dictionaries are torrents. Only the pieces a search needs
//! are downloaded, and every piece is checked against its SHA-1 before a byte of it is used.

use anyhow::{anyhow, bail, Result};
use bt::bencode::{bstr, B};
use bt::{Info, Torrent};
use sha1::{Digest, Sha1};
use std::collections::{BTreeMap, HashSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::time::Instant;

const ROUTERS: [&str; 4] = ["router.bittorrent.com:6881", "dht.transmissionbt.com:6881", "router.utorrent.com:6881", "dht.libtorrent.org:25401"];
/// Longest wait for a torrent's metadata, and for one piece.
const META_WAIT: Duration = Duration::from_secs(40);
const PIECE_WAIT: Duration = Duration::from_secs(40);

/// One BitTorrent session per process, on its own runtime (callers are blocking threads, or threads of another runtime).
struct Node { rt: tokio::runtime::Runtime, ses: Arc<bt::Session>, cache: PathBuf }

fn node() -> Result<Arc<Node>> {
    static N: Mutex<Option<Arc<Node>>> = Mutex::new(None);
    let mut n = N.lock().unwrap();
    if let Some(n) = &*n { return Ok(n.clone()); }
    let cache = std::env::var_os("BDX_P2P_CACHE").map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|h| PathBuf::from(h).join(".cache/bdx/index")))
        .ok_or_else(|| anyhow!("no cache directory"))?;
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).thread_name("bdx-p2p").enable_all().build()?;
    let c = cache.clone();
    let ses = wait_on(&rt, async move { bt::Session::start(c, 0).await })??;
    let x = Arc::new(Node { rt, ses, cache });
    *n = Some(x.clone());
    Ok(x)
}

/// Runs a future on the runtime and blocks this thread for the result (block_on would panic inside another runtime).
fn wait_on<T: Send + 'static>(rt: &tokio::runtime::Runtime, f: impl std::future::Future<Output = T> + Send + 'static) -> Result<T> {
    let (tx, rx) = std::sync::mpsc::sync_channel(1);
    rt.spawn(async move { let _ = tx.send(f.await); });
    rx.recv().map_err(|_| anyhow!("p2p task failed"))
}

/// One piece, verified. The library hands out blocks before the piece check, so the check is made here.
async fn piece(t: &Arc<Torrent>, info: &Info, p: u32) -> Result<Vec<u8>> {
    let end = Instant::now() + PIECE_WAIT;
    let (a, len) = (p as u64 * info.piece_len, info.piece_size(p));
    loop {
        let mut buf = vec![0u8; len as usize];
        for (fi, f) in info.files.iter().enumerate() {
            let (s, e) = (a.max(f.offset), (a + len).min(f.offset + f.len));
            if s >= e { continue; }
            let r = t.reader(fi);
            let mut at = s;
            while at < e {
                let left = end.saturating_duration_since(Instant::now());
                if left.is_zero() { bail!("piece {p}: no peer sent it in time"); }
                let n = r.read(at - f.offset, &mut buf[(at - a) as usize..(e - a) as usize], left).await?;
                if n == 0 { bail!("piece {p}: short file"); }
                at += n as u64;
            }
        }
        if <[u8; 20]>::from(Sha1::digest(&buf)) == info.hashes[p as usize] { return Ok(buf); }
        // the library drops a bad piece too and asks other peers for it
        if Instant::now() >= end { bail!("piece {p}: only bad copies"); }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Bytes [off, off + len) (None: to the end) of a file of the torrent; path None is the only file.
async fn read(t: Arc<Torrent>, path: Option<String>, off: u64, len: Option<u64>) -> Result<Vec<u8>> {
    let info = t.wait_info(META_WAIT).await.ok_or_else(|| anyhow!("no peer gave the metadata of {}", bt::hex(&t.ih)))?;
    let f = match &path {
        None => info.files.first(),
        Some(p) => { let full = format!("{}/{p}", info.name); info.files.iter().find(|f| f.path == full) }
    }.ok_or_else(|| anyhow!("{}: no file {path:?}", bt::hex(&t.ih)))?.clone();
    let a = f.offset + off.min(f.len);
    let z = len.map_or(f.offset + f.len, |l| (a + l).min(f.offset + f.len));
    if a >= z { return Ok(vec![]); }
    let mut js = tokio::task::JoinSet::new();
    let (p0, p1) = ((a / info.piece_len) as u32, ((z - 1) / info.piece_len) as u32);
    let mut got: BTreeMap<u32, Vec<u8>> = BTreeMap::new();
    let mut next = p0;
    while next <= p1 || !js.is_empty() {
        while next <= p1 && js.len() < 8 {
            let (t, i, p) = (t.clone(), info.clone(), next);
            js.spawn(async move { piece(&t, &i, p).await.map(|b| (p, b)) });
            next += 1;
        }
        let (p, b) = js.join_next().await.unwrap()??;
        got.insert(p, b);
    }
    let mut out = Vec::with_capacity((z - a) as usize);
    for (p, b) in got {
        let s = p as u64 * info.piece_len;
        out.extend_from_slice(&b[(a.max(s) - s) as usize..(z.min(s + b.len() as u64) - s) as usize]);
    }
    Ok(out)
}

/// Where a remote's files are in the swarms: its segment's torrent and the feed's dictionary torrent.
#[derive(Clone, Default)]
pub struct Swarm {
    pub seg: Option<[u8; 20]>,
    pub dicts: Option<[u8; 20]>,
    /// peers to try besides those of the DHT and trackers
    pub peers: Vec<SocketAddr>,
}

impl Swarm {
    /// Like Remote::get. Absolute names are dictionaries: ".../dicts/<torrent name>/<file>".
    pub fn get(&self, name: &str, off: u64, len: Option<u64>) -> Result<Vec<u8>> {
        let (ih, path) = match name.starts_with('/') {
            true => (self.dicts, name.rsplit('/').next().unwrap_or_default().to_string()),
            false => (self.seg, name.to_string()),
        };
        fetch(ih.ok_or_else(|| anyhow!("{name}: the manifest lists no torrent for it"))?, Some(path), off, len, &self.peers)
    }
}

fn fetch(ih: [u8; 20], path: Option<String>, off: u64, len: Option<u64>, peers: &[SocketAddr]) -> Result<Vec<u8>> {
    let n = node()?;
    let (ses, peers) = (n.ses.clone(), peers.to_vec());
    wait_on(&n.rt, async move {
        let t = ses.torrent(ih);
        t.add_peers(peers);
        read(t, path, off, len).await
    })?
}

/// Removes cached torrents (segments since merged away) that are not in `keep`.
pub fn prune(keep: &HashSet<[u8; 20]>) {
    let Ok(n) = node() else { return };
    for e in std::fs::read_dir(&n.cache).into_iter().flatten().flatten() {
        if let Some(ih) = e.file_name().to_str().and_then(bt::unhex) {
            if !keep.contains(&ih) { let _ = std::fs::remove_dir_all(e.path()); }
        }
    }
}

/// The publisher's newest manifest snapshot, without any server: DHT item of its key -> snapshot torrent -> JSON
/// (the caller checks the manifest's own signature).
pub fn manifest(pk: &[u8; 32], peers: &[SocketAddr]) -> Result<Vec<u8>> {
    let n = node()?;
    let (ses, k) = (n.ses.clone(), *pk);
    let ih = wait_on(&n.rt, async move { pointer(&ses.dht, &k, Duration::from_secs(20)).await })?
        .ok_or_else(|| anyhow!("the DHT has no snapshot pointer of this key"))?;
    fetch(ih, None, 0, None, peers)
}

/// BEP 44 get of {"ih": <20 bytes>} signed by k: the newest valid item seen on the way to the closest nodes.
async fn pointer(dht: &Arc<bt::dht::Dht>, k: &[u8; 32], limit: Duration) -> Option<[u8; 20]> {
    let vk = ed25519_dalek::VerifyingKey::from_bytes(k).ok()?;
    let target: [u8; 20] = Sha1::digest(k).into();
    let dist = |id: &[u8]| -> [u8; 20] { std::array::from_fn(|i| id[i] ^ target[i]) };
    let mut cand: BTreeMap<([u8; 20], SocketAddr), ()> = BTreeMap::new();
    for r in ROUTERS {
        if let Ok(Ok(it)) = tokio::time::timeout(Duration::from_secs(3), tokio::net::lookup_host(r)).await {
            for a in it.filter(|a| a.is_ipv4()) { cand.insert(([0xff; 20], a), ()); }
        }
    }
    let mut asked: HashSet<SocketAddr> = HashSet::new();
    let mut answered: Vec<[u8; 20]> = vec![];
    let mut best: Option<(i64, [u8; 20])> = None;
    let mut end = Instant::now() + limit;
    let mut js = tokio::task::JoinSet::new();
    loop {
        answered.sort();
        let kth = answered.get(7).copied();
        let next: Vec<SocketAddr> = cand.keys().filter(|(d, a)| !asked.contains(a) && kth.map_or(true, |k| *d < k))
            .take(12usize.saturating_sub(js.len())).map(|x| x.1).collect();
        for a in next {
            asked.insert(a);
            let d = dht.clone();
            js.spawn(async move { d.query(a, "get", &[("target", &target)], Duration::from_millis(1500)).await });
        }
        let Ok(Some(r)) = tokio::time::timeout_at(end, js.join_next()).await else { break };
        let Ok(Some(r)) = r else { continue };
        if let Some(id) = r.get(b"id").and_then(|x| x.bytes()).filter(|x| x.len() == 20) { answered.push(dist(id)); }
        for c in r.get(b"nodes").and_then(|x| x.bytes()).unwrap_or(&[]).chunks_exact(26) {
            let a = SocketAddr::from(([c[20], c[21], c[22], c[23]], u16::from_be_bytes([c[24], c[25]])));
            if a.port() != 0 { cand.insert((dist(&c[..20]), a), ()); }
        }
        if let Some((seq, ih)) = item(&r, k, &vk) {
            if best.map_or(true, |b| seq > b.0) { best = Some((seq, ih)); }
            // a moment more, in case another node has a newer one
            end = end.min(Instant::now() + Duration::from_millis(1500));
        }
    }
    best.map(|b| b.1)
}

/// (seq, ih) of a reply that carries a correctly signed pointer.
fn item(r: &B, k: &[u8; 32], vk: &ed25519_dalek::VerifyingKey) -> Option<(i64, [u8; 20])> {
    use ed25519_dalek::Verifier;
    if r.get(b"k")?.bytes()? != k { return None; }
    let ih: [u8; 20] = r.get(b"v")?.get(b"ih")?.bytes()?.try_into().ok()?;
    let seq = r.get(b"seq")?.int()?;
    let sig: [u8; 64] = r.get(b"sig")?.bytes()?.try_into().ok()?;
    let mut m = format!("3:seqi{seq}e1:vd").into_bytes();
    bstr(&mut m, b"ih");
    bstr(&mut m, &ih);
    m.push(b'e');
    vk.verify(&m, &ed25519_dalek::Signature::from_bytes(&sig)).ok()?;
    Some((seq, ih))
}
