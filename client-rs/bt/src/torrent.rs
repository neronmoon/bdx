//! One torrent: metadata, piece and block state, the block picker, the sparse cache file and file readers.

use crate::bencode::{decode, B};
use crate::dht::Dht;
use crate::{hex, peer, tracker};
use sha1::{Digest, Sha1};
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::os::unix::fs::FileExt;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, Notify};
use tokio::time::Instant;

pub const BLOCK: u64 = 16 << 10;
/// bytes after a reader position whose pieces go first (set_ahead: larger for video)
static AHEAD: AtomicU64 = AtomicU64::new(8 << 20);

pub fn set_ahead(bytes: u64) { AHEAD.store(bytes, Ordering::Relaxed); }
/// blocks after a reader position that may be requested again from another peer when late
const URGENT: u64 = 1 << 20;
const MAX_CONNS: usize = 60;
const MAX_DIALS: usize = 80;
/// Dials in flight for the whole process: a stream group may open 30+ swarms, and a home NAT chokes on
/// thousands of half-open connections.
const MAX_DIALS_ALL: usize = 240;

fn all_dials() -> Arc<tokio::sync::Semaphore> {
    static S: std::sync::OnceLock<Arc<tokio::sync::Semaphore>> = std::sync::OnceLock::new();
    S.get_or_init(|| Arc::new(tokio::sync::Semaphore::new(MAX_DIALS_ALL))).clone()
}

#[derive(Clone, Debug)]
pub struct FileEntry { pub path: String, pub len: u64, pub offset: u64 }

pub struct Info {
    pub name: String,
    pub piece_len: u64,
    pub total: u64,
    pub hashes: Vec<[u8; 20]>,
    pub files: Vec<FileEntry>,
}

impl Info {
    pub fn parse(info: &[u8]) -> Option<Info> {
        let d = decode(info)?;
        let txt = |b: &B, k: &[u8]| b.get(k).and_then(|x| x.bytes()).map(|x| String::from_utf8_lossy(x).into_owned());
        let name = d.get(b"name.utf-8").and_then(|x| x.bytes()).map(|x| String::from_utf8_lossy(x).into_owned()).or_else(|| txt(&d, b"name"))?;
        let piece_len = d.get(b"piece length")?.int()? as u64;
        let p = d.get(b"pieces")?.bytes()?;
        if piece_len == 0 || p.len() % 20 != 0 { return None; }
        let hashes: Vec<[u8; 20]> = p.chunks_exact(20).map(|c| c.try_into().unwrap()).collect();
        let mut files = vec![];
        let mut off = 0u64;
        if let Some(fl) = d.get(b"files").and_then(|x| x.list()) {
            for f in fl {
                let len = f.get(b"length")?.int()?.max(0) as u64;
                let parts = f.get(b"path.utf-8").or_else(|| f.get(b"path"))?.list()?;
                let path: Vec<String> = parts.iter().filter_map(|x| x.bytes()).map(|x| String::from_utf8_lossy(x).into_owned()).collect();
                files.push(FileEntry { path: format!("{name}/{}", path.join("/")), len, offset: off });
                off += len;
            }
        } else {
            let len = d.get(b"length")?.int()?.max(0) as u64;
            files.push(FileEntry { path: name.clone(), len, offset: 0 });
            off = len;
        }
        if (off + piece_len - 1) / piece_len != hashes.len() as u64 { return None; }
        Some(Info { name, piece_len, total: off, hashes, files })
    }
    pub fn npieces(&self) -> u32 { self.hashes.len() as u32 }
    pub fn piece_size(&self, p: u32) -> u64 { (self.total - p as u64 * self.piece_len).min(self.piece_len) }
    pub fn nblocks(&self, p: u32) -> u32 { self.piece_size(p).div_ceil(BLOCK) as u32 }
    /// first and last piece of a file
    pub fn file_pieces(&self, f: usize) -> (u32, u32) {
        let e = &self.files[f];
        let last = if e.len == 0 { e.offset } else { e.offset + e.len - 1 };
        ((e.offset / self.piece_len) as u32, (last / self.piece_len) as u32)
    }
}

/// Download progress of a piece that is not complete yet.
struct Prog {
    recv: Vec<bool>,
    /// connection each block came from (to find a peer that sends bad data)
    from: Vec<u64>,
    nrecv: u32,
    /// (connection, when requested) per block
    req: Vec<Vec<(u64, Instant)>>,
}

pub struct ConnView {
    pub addr: SocketAddr,
    pub bits: Option<Vec<bool>>,
    pub have_all: bool,
    pub raw_bits: Option<Vec<u8>>,
    pub unchoked: bool,
    pub got: u64,
    pub outstanding: HashSet<(u32, u32)>,
    /// over uTP (our UDP endpoint is what it sees: it can relay holepunches for us)
    pub utp: bool,
    /// supports BEP 55 holepunch
    pub hp: bool,
    /// peers to ask it to introduce us to
    pub hp_queue: Vec<SocketAddr>,
}

impl ConnView {
    fn has(&self, p: u32) -> bool {
        self.have_all || self.bits.as_ref().map_or(false, |b| b.get(p as usize).copied().unwrap_or(false))
    }
    pub fn is_seed(&self, np: u32) -> bool {
        self.have_all || self.bits.as_ref().map_or(false, |b| b.len() == np as usize && b.iter().all(|x| *x))
    }
}

#[derive(Default)]
struct PeerRec { fails: u32, next_try: Option<Instant>, connected: bool, dialing: bool, mse: bool, tr: Option<peer::Tr>, hp: u8 }

pub struct St {
    pub info: Option<Arc<Info>>,
    pub meta_size: usize,
    pub meta_pieces: Vec<Option<Vec<u8>>>,
    have: Vec<bool>,
    nhave: u32,
    prog: HashMap<u32, Prog>,
    file_want: HashSet<usize>,
    heads: HashSet<usize>,
    /// pieces wanted only for a file head or tail: the block ranges wanted (end exclusive)
    limit: HashMap<u32, Vec<(u32, u32)>>,
    readers: HashMap<u64, u64>,
    plist: Option<(Vec<u32>, HashSet<u32>)>,
    peers: HashMap<SocketAddr, PeerRec>,
    pub conns: HashMap<u64, ConnView>,
    pub tracker_seeds: u32,
    /// peers that sent data failing the hash check: per piece (not asked for it again), strikes, and the banned ones.
    /// Music torrents often have seeders that retagged their files: the first and last pieces then fail.
    bad_from: HashMap<u32, HashSet<SocketAddr>>,
    strikes: HashMap<SocketAddr, u32>,
    /// pieces received in full at least once (verified or not): their bytes are on disk and playable
    received: HashSet<u32>,
    pub banned: HashSet<SocketAddr>,
    /// for each peer learned by PEX, the connections that told us about it (holepunch relays)
    relays: HashMap<SocketAddr, HashSet<u64>>,
    /// files shared with other torrents: file index -> (group, our member index)
    groups: HashMap<usize, (Arc<crate::group::Group>, usize)>,
    down: u64,
    rate: f64,
    rate_t: Instant,
    rate_b: u64,
    last_lookup: Option<Instant>,
}

pub struct Torrent {
    pub ih: [u8; 20],
    pub peer_id: [u8; 20],
    pub st: Mutex<St>,
    /// a block arrived (readers wait on it)
    pub data: Notify,
    /// priorities changed or metadata arrived (connections refill their requests)
    pub wake: Notify,
    dir: PathBuf,
    file: Mutex<Option<std::fs::File>>,
    dht: Arc<Dht>,
    next_id: AtomicU64,
    port: u16,
    pub utp: Option<Arc<crate::utp::Utp>>,
    peak_c: AtomicU64,
    peak_u: AtomicU64,
}

#[derive(Clone, Debug, Default)]
pub struct Status {
    pub meta: bool,
    pub peers: usize,
    pub seeds: usize,
    pub known: usize,
    pub tracker_seeds: u32,
    pub rate: f64,
    pub size: u64,
    pub have: u64,
    pub head: bool,
    pub name: String,
}

impl Torrent {
    pub fn new(ih: [u8; 20], peer_id: [u8; 20], cache: &std::path::Path, dht: Arc<Dht>, port: u16, utp: Option<Arc<crate::utp::Utp>>) -> Arc<Torrent> {
        let dir = cache.join(hex(&ih));
        let _ = std::fs::create_dir_all(&dir);
        let t = Arc::new(Torrent {
            ih, peer_id, data: Notify::new(), wake: Notify::new(), dir, file: Mutex::new(None), dht, port,
            next_id: AtomicU64::new(1), peak_c: AtomicU64::new(0), peak_u: AtomicU64::new(0), utp,
            st: Mutex::new(St { info: None, meta_size: 0, meta_pieces: vec![], have: vec![], nhave: 0, prog: HashMap::new(),
                file_want: HashSet::new(), heads: HashSet::new(), limit: HashMap::new(), readers: HashMap::new(), plist: None, peers: HashMap::new(),
                conns: HashMap::new(), tracker_seeds: 0, bad_from: HashMap::new(), strikes: HashMap::new(), received: HashSet::new(), banned: HashSet::new(), relays: HashMap::new(), groups: HashMap::new(), down: 0, rate: 0.0, rate_t: Instant::now(), rate_b: 0, last_lookup: None }),
        });
        // a cached torrent: metadata and verified pieces from an earlier run
        if let Ok(b) = std::fs::read(t.dir.join("info")) {
            if t.set_info(b) {
                if let Ok(h) = std::fs::read(t.dir.join("have")) {
                    let mut st = t.st.lock().unwrap();
                    for (i, x) in h.iter().enumerate() {
                        if *x == 1 && i < st.have.len() { st.have[i] = true; st.nhave += 1; }
                    }
                }
            }
        }
        let d = t.clone();
        tokio::spawn(async move { d.driver().await });
        t
    }

    pub fn info(&self) -> Option<Arc<Info>> { self.st.lock().unwrap().info.clone() }

    pub async fn wait_info(&self, limit: Duration) -> Option<Arc<Info>> {
        let end = Instant::now() + limit;
        loop {
            let n = self.wake.notified();
            tokio::pin!(n);
            n.as_mut().enable();
            if let Some(i) = self.info() { return Some(i); }
            if tokio::time::timeout_at(end, n).await.is_err() { return None; }
        }
    }

    /// Verified metadata from a peer (or the cache); false if it does not parse.
    pub fn set_info(&self, b: Vec<u8>) -> bool {
        let Some(info) = Info::parse(&b) else { return false };
        {
            let mut st = self.st.lock().unwrap();
            if st.info.is_some() { return true; }
            st.have = vec![false; info.hashes.len()];
            st.info = Some(Arc::new(info));
            st.plist = None;
            let np = st.info.as_ref().unwrap().npieces();
            for c in st.conns.values_mut() {
                if let Some(raw) = c.raw_bits.take() {
                    c.bits = Some((0..np).map(|i| raw.get(i as usize / 8).map_or(false, |x| x & (0x80 >> (i % 8)) != 0)).collect());
                }
            }
        }
        let _ = std::fs::write(self.dir.join("info"), &b);
        self.wake.notify_waiters();
        true
    }

    fn file(&self) -> std::io::Result<std::fs::File> {
        let mut f = self.file.lock().unwrap();
        if f.is_none() {
            *f = Some(std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(false).open(self.dir.join("data"))?);
        }
        f.as_ref().unwrap().try_clone()
    }

    // ---- wants ----

    /// Download a whole file (in order, after reader windows and heads).
    pub fn want_file(&self, f: usize) {
        let mut st = self.st.lock().unwrap();
        if st.file_want.insert(f) { st.plist = None; }
        drop(st);
        self.wake.notify_waiters();
    }

    /// Only the first and last HEAD bytes of a file: a play can start at once, and it shows the swarm is alive.
    pub fn want_head(&self, f: usize) {
        let mut st = self.st.lock().unwrap();
        if st.heads.insert(f) { st.plist = None; }
        drop(st);
        self.wake.notify_waiters();
    }

    pub fn status(&self, f: Option<usize>) -> Status {
        let mut st = self.st.lock().unwrap();
        let now = Instant::now();
        let dt = now.duration_since(st.rate_t).as_secs_f64();
        if dt > 1.0 {
            let r = (st.down - st.rate_b) as f64 / dt;
            st.rate = if st.rate == 0.0 { r } else { 0.5 * st.rate + 0.5 * r };
            st.rate_t = now;
            st.rate_b = st.down;
        }
        let mut s = Status { meta: st.info.is_some(), peers: st.conns.len(), known: st.peers.len(), tracker_seeds: st.tracker_seeds,
                             rate: st.rate, ..Default::default() };
        if let Some(info) = st.info.clone() {
            s.seeds = st.conns.values().filter(|c| c.is_seed(info.npieces())).count();
            if let Some(f) = f.filter(|f| *f < info.files.len()) {
                let e = &info.files[f];
                s.size = e.len;
                s.name = e.path.rsplit('/').next().unwrap_or("").to_string();
                let (a, b) = info.file_pieces(f);
                s.head = head_ranges(&info, f).iter().all(|&(p, b0, b1)| st.have[p as usize] || st.received.contains(&p)
                    || st.prog.get(&p).map_or(false, |x| (b0..b1).all(|b| x.recv.get(b as usize).copied().unwrap_or(false))));
                for p in a..=b {
                    if st.have[p as usize] {
                        let ps = p as u64 * info.piece_len;
                        let pe = ps + info.piece_size(p);
                        s.have += pe.min(e.offset + e.len).saturating_sub(ps.max(e.offset));
                    }
                }
            }
        }
        s
    }

    /// Remembers the peak connection and unchoke counts (for diag_kv).
    pub fn diag_peak(&self) {
        let st = self.st.lock().unwrap();
        let (c, u) = (st.conns.len() as u64, st.conns.values().filter(|c| c.unchoked).count() as u64);
        self.peak_c.fetch_max(c, Ordering::Relaxed);
        self.peak_u.fetch_max(u, Ordering::Relaxed);
    }

    /// Reach summary: known peers, peak connections and unchokes, MB of the file received, metadata.
    pub fn diag_kv(&self, f: usize, rate: f64) -> String {
        let st = self.st.lock().unwrap();
        let got = st.info.as_ref().map_or(0.0, |info| {
            let (a, b) = info.file_pieces(f.min(info.files.len() - 1));
            (a..=b).map(|p| if st.have[p as usize] { info.piece_size(p) } else { st.prog.get(&p).map_or(0, |x| x.nrecv as u64 * BLOCK) }).sum::<u64>() as f64 / 1048576.0
        });
        format!("meta={} known={} conns_peak={} unchoked_peak={} got_mb={:.1} rate={:.1}", st.info.is_some() as u8, st.peers.len(),
                self.peak_c.load(Ordering::Relaxed), self.peak_u.load(Ordering::Relaxed), got, rate / 1048576.0)
    }

    /// One line on why a file is slow: swarm, connections, who unchoked us, who has the file's pieces.
    pub fn diag(&self, f: usize) -> String {
        let st = self.st.lock().unwrap();
        let Some(info) = st.info.clone() else {
            return format!("no metadata; known {} conns {}", st.peers.len(), st.conns.len());
        };
        let (a, b) = info.file_pieces(f.min(info.files.len() - 1));
        let unch = st.conns.values().filter(|c| c.unchoked).count();
        let has_first = st.conns.values().filter(|c| c.has(a)).count();
        let has_file = st.conns.values().filter(|c| (a..=b).any(|p| c.has(p))).count();
        let unch_first = st.conns.values().filter(|c| c.unchoked && c.has(a)).count();
        let outst: usize = st.conns.values().map(|c| c.outstanding.len()).sum();
        let failed = st.peers.values().filter(|p| p.fails > 0 && !p.connected).count();
        let dialing = st.peers.values().filter(|p| p.dialing).count();
        let recv: u64 = (a..=b).map(|p| if st.have[p as usize] { info.piece_size(p) } else {
            st.prog.get(&p).map_or(0, |x| x.nrecv as u64 * BLOCK) }).sum();
        format!("known {} dialing {} failed {} | conns {} unchoked {} | have first piece {} (unchoked {}) any of file {} | in flight {} | file got {:.1}/{:.1} MB, piece {} KB",
                st.peers.len(), dialing, failed, st.conns.len(), unch, has_first, unch_first, has_file, outst,
                recv as f64 / 1048576.0, info.files[f].len as f64 / 1048576.0, info.piece_len >> 10)
    }

    // ---- priorities and the picker ----

    fn build_plist(st: &mut St) {
        let Some(info) = st.info.clone() else { st.plist = Some((vec![], HashSet::new())); return };
        let mut v = vec![];
        let mut seen = HashSet::new();
        let mut urgent = HashSet::new();
        let mut rs: Vec<_> = st.readers.iter().map(|(id, pos)| (*id, *pos)).collect();
        rs.sort();
        // where each wanted file is being read: the rest of the file goes from there, the skipped start last
        let mut read_at: HashMap<usize, u32> = HashMap::new();
        for (_, pos) in rs.iter().copied() {
            if let Some(f) = info.files.iter().position(|e| pos >= e.offset && pos < e.offset + e.len.max(1)) {
                read_at.entry(f).or_insert((pos / info.piece_len) as u32);
            }
        }
        for (_, pos) in rs {
            let f = info.files.iter().position(|e| pos >= e.offset && pos < e.offset + e.len.max(1)).unwrap_or(0);
            let (_, fl) = info.file_pieces(f);
            let a = (pos / info.piece_len) as u32;
            let b = (((pos + AHEAD.load(Ordering::Relaxed)) / info.piece_len) as u32).min(fl);
            for p in a..=b {
                if seen.insert(p) { v.push(p); }
            }
            for p in a..=(((pos + URGENT) / info.piece_len) as u32).min(fl) { urgent.insert(p); }
        }
        let mut heads: Vec<_> = st.heads.iter().copied().collect();
        heads.sort();
        let mut limit: HashMap<u32, Vec<(u32, u32)>> = HashMap::new();
        for f in heads {
            if f >= info.files.len() { continue; }
            for (p, b0, b1) in head_ranges(&info, f) {
                if seen.insert(p) { v.push(p); urgent.insert(p); limit.entry(p).or_default().push((b0, b1)); }
                else if let Some(l) = limit.get_mut(&p) { l.push((b0, b1)); }
            }
        }
        let mut fw: Vec<_> = st.file_want.iter().copied().collect();
        fw.sort();
        for f in fw {
            if f >= info.files.len() { continue; }
            let (a, b) = info.file_pieces(f);
            let from = read_at.get(&f).copied().unwrap_or(a).clamp(a, b);
            for p in (from..=b).chain(a..from) {
                if seen.insert(p) { v.push(p); } else { limit.remove(&p); }
            }
        }
        v.retain(|p| !st.have[*p as usize]);
        st.plist = Some((v, urgent));
        st.limit = limit;
    }

    /// Up to n blocks for a connection: pieces in priority order; within the urgent window a block
    /// requested from another peer more than a moment ago is requested again.
    pub fn pick(&self, conn: u64, n: usize) -> Vec<(u32, u32, u32)> {
        let mut st = self.st.lock().unwrap();
        let Some(info) = st.info.clone() else { return vec![] };
        if st.plist.is_none() { Self::build_plist(&mut st); }
        let (plist, urgent) = st.plist.clone().unwrap();
        let now = Instant::now();
        let mut out = vec![];
        let Some(c) = st.conns.get(&conn) else { return vec![] };
        if !c.unchoked || st.banned.contains(&c.addr) { return vec![]; }
        let has: Vec<bool> = plist.iter().map(|p| c.has(*p) && !st.bad_from.get(p).map_or(false, |s| s.contains(&c.addr))).collect();
        // urgency follows the readers as they move, not only where they were when priorities were built
        let rpos: Vec<u64> = st.readers.values().copied().collect();
        let near = |p: u32| { let a = p as u64 * info.piece_len; rpos.iter().any(|&r| a < r + URGENT && a + info.piece_len > r) };
        // shared files: (group, member, file start, file end) in torrent offsets
        let groups: Vec<(Arc<crate::group::Group>, usize, u64, u64)> = st.groups.iter()
            .filter_map(|(fi, (g, m))| info.files.get(*fi).map(|e| (g.clone(), *m, e.offset, e.offset + e.len))).collect();
        let mut imported: Vec<u32> = vec![];
        let file = if groups.is_empty() { None } else { self.file().ok() };
        for (i, &p) in plist.iter().enumerate() {
            if out.len() >= n { break; }
            if !has[i] || st.have[p as usize] { continue; }
            let nb = info.nblocks(p);
            st.prog.entry(p).or_insert_with(|| Prog { recv: vec![false; nb as usize], from: vec![0; nb as usize], nrecv: 0, req: vec![vec![]; nb as usize] });
            let urg = urgent.contains(&p) || near(p);
            let lim = st.limit.get(&p).cloned();
            let pr = st.prog.get_mut(&p).unwrap();
            for b in 0..nb {
                if out.len() >= n { break; }
                if let Some(l) = &lim { if !l.iter().any(|&(b0, b1)| b >= b0 && b < b1) { continue; } }
                let bi = b as usize;
                if pr.recv[bi] { continue; }
                // a block inside a shared file: copy it if another swarm brought it, leave it if another swarm is on it
                let ba = p as u64 * info.piece_len + b as u64 * BLOCK;
                let bz = ba + (info.piece_size(p) - b as u64 * BLOCK).min(BLOCK);
                let mut claim = None;
                if let Some((g, m, fs, _)) = groups.iter().find(|(_, _, fs, fe)| ba >= *fs && bz <= *fe) {
                    match g.cover(*m, ba - fs, bz - fs, urg) {
                        crate::group::Cover::Filled => {
                            // only the primary (member 0) keeps a copy: with 30 copies of a file the disk would hold it 30 times
                            if *m != 0 { continue; }
                            let mut buf = vec![0u8; (bz - ba) as usize];
                            if let Some(f) = &file {
                                if g.copy(ba - fs, &mut buf) && f.write_all_at(&buf, ba).is_ok() {
                                    pr.recv[bi] = true;
                                    pr.nrecv += 1;
                                    pr.req[bi].clear();
                                    if pr.nrecv == nb { imported.push(p); }
                                }
                            }
                            continue;
                        }
                        crate::group::Cover::Claimed => continue,
                        crate::group::Cover::Free => claim = Some((g.clone(), *m, ba - fs, bz - fs)),
                    }
                }
                let rq = &pr.req[bi];
                let take = if rq.is_empty() { true } else if urg && rq.len() < 3 && !rq.iter().any(|x| x.0 == conn) {
                    // late: the oldest request has waited long enough to try another peer
                    rq.iter().all(|x| now.duration_since(x.1) > Duration::from_millis(1200))
                } else { false };
                if take {
                    if let Some((g, m, a, z)) = claim { g.claim(m, a, z); }
                    pr.req[bi].push((conn, now));
                    let len = (info.piece_size(p) - b as u64 * BLOCK).min(BLOCK) as u32;
                    out.push((p, b * BLOCK as u32, len));
                }
            }
        }
        if let Some(c) = st.conns.get_mut(&conn) {
            for (p, off, _) in &out { c.outstanding.insert((*p, off / BLOCK as u32)); }
        }
        for p in &imported { st.received.insert(*p); }
        drop(st);
        // pieces completed from other swarms' bytes: our own hashes check them
        for p in imported { self.verify(&info, p); }
        out
    }

    /// Leaves a group (its bytes did not match): stops downloading that file.
    pub fn group_detach(&self, fi: usize) {
        let mut st = self.st.lock().unwrap();
        st.groups.remove(&fi);
        st.file_want.remove(&fi);
        st.plist = None;
    }

    /// Joins a file of this torrent to a group (the same file in other torrents).
    pub fn group_attach(&self, fi: usize, g: Arc<crate::group::Group>, m: usize) {
        let mut st = self.st.lock().unwrap();
        st.groups.insert(fi, (g, m));
        st.plist = None;
    }

    /// Bytes of a file already here (received or verified) at a file offset, without waiting.
    pub fn read_cached(&self, fi: usize, off: u64, buf: &mut [u8]) -> usize {
        let Some(info) = self.info() else { return 0 };
        let Some(e) = info.files.get(fi) else { return 0 };
        if off >= e.len { return 0; }
        let abs = e.offset + off;
        let r = self.ready(abs, (buf.len() as u64).min(e.len - off)) as usize;
        if r == 0 { return 0; }
        match self.file() { Ok(f) if f.read_exact_at(&mut buf[..r], abs).is_ok() => r, _ => 0 }
    }

    /// Requests a connection will not get answers for (choked, rejected, timed out, closed).
    pub fn unrequest(&self, conn: u64, blocks: &[(u32, u32)]) {
        let mut st = self.st.lock().unwrap();
        for &(p, b) in blocks {
            if let Some(pr) = st.prog.get_mut(&p) {
                if let Some(r) = pr.req.get_mut(b as usize) { r.retain(|x| x.0 != conn); }
            }
            if let Some(c) = st.conns.get_mut(&conn) { c.outstanding.remove(&(p, b)); }
        }
        drop(st);
        self.wake.notify_waiters();
    }

    /// A block from a peer: written to the cache file at once; the piece is verified when complete.
    pub fn on_block(&self, conn: u64, p: u32, off: u32, data: &[u8]) {
        let b = off / BLOCK as u32;
        let (info, done, hooks) = {
            let mut st = self.st.lock().unwrap();
            let Some(info) = st.info.clone() else { return };
            if let Some(c) = st.conns.get_mut(&conn) { c.outstanding.remove(&(p, b)); c.got += data.len() as u64; }
            if p >= info.npieces() || st.have[p as usize] { return; }
            let nb = info.nblocks(p);
            let pr = st.prog.entry(p).or_insert_with(|| Prog { recv: vec![false; nb as usize], from: vec![0; nb as usize], nrecv: 0, req: vec![vec![]; nb as usize] });
            let bi = b as usize;
            if bi >= pr.recv.len() || pr.recv[bi] || off as u64 % BLOCK != 0 { return; }
            let want = (info.piece_size(p) - b as u64 * BLOCK).min(BLOCK) as usize;
            if data.len() != want { return; }
            let Ok(f) = self.file() else { return };
            if f.write_all_at(data, p as u64 * info.piece_len + off as u64).is_err() { return; }
            pr.recv[bi] = true;
            pr.from[bi] = conn;
            pr.nrecv += 1;
            pr.req[bi].clear();
            let done = pr.nrecv == nb;
            st.down += data.len() as u64;
            // the same bytes for the groups of files this block touches
            let a = p as u64 * info.piece_len + off as u64;
            let z = a + data.len() as u64;
            let hooks: Vec<_> = st.groups.iter().filter_map(|(fi, (g, m))| {
                let e = info.files.get(*fi)?;
                let (s, t) = (a.max(e.offset), z.min(e.offset + e.len));
                (t > s).then(|| (g.clone(), *m, s - e.offset, (s - a) as usize, (t - a) as usize))
            }).collect();
            (info, done, hooks)
        };
        for (g, m, foff, s, t) in hooks { g.fill(m, foff, &data[s..t]); }
        if done {
            self.st.lock().unwrap().received.insert(p);
            self.verify(&info, p);
        }
        self.data.notify_waiters();
    }

    fn verify(&self, info: &Info, p: u32) {
        let mut buf = vec![0u8; info.piece_size(p) as usize];
        let ok = self.file().and_then(|f| f.read_exact_at(&mut buf, p as u64 * info.piece_len)).is_ok()
            && <[u8; 20]>::from(Sha1::digest(&buf)) == info.hashes[p as usize];
        let mut st = self.st.lock().unwrap();
        let from = st.prog.remove(&p).map(|x| x.from).unwrap_or_default();
        if ok {
            st.have[p as usize] = true;
            st.nhave += 1;
            if let Some((v, _)) = st.plist.as_mut() { v.retain(|x| *x != p); }
            let h: Vec<u8> = st.have.iter().map(|x| *x as u8).collect();
            drop(st);
            let _ = std::fs::write(self.dir.join("have"), h);
        } else {
            let mut who: Vec<_> = from.iter().copied().collect::<HashSet<_>>().into_iter().collect();
            who.sort();
            let addrs: Vec<String> = who.iter().map(|c| st.conns.get(c).map(|x| x.addr.to_string()).unwrap_or(format!("gone#{c}"))).collect();
            // its senders are not asked for this piece again; a peer behind 4 bad pieces is banned
            for c in &who {
                let Some(a) = st.conns.get(c).map(|x| x.addr) else { continue };
                if st.bad_from.entry(p).or_default().insert(a) {
                    let s = st.strikes.entry(a).or_insert(0);
                    *s += 1;
                    if *s >= 4 { st.banned.insert(a); }
                }
            }
            if std::env::var_os("BDX_DEBUG").is_some() {
                eprintln!("bt: {} piece {p} failed the hash check; blocks from {:?}", hex(&self.ih), addrs);
            }
        }
    }

    /// Bytes readable at an absolute offset: up to the end of the run of received blocks.
    fn ready(&self, abs: u64, max: u64) -> u64 {
        let st = self.st.lock().unwrap();
        let Some(info) = st.info.as_ref() else { return 0 };
        let mut pos = abs;
        let end = (abs + max).min(info.total);
        while pos < end {
            let p = (pos / info.piece_len) as u32;
            if st.have[p as usize] {
                pos = (p as u64 + 1) * info.piece_len;
                continue;
            }
            let Some(pr) = st.prog.get(&p) else { break };
            let b = ((pos - p as u64 * info.piece_len) / BLOCK) as usize;
            if !pr.recv.get(b).copied().unwrap_or(false) { break; }
            pos = p as u64 * info.piece_len + (b as u64 + 1) * BLOCK;
        }
        pos.min(end) - abs
    }

    pub fn reader(self: &Arc<Self>, f: usize) -> Reader {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) | (1 << 62);
        Reader { t: self.clone(), id, f }
    }

    // ---- connections ----

    pub fn conn_add(&self, addr: SocketAddr, utp: bool) -> u64 {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut st = self.st.lock().unwrap();
        st.conns.insert(id, ConnView { addr, bits: None, have_all: false, raw_bits: None, unchoked: false, got: 0,
                                       outstanding: HashSet::new(), utp, hp: false, hp_queue: vec![] });
        // an incoming (holepunched) peer may be new to us
        let r = st.peers.entry(addr).or_default();
        r.connected = true;
        id
    }

    pub fn conn_set_hp(&self, id: u64, hp: bool) {
        if let Some(c) = self.st.lock().unwrap().conns.get_mut(&id) { c.hp = hp; }
    }

    /// Peers a connection knows (BEP 11 PEX): new candidates, and that connection can relay holepunches to them.
    pub fn pex_add(&self, id: u64, v: Vec<(SocketAddr, u8)>) {
        let mut st = self.st.lock().unwrap();
        for (a, _flags) in v {
            if a.port() == 0 { continue; }
            if !st.peers.contains_key(&a) { peer::count(9); }
            st.peers.entry(a).or_default();
            st.relays.entry(a).or_default().insert(id);
        }
    }

    /// Holepunch targets queued for a connection.
    pub fn hp_take(&self, id: u64) -> Vec<SocketAddr> {
        self.st.lock().unwrap().conns.get_mut(&id).map(|c| std::mem::take(&mut c.hp_queue)).unwrap_or_default()
    }

    /// A peer we could not dial: ask a uTP connection that knows it to introduce us (BEP 55).
    fn hp_request(&self, a: SocketAddr) {
        let mut st = self.st.lock().unwrap();
        if st.peers.get(&a).map_or(true, |r| r.hp != 0 || r.connected) { return; }
        let Some(rs) = st.relays.get(&a).cloned() else { return };
        // any relay: outgoing TCP shares the uTP port, so it sees the right one (uTP relays first)
        let mut rs: Vec<u64> = rs.into_iter().filter(|id| st.conns.get(id).map_or(false, |c| c.hp)).collect();
        rs.sort_by_key(|id| !st.conns[id].utp);
        let Some(&id) = rs.first() else { return };
        st.conns.get_mut(&id).unwrap().hp_queue.push(a);
        if let Some(r) = st.peers.get_mut(&a) { r.hp = 1; }
        drop(st);
        self.wake.notify_waiters();
    }

    /// A holepunch connect for a: false if a is connected or being dialed already.
    pub fn hp_start(&self, a: SocketAddr) -> bool {
        let mut st = self.st.lock().unwrap();
        let r = st.peers.entry(a).or_default();
        if r.connected || r.dialing { return false; }
        r.dialing = true;
        r.hp = 2;
        true
    }

    pub fn hp_done(&self, a: SocketAddr, ok: bool) {
        if let Some(r) = self.st.lock().unwrap().peers.get_mut(&a) { r.dialing = false; r.connected = ok; if ok { r.tr = Some(peer::Tr::Utp); } }
    }

    pub fn conn_drop(&self, id: u64, good: bool) {
        let out: Vec<_> = {
            let mut st = self.st.lock().unwrap();
            let Some(c) = st.conns.remove(&id) else { return };
            if let Some(r) = st.peers.get_mut(&c.addr) {
                r.connected = false;
                if good { r.fails = 0; r.next_try = Some(Instant::now() + Duration::from_secs(20)); }
                else { r.fails += 1; r.next_try = Some(Instant::now() + Duration::from_secs(30 << r.fails.min(5))); }
            }
            c.outstanding.into_iter().collect()
        };
        let mut st = self.st.lock().unwrap();
        for (p, b) in out {
            if let Some(pr) = st.prog.get_mut(&p) {
                if let Some(r) = pr.req.get_mut(b as usize) { r.retain(|x| x.0 != id); }
            }
        }
        drop(st);
        self.wake.notify_waiters();
    }

    pub fn is_banned(&self, conn: u64) -> bool {
        let st = self.st.lock().unwrap();
        st.conns.get(&conn).map_or(false, |c| st.banned.contains(&c.addr))
    }

    pub fn add_peers(&self, ps: impl IntoIterator<Item = SocketAddr>) {
        let mut st = self.st.lock().unwrap();
        for p in ps { st.peers.entry(p).or_default(); }
    }

    fn wants_anything(&self) -> bool {
        let mut st = self.st.lock().unwrap();
        if st.info.is_none() { return true; }
        if st.plist.is_none() { Self::build_plist(&mut st); }
        !st.plist.as_ref().unwrap().0.is_empty() || !st.readers.is_empty()
    }

    /// Finds peers (DHT and trackers, again while few are connected) and keeps connections up.
    async fn driver(self: Arc<Self>) {
        let (ptx, mut prx) = mpsc::unbounded_channel::<SocketAddr>();
        let dials = Arc::new(tokio::sync::Semaphore::new(MAX_DIALS));
        loop {
            // peer discovery
            let need_lookup = {
                let st = self.st.lock().unwrap();
                let since = st.last_lookup.map(|t| t.elapsed());
                since.is_none() || (st.conns.len() < 8 && since.unwrap() > Duration::from_secs(30)) || since.unwrap() > Duration::from_secs(300)
            };
            if need_lookup && self.wants_anything() {
                self.st.lock().unwrap().last_lookup = Some(Instant::now());
                let (d, ih, tx) = (self.dht.clone(), self.ih, ptx.clone());
                tokio::spawn(async move { d.get_peers(ih, tx, Duration::from_secs(12)).await });
                for url in tracker::TRACKERS {
                    let (t, tx) = (self.clone(), ptx.clone());
                    tokio::spawn(async move {
                        if let Some(a) = tracker::announce(url, &t.ih, &t.peer_id, t.port).await {
                            { let mut st = t.st.lock().unwrap(); st.tracker_seeds = st.tracker_seeds.max(a.seeders); }
                            for p in a.peers { let _ = tx.send(p); }
                        }
                    });
                }
            }
            // peers we failed to dial that a connected peer knows: ask for holepunches (PEX often arrives after the dial failed)
            let hp: Vec<SocketAddr> = {
                let st = self.st.lock().unwrap();
                st.relays.keys().filter(|a| st.peers.get(*a).map_or(false, |r| r.fails > 0 && !r.connected && !r.dialing && r.hp == 0)).take(8).copied().collect()
            };
            for a in hp { self.hp_request(a); }
            // new peers in, then dial the ones due
            let mut got = false;
            while let Ok(p) = prx.try_recv() { self.add_peers([p]); got = true; }
            let active = self.wants_anything();
            let to_dial: Vec<SocketAddr> = {
                let mut st = self.st.lock().unwrap();
                let now = Instant::now();
                let room = if active { MAX_CONNS.saturating_sub(st.conns.len()) } else { 0 };
                let mut v: Vec<_> = st.peers.iter().filter(|(a, r)| !r.connected && !r.dialing && r.next_try.map_or(true, |t| t <= now) && !st.banned.contains(*a))
                    .map(|(a, r)| (r.fails, *a)).collect();
                v.sort();
                let v: Vec<_> = v.into_iter().take(room.min(dials.available_permits())).map(|x| x.1).collect();
                for a in &v { if let Some(r) = st.peers.get_mut(a) { r.dialing = true; } }
                v
            };
            let mut to_dial = to_dial.into_iter();
            while let Some(a) = to_dial.next() {
                // no global room: give the rest back, try again on the next pass
                let Ok(gp) = all_dials().try_acquire_owned() else {
                    let mut st = self.st.lock().unwrap();
                    for b in std::iter::once(a).chain(to_dial.by_ref()) { if let Some(r) = st.peers.get_mut(&b) { r.dialing = false; } }
                    break;
                };
                let (t, permit) = (self.clone(), dials.clone().acquire_owned().await.unwrap());
                tokio::spawn(async move {
                    let _gp = gp;
                    // plaintext first; a peer that closes it (or never answers it) may want encryption
                    let (mse, pref) = t.st.lock().unwrap().peers.get(&a).map_or((false, None), |r| (r.mse, r.tr));
                    let mut res = peer::connect(&t, a, mse, pref).await;
                    let mut used = mse;
                    if !mse && matches!(res, Err(peer::Fail::Closed | peer::Fail::Timeout)) {
                        let pref = pref.or(Some(peer::Tr::Tcp));
                        res = peer::connect(&t, a, true, pref).await;
                        used = true;
                    }
                    if matches!(res, Err(peer::Fail::Dial)) { t.hp_request(a); }
                    drop(permit);
                    {
                        let mut st = t.st.lock().unwrap();
                        if let Some(r) = st.peers.get_mut(&a) {
                            r.dialing = false;
                            if let Ok((_, _, tr)) = &res { r.connected = true; r.mse = used; r.tr = Some(*tr); }
                            else { r.fails += 1; r.next_try = Some(Instant::now() + Duration::from_secs(30 << r.fails.min(5))); }
                        }
                    }
                    if let Ok((s, hs, tr)) = res { peer::run(t, s, hs, a, tr).await; }
                });
            }
            if !got {
                tokio::select! {
                    p = prx.recv() => { if let Some(p) = p { self.add_peers([p]); } }
                    _ = tokio::time::sleep(Duration::from_millis(250)) => {}
                }
            }
        }
    }
}

/// Reads one file as it downloads; while it exists, the pieces after its position go first.
pub struct Reader { t: Arc<Torrent>, id: u64, f: usize }

impl Reader {
    /// Moves this reader's position (its window downloads first) without reading.
    pub fn touch(&self, off: u64) {
        let Some(info) = self.t.info() else { return };
        let Some(e) = info.files.get(self.f) else { return };
        let abs = e.offset + off.min(e.len.saturating_sub(1));
        let mut st = self.t.st.lock().unwrap();
        let old = st.readers.insert(self.id, abs);
        if old.map_or(true, |o| o / info.piece_len != abs / info.piece_len) { st.plist = None; }
        drop(st);
        self.t.wake.notify_waiters();
    }

    /// Reads at a file offset into buf; waits until at least one byte is there. 0 = end of file.
    pub async fn read(&self, off: u64, buf: &mut [u8], limit: Duration) -> std::io::Result<usize> {
        let info = self.t.wait_info(limit).await.ok_or_else(|| std::io::Error::other("no metadata"))?;
        let e = info.files.get(self.f).ok_or_else(|| std::io::Error::other("no such file"))?.clone();
        if off >= e.len { return Ok(0); }
        let abs = e.offset + off;
        {
            let mut st = self.t.st.lock().unwrap();
            if st.readers.insert(self.id, abs) != Some(abs) {
                // a new position (start or seek): rebuild priorities when it leaves the current window
                st.plist = None;
            }
        }
        self.t.wake.notify_waiters();
        let max = (buf.len() as u64).min(e.len - off);
        let end = Instant::now() + limit;
        loop {
            let n = self.t.data.notified();
            tokio::pin!(n);
            n.as_mut().enable();
            let r = self.t.ready(abs, max);
            if r > 0 {
                let f = self.t.file()?;
                f.read_exact_at(&mut buf[..r as usize], abs)?;
                let mut st = self.t.st.lock().unwrap();
                // move the window along without rebuilding priorities on every read
                st.readers.insert(self.id, abs + r);
                let rebuild = st.plist.as_ref().map_or(true, |(v, _)| v.first().map_or(false, |p| (*p as u64 + 1) * info.piece_len <= abs));
                if rebuild { st.plist = None; }
                return Ok(r as usize);
            }
            if tokio::time::timeout_at(end, n).await.is_err() { return Err(std::io::Error::other("timed out waiting for data")); }
        }
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        let mut st = self.t.st.lock().unwrap();
        st.readers.remove(&self.id);
        st.plist = None;
    }
}

/// Bytes at each end of a file fetched by want_head.
pub const HEAD: u64 = 4 << 20;

/// (piece, first block, end block) covering the first and last HEAD bytes of a file.
fn head_ranges(info: &Info, f: usize) -> Vec<(u32, u32, u32)> {
    let e = &info.files[f];
    let mut out: Vec<(u32, u32, u32)> = vec![];
    let spans = if e.len <= 2 * HEAD { vec![(e.offset, e.offset + e.len)] } else { vec![(e.offset, e.offset + HEAD), (e.offset + e.len - HEAD, e.offset + e.len)] };
    for (s, z) in spans {
        if z <= s { continue; }
        let (pa, pz) = ((s / info.piece_len) as u32, ((z - 1) / info.piece_len) as u32);
        for p in pa..=pz {
            let ps = p as u64 * info.piece_len;
            let b0 = (s.max(ps) - ps) / BLOCK;
            let b1 = ((z.min(ps + info.piece_size(p)) - ps) + BLOCK - 1) / BLOCK;
            match out.iter_mut().find(|x| x.0 == p) {
                Some(x) => { x.1 = x.1.min(b0 as u32); x.2 = x.2.max(b1 as u32); }
                None => out.push((p, b0 as u32, b1 as u32)),
            }
        }
    }
    out
}
