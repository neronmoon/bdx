//! One torrent: metadata, piece and block state, the block picker, the sparse cache file and file readers.

use crate::bencode::{decode, B};
use crate::dht::Dht;
use crate::{hex, peer, tracker, v2};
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
const MAX_CONNS: usize = 120;
/// peers remembered between runs, per torrent
const GOOD_PEERS: usize = 20;
/// A torrent whose metadata nobody asked for this long is not searched for any more.
const UNUSED: Duration = Duration::from_secs(120);
/// The same for one joined only for its file list, and the connections that is worth.
const PEEK_UNUSED: Duration = Duration::from_secs(20);
const PEEK_CONNS: usize = 20;
/// A NAT forgets an unanswered UDP mapping after ~30 s: knock on each unreachable peer a little more often than that.
const KNOCK_EVERY: Duration = Duration::from_secs(24);
/// Knocks per second for the whole process (each keeps one entry in the home router's table).
const KNOCK_RATE: u64 = 60;
const MAX_DIALS: usize = 180;
/// Dials in flight for the whole process: a stream group may open 30+ swarms, and a home NAT chokes on
/// thousands of half-open connections.
const MAX_DIALS_ALL: usize = 320;

fn all_dials() -> Arc<tokio::sync::Semaphore> {
    static S: std::sync::OnceLock<Arc<tokio::sync::Semaphore>> = std::sync::OnceLock::new();
    S.get_or_init(|| Arc::new(tokio::sync::Semaphore::new(MAX_DIALS_ALL))).clone()
}

/// How many knocks may go out now (a token bucket shared by all torrents).
fn knock_quota() -> usize {
    static LAST: Mutex<Option<(Instant, f64)>> = Mutex::new(None);
    let mut l = LAST.lock().unwrap();
    let now = Instant::now();
    let (t, left) = l.unwrap_or((now, KNOCK_RATE as f64));
    let have = (left + now.duration_since(t).as_secs_f64() * KNOCK_RATE as f64).min(KNOCK_RATE as f64);
    let n = have.min(16.0).floor();
    *l = Some((now, have - n));
    n as usize
}

/// Upload limit in bytes per second for the whole process; 0 = never upload. We upload only while a torrent still downloads:
/// peers that download too give more to those who give back.
static UP_RATE: AtomicU64 = AtomicU64::new(1 << 20);
pub fn set_upload(bytes_per_s: u64) { UP_RATE.store(bytes_per_s, Ordering::Relaxed); }
pub fn upload_on() -> bool { UP_RATE.load(Ordering::Relaxed) > 0 }

/// Takes n bytes from the upload budget if they are there (a token bucket with a quarter second of burst).
pub fn up_quota(n: u64) -> bool {
    static LAST: Mutex<Option<(Instant, f64)>> = Mutex::new(None);
    let rate = UP_RATE.load(Ordering::Relaxed) as f64;
    let burst = (rate / 4.0).max(2.0 * BLOCK as f64);
    let mut l = LAST.lock().unwrap();
    let now = Instant::now();
    let (t, left) = l.unwrap_or((now, burst));
    let have = (left + now.duration_since(t).as_secs_f64() * rate).min(burst);
    let ok = rate > 0.0 && have >= n as f64;
    *l = Some((now, if ok { have - n as f64 } else { have }));
    ok
}

#[derive(Clone, Debug)]
pub struct FileEntry { pub path: String, pub len: u64, pub offset: u64 }

pub struct Info {
    pub name: String,
    pub piece_len: u64,
    pub total: u64,
    /// SHA-1 of each piece (empty when run as v2)
    pub hashes: Vec<[u8; 20]>,
    pub files: Vec<FileEntry>,
    /// SHA-256 of the info when it runs as v2: magnet links carry it in full (urn:btmh)
    pub sha256: Option<v2::Hash>,
    /// set when the torrent runs as v2 (BEP 52): then offsets have gaps, as every file starts at a piece of its own
    pub v2: Option<v2::Layout>,
}

/// Does the info belong to this infohash, and as which version: Some(true) for v2 (the hash is a SHA-256 cut to 20 bytes).
pub fn info_version(info: &[u8], ih: &[u8; 20]) -> Option<bool> {
    if Sha1::digest(info)[..] == ih[..] { return Some(false); }
    (sha2::Sha256::digest(info)[..20] == ih[..]).then_some(true)
}

impl Info {
    /// as_v2: how the swarm runs it (a hybrid torrent has a swarm for each of its two hashes).
    pub fn parse(info: &[u8], as_v2: bool) -> Option<Info> {
        let d = decode(info)?;
        let txt = |b: &B, k: &[u8]| b.get(k).and_then(|x| x.bytes()).map(|x| String::from_utf8_lossy(x).into_owned());
        let name = d.get(b"name.utf-8").and_then(|x| x.bytes()).map(|x| String::from_utf8_lossy(x).into_owned()).or_else(|| txt(&d, b"name"))?;
        let piece_len = d.get(b"piece length")?.int()? as u64;
        if as_v2 { return Self::parse_v2(&d, name, piece_len).map(|i| Info { sha256: Some(sha2::Sha256::digest(info).into()), ..i }); }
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
        Some(Info { name, piece_len, total: off, hashes, files, sha256: None, v2: None })
    }

    fn parse_v2(d: &B, name: String, piece_len: u64) -> Option<Info> {
        let mut leaves = vec![];
        v2::walk(d.get(b"file tree")?, "", &mut leaves)?;
        let (l, at) = v2::layout(&leaves, piece_len)?;
        let single = leaves.len() == 1 && leaves[0].0 == name;
        let entry = |i: usize| FileEntry { path: if single { name.clone() } else { format!("{name}/{}", leaves[i].0) }, len: leaves[i].1, offset: at[i] as u64 * piece_len };
        let files = match d.get(b"files").and_then(|x| x.list()) {
            None => (0..leaves.len()).map(entry).collect(),
            // hybrid: the index numbers files by the v1 list, which has padding files too (here empty: they have no data in v2)
            Some(fl) => {
                let by_path: HashMap<&str, usize> = leaves.iter().enumerate().map(|(i, x)| (x.0.as_str(), i)).collect();
                let mut end = 0;
                fl.iter().map(|f| {
                    let parts = f.get(b"path.utf-8").or_else(|| f.get(b"path"))?.list()?;
                    let path = parts.iter().filter_map(|x| x.bytes()).map(|x| String::from_utf8_lossy(x).into_owned()).collect::<Vec<_>>().join("/");
                    let e = match by_path.get(path.as_str()) { Some(i) => entry(*i), None => FileEntry { path: format!("{name}/{path}"), len: 0, offset: end } };
                    end = e.offset + e.len;
                    Some(e)
                }).collect::<Option<Vec<_>>>()?
            }
        };
        let total = (l.sizes.len() as u64 - 1) * piece_len + *l.sizes.last()? as u64;
        Some(Info { name, piece_len, total, hashes: vec![], files, sha256: None, v2: Some(l) })
    }

    pub fn npieces(&self) -> u32 { self.v2.as_ref().map_or(self.hashes.len(), |l| l.sizes.len()) as u32 }
    pub fn piece_size(&self, p: u32) -> u64 {
        match &self.v2 { Some(l) => l.sizes[p as usize] as u64, None => (self.total - p as u64 * self.piece_len).min(self.piece_len) }
    }
    pub fn nblocks(&self, p: u32) -> u32 { self.piece_size(p).div_ceil(BLOCK) as u32 }
    /// first and last piece of a file
    pub fn file_pieces(&self, f: usize) -> (u32, u32) {
        let e = &self.files[f];
        let last = if e.len == 0 { e.offset } else { e.offset + e.len - 1 };
        // (an empty file at the end starts where the pieces end)
        let max = self.npieces().saturating_sub(1);
        (((e.offset / self.piece_len) as u32).min(max), ((last / self.piece_len) as u32).min(max))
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
    /// it wants our pieces; we let it download (set by the choker); chosen as an optimistic slot at this time
    pub interested: bool,
    pub up: bool,
    opt_t: Option<Instant>,
    /// bytes received at the last choker round, and the speed over that round
    got_mark: u64,
    speed: f64,
    /// blocks another peer delivered first: to be cancelled here
    pub cancel: Vec<(u32, u32)>,
    dup_t: Option<Instant>,
}

impl ConnView {
    fn has(&self, p: u32) -> bool {
        self.have_all || self.bits.as_ref().map_or(false, |b| b.get(p as usize).copied().unwrap_or(false))
    }
    pub fn is_seed(&self, np: u32) -> bool {
        self.have_all || self.bits.as_ref().map_or(false, |b| b.len() == np as usize && b.iter().all(|x| *x))
    }
}

/// All piece hashes of a file from one connection, without proofs: per request, whether it was sent and what it brought.
struct Whole { conn: u64, t: Instant, asked: usize, got: Vec<Option<Vec<v2::Hash>>> }

#[derive(Default)]
struct PeerRec { fails: u32, next_try: Option<Instant>, connected: bool, dialing: bool, mse: bool, tr: Option<peer::Tr>,
                 /// holepunch introductions asked for, and when the last one was
                 hp_n: u8, hp_t: Option<Instant>,
                 knock_t: Option<Instant>, knocked_back: bool,
                 /// was connected at least once; the last failure (diagnostics)
                 ever: bool, why: Option<peer::Fail>,
                 /// gave data that passed the hash check in an earlier run: dialed before the others
                 proven: bool,
                 /// told by PEX before we dialed it: whether with the "reachable" flag
                 pex: Option<bool> }

impl PeerRec {
    /// Worth asking (another) relay for an introduction.
    fn hp_due(&self) -> bool {
        self.fails > 0 && !self.connected && !self.dialing && self.hp_n < 4 && self.hp_t.map_or(true, |t| t.elapsed() > Duration::from_secs(15))
    }
}

/// How much of a file is kept behind and ahead of its readers, and where they were lately: a player opens the file at several
/// places when it starts, and what it left a moment ago may be needed again.
struct Win { behind: u64, ahead: u64, seen: Vec<(u64, Instant)> }
const LINGER: Duration = Duration::from_secs(15);

/// Gives the disk space of a range back; the file keeps its length. Linux only: elsewhere the space stays taken.
pub(crate) fn punch(f: &std::fs::File, a: u64, b: u64) {
    #[cfg(target_os = "linux")]
    unsafe { libc::fallocate64(std::os::fd::AsRawFd::as_raw_fd(f), libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE, a as i64, (b - a) as i64); }
    #[cfg(not(target_os = "linux"))]
    let _ = (f, a, b);
}

/// Joins ranges that touch.
pub(crate) fn runs(v: impl IntoIterator<Item = (u64, u64)>) -> Vec<(u64, u64)> {
    let mut out: Vec<(u64, u64)> = vec![];
    for (a, b) in v { match out.last_mut() { Some(l) if l.1 >= a => l.1 = l.1.max(b), _ => out.push((a, b)) } }
    out
}

pub struct St {
    pub info: Option<Arc<Info>>,
    pub meta_size: usize,
    pub meta_pieces: Vec<Option<Vec<u8>>>,
    /// v2: the hash of each piece, zeros while unknown (files of one piece need none: theirs is in the info)
    layer: Vec<v2::Hash>,
    /// v2: hash requests under way, by first piece: connection, when; and who refused one, when
    hash_req: HashMap<u32, (u64, Instant)>,
    hash_no: HashMap<(u32, SocketAddr), Instant>,
    /// v2: connections that refuse to send proofs, and the hashes one of them is sending for a whole file (by its first piece)
    no_proof: HashSet<u64>,
    whole: HashMap<u32, Whole>,
    have: Vec<bool>,
    nhave: u32,
    prog: HashMap<u32, Prog>,
    file_want: HashSet<usize>,
    heads: HashSet<usize>,
    /// pieces wanted only for a file head or tail: the block ranges wanted (end exclusive)
    limit: HashMap<u32, Vec<(u32, u32)>>,
    readers: HashMap<u64, u64>,
    /// files kept only around their readers
    window: HashMap<usize, Win>,
    /// bytes of each file deleted because no reader was near
    dropped: HashMap<usize, u64>,
    plist: Option<Arc<(Vec<u32>, HashSet<u32>)>>,
    /// pieces verified in this run, in order (connections announce them)
    pub have_log: Vec<u32>,
    choke_t: Option<Instant>,
    order_t: Option<Instant>,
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
    /// peers we dialed whose data passed the hash check, the latest last (kept on the disk for the next run)
    good: Vec<(SocketAddr, bool)>,
    /// for each peer learned by PEX, the connections that told us about it (holepunch relays)
    relays: HashMap<SocketAddr, HashSet<u64>>,
    /// files shared with other torrents: file index -> (group, our member index)
    groups: HashMap<usize, (Arc<crate::group::Group>, usize)>,
    down: u64,
    rate: f64,
    rate_t: Instant,
    rate_b: u64,
    last_lookup: Option<Instant>,
    last_announce: Option<Instant>,
    /// per /16: connections closed before a handshake, handshakes that worked (farms of fake peers fill whole networks)
    nets: HashMap<[u8; 2], (u32, u32)>,
}

/// How long to leave a peer alone after its n-th failure in a row. In a small swarm every peer counts and asking is cheap,
/// so it is tried again within seconds (a full peer gets a free place, a NAT opens); big swarms have others to try.
fn retry_after(fails: u32, known: usize) -> Duration {
    Duration::from_secs(if known < 60 { [4, 4, 8, 15, 30, 60, 120, 300][fails.min(7) as usize] } else { 30 << fails.min(5) })
}

fn net16(a: &SocketAddr) -> Option<[u8; 2]> {
    match a.ip() { std::net::IpAddr::V4(ip) => Some([ip.octets()[0], ip.octets()[1]]), _ => None }
}

impl St {
    /// In a network whose peers accept and hang up, none ever answering: dialed last.
    fn is_junk(&self, a: &SocketAddr) -> bool { net16(a).and_then(|n| self.nets.get(&n)).map_or(false, |e| e.0 >= 4 && e.1 == 0) }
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
    /// counts reader jumps: connections then cancel requests no reader needs soon
    pub seeks: AtomicU64,
    /// bytes per second this torrent may ask for (0 = no limit), set by share.rs when the line is full
    pub cap: AtomicU64,
    budget: Mutex<(f64, Option<Instant>)>,
    /// Joined only to learn what is in it.
    pub(crate) peek: std::sync::atomic::AtomicBool,
    used: Mutex<Instant>,
    /// held while the list of pieces on the disk is written (taken before `st`)
    have_file: Mutex<()>,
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
            next_id: AtomicU64::new(1), peek: Default::default(), used: Mutex::new(Instant::now()), peak_c: AtomicU64::new(0), peak_u: AtomicU64::new(0), seeks: AtomicU64::new(0), cap: AtomicU64::new(0), budget: Mutex::new((0.0, None)), have_file: Mutex::new(()), utp,
            st: Mutex::new(St { info: None, meta_size: 0, meta_pieces: vec![], layer: vec![], hash_req: HashMap::new(), hash_no: HashMap::new(), no_proof: HashSet::new(), whole: HashMap::new(), have: vec![], nhave: 0, prog: HashMap::new(),
                file_want: HashSet::new(), heads: HashSet::new(), limit: HashMap::new(), readers: HashMap::new(), window: HashMap::new(), dropped: HashMap::new(), plist: None, have_log: vec![], choke_t: None, order_t: None, peers: HashMap::new(),
                conns: HashMap::new(), tracker_seeds: 0, bad_from: HashMap::new(), strikes: HashMap::new(), received: HashSet::new(), banned: HashSet::new(), good: vec![], relays: HashMap::new(), groups: HashMap::new(), down: 0, rate: 0.0, rate_t: Instant::now(), rate_b: 0, last_lookup: None, last_announce: None, nets: HashMap::new() }),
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
                if let Ok(h) = std::fs::read(t.dir.join("layer")) {
                    for (a, b) in t.st.lock().unwrap().layer.iter_mut().zip(h.chunks_exact(32)) { a.copy_from_slice(b); }
                }
            }
        }
        t.load_good();
        crate::share::add(&t);
        let d = t.clone();
        tokio::spawn(async move { d.driver().await });
        t
    }

    pub fn info(&self) -> Option<Arc<Info>> { self.st.lock().unwrap().info.clone() }

    pub async fn wait_info(&self, limit: Duration) -> Option<Arc<Info>> {
        self.keep();
        let end = Instant::now() + limit;
        loop {
            let n = self.wake.notified();
            tokio::pin!(n);
            n.as_mut().enable();
            if let Some(i) = self.info() { return Some(i); }
            if tokio::time::timeout_at(end, n).await.is_err() { return None; }
        }
    }

    /// Metadata from a peer (or the cache); false if it is not this torrent's or does not parse.
    pub fn set_info(&self, b: Vec<u8>) -> bool {
        let Some(info) = info_version(&b, &self.ih).and_then(|v| Info::parse(&b, v)) else { return false };
        {
            let mut st = self.st.lock().unwrap();
            if st.info.is_some() { return true; }
            st.have = vec![false; info.npieces() as usize];
            if let Some(l) = &info.v2 { st.layer = vec![[0; 32]; l.sizes.len()]; }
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

    /// No longer downloads a file (`g`: the group it was in; another group's claim on it stays).
    pub fn leave(&self, f: usize, g: Option<&Arc<crate::group::Group>>) {
        let mut st = self.st.lock().unwrap();
        match (st.groups.get(&f), g) {
            (Some((a, _)), Some(b)) if Arc::ptr_eq(a, b) => { st.groups.remove(&f); }
            (Some(_), _) => return,
            _ => {}
        }
        st.file_want.remove(&f);
        st.heads.remove(&f);
        st.plist = None;
    }

    /// These files are downloaded and kept only so far behind and ahead of their readers; all others as a whole.
    pub fn set_windows(&self, files: &HashMap<usize, (u64, u64)>) {
        let mut st = self.st.lock().unwrap();
        let same = st.window.len() == files.len() && st.window.iter().all(|(f, w)| files.get(f) == Some(&(w.behind, w.ahead)));
        if same { return; }
        st.window.retain(|f, _| files.contains_key(f));
        for (f, &(behind, ahead)) in files { let w = st.window.entry(*f).or_insert(Win { behind, ahead, seen: vec![] }); (w.behind, w.ahead) = (behind, ahead); }
        st.plist = None;
        drop(st);
        self.wake.notify_waiters();
    }

    /// Deletes what lies outside the window of a file, here and in the copy it shares with other torrents. The first and last
    /// bytes stay: players look there first. Nothing is deleted while nobody reads.
    pub fn trim(&self, f: usize, shared: Option<&crate::group::Group>) {
        let _h = self.have_file.lock().unwrap();
        let mut guard = self.st.lock().unwrap();
        let st = &mut *guard;
        let Some(info) = st.info.clone() else { return };
        let Some(e) = info.files.get(f) else { return };
        let (fs, fe) = (e.offset, e.offset + e.len);
        let Some(w) = st.window.get_mut(&f) else { return };
        let now = Instant::now();
        let at: Vec<u64> = st.readers.values().copied().filter(|p| (fs..=fe).contains(p)).collect();
        if at.is_empty() { return; }
        w.seen.retain(|x| now.duration_since(x.1) < LINGER);
        w.seen.extend(at.into_iter().map(|p| (p, now)));
        let mut keep: Vec<(u64, u64)> = w.seen.iter().map(|x| (x.0.saturating_sub(w.behind).max(fs), (x.0 + w.ahead).min(fe))).collect();
        keep.extend([(fs, (fs + HEAD).min(fe)), (fe.saturating_sub(HEAD).max(fs), fe)]);
        keep.sort();
        let keep = runs(keep);
        let near = |s: u64, z: u64| { let i = keep.partition_point(|k| k.1 <= s); keep.get(i).is_some_and(|k| k.0 < z) };
        let mut gone = vec![];
        // a piece shared with the next file stays
        for p in fs.div_ceil(info.piece_len) as u32..info.npieces() {
            let s = p as u64 * info.piece_len;
            let z = s + info.piece_size(p);
            if z > fe { break; }
            let got = if st.have[p as usize] { z - s } else { st.prog.get(&p).map_or(0, |x| (x.nrecv as u64 * BLOCK).min(z - s)) };
            if got == 0 || near(s, z) { continue; }
            if std::mem::take(&mut st.have[p as usize]) { st.nhave -= 1; }
            st.prog.remove(&p);
            st.received.remove(&p);
            *st.dropped.entry(f).or_default() += got;
            gone.push((s, z));
        }
        // still under the lock: a new reader must not find bytes that are about to go. The list first: after a crash it may
        // miss pieces that are there, never name pieces that are not
        if !gone.is_empty() {
            let h: Vec<u8> = st.have.iter().map(|x| *x as u8).collect();
            if std::fs::write(self.dir.join("have"), h).is_ok() { if let Ok(d) = self.file() { for (a, b) in runs(gone) { punch(&d, a, b); } } }
        }
        if let Some(g) = shared { g.trim(&keep.iter().map(|k| (k.0 - fs, k.1 - fs)).collect::<Vec<_>>()); }
    }

    /// Bytes of a file deleted by trim so far.
    pub fn dropped(&self, f: usize) -> u64 { self.st.lock().unwrap().dropped.get(&f).copied().unwrap_or(0) }

    /// The first pieces missing after the newest reader, for the checks: number, blocks here, blocks asked for, claims of other torrents.
    pub fn holes(&self, f: usize) -> String {
        let st = self.st.lock().unwrap();
        let Some(info) = st.info.clone() else { return String::new() };
        let e = &info.files[f];
        let Some(at) = st.readers.iter().filter(|(_, p)| (e.offset..e.offset + e.len).contains(*p)).max_by_key(|x| x.0).map(|x| *x.1) else { return String::new() };
        let ahead = st.window.get(&f).map_or(64 << 20, |w| w.ahead);
        let a = (at / info.piece_len) as usize;
        let b = (((at + ahead) / info.piece_len) as usize).min(st.have.len() - 1);
        let miss: Vec<String> = (a..=b).filter(|p| !st.have[*p]).map(|p| format!("{}:{}/{}", p - a, st.prog.get(&(p as u32)).map_or(0, |x| x.nrecv), info.piece_size(p as u32).div_ceil(BLOCK))).collect();
        format!("{} of {} missing: {}", miss.len(), b - a + 1, miss.iter().take(8).cloned().collect::<Vec<_>>().join(" "))
    }

    /// Bytes here in one run from the place the newest reader of a file is at.
    pub fn ahead(&self, f: usize) -> u64 {
        let at = {
            let st = self.st.lock().unwrap();
            let Some(e) = st.info.as_ref().and_then(|i| i.files.get(f)) else { return 0 };
            st.readers.iter().filter(|(_, p)| (e.offset..e.offset + e.len).contains(*p)).max_by_key(|x| x.0).map(|x| (*x.1, e.offset + e.len - *x.1))
        };
        at.map_or(0, |(p, n)| self.ready(p, n))
    }

    /// Writes down which pieces are on the disk.
    /// Peers that gave good data in an earlier run: "address mse" a line.
    fn load_good(&self) {
        let Ok(s) = std::fs::read_to_string(self.dir.join("peers")) else { return };
        let mut st = self.st.lock().unwrap();
        for l in s.lines().take(GOOD_PEERS) {
            let mut w = l.split(' ');
            let Some(a) = w.next().and_then(|x| x.parse::<SocketAddr>().ok()) else { continue };
            let mse = w.next() == Some("1");
            st.good.push((a, mse));
            st.peers.insert(a, PeerRec { proven: true, mse, ..Default::default() });
        }
    }

    /// Notes who sent a good piece; true if the list has someone new. Only peers we dialed: the port of the others may
    /// not be the one they listen on.
    fn note_good(st: &mut St, from: &HashSet<u64>) -> bool {
        let mut new = false;
        for c in from {
            let Some(a) = st.conns.get(c).map(|c| c.addr) else { continue };
            let Some(mse) = st.peers.get(&a).filter(|r| r.ever).map(|r| r.mse) else { continue };
            match st.good.iter().position(|g| g.0 == a) { Some(i) => { st.good.remove(i); } None => new = true }
            st.good.push((a, mse));
        }
        let n = st.good.len().saturating_sub(GOOD_PEERS);
        st.good.drain(..n);
        new
    }

    fn save_good(&self) {
        let _h = self.have_file.lock().unwrap();
        let s: String = self.st.lock().unwrap().good.iter().map(|(a, m)| format!("{a} {}\n", *m as u8)).collect();
        let _ = std::fs::write(self.dir.join("peers"), s);
    }

    fn save_have(&self) {
        let _h = self.have_file.lock().unwrap();
        let h: Vec<u8> = self.st.lock().unwrap().have.iter().map(|x| *x as u8).collect();
        let _ = std::fs::write(self.dir.join("have"), h);
    }

    /// Forgets all that was downloaded and deletes it from the disk. The metadata stays, so it can be downloaded anew.
    pub fn wipe(&self) {
        let mut st = self.st.lock().unwrap();
        st.have.iter_mut().for_each(|x| *x = false);
        st.nhave = 0;
        st.prog.clear();
        st.received.clear();
        st.file_want.clear();
        st.heads.clear();
        st.groups.clear();
        st.plist = None;
        // cut first: a reader may still hold the file open
        if let Some(f) = self.file.lock().unwrap().take() { let _ = f.set_len(0); }
        st.good.clear();
        for n in ["data", "have", "peers"] { let _ = std::fs::remove_file(self.dir.join(n)); }
    }

    /// Someone still needs this torrent: without metadata it is searched for only that long after the last call.
    pub fn keep(&self) { *self.used.lock().unwrap() = Instant::now(); }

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

    /// Peak (connections, unchokes) seen by diag_peak.
    pub fn diag_peaks(&self) -> (u64, u64) { (self.peak_c.load(Ordering::Relaxed), self.peak_u.load(Ordering::Relaxed)) }

    /// Bytes of a file received so far (verified or not).
    pub fn file_got(&self, f: usize) -> u64 {
        let st = self.st.lock().unwrap();
        let Some(info) = st.info.as_ref() else { return 0 };
        let Some(e) = info.files.get(f) else { return 0 };
        let (a, b) = info.file_pieces(f);
        let (fs, fe) = (e.offset, e.offset + e.len);
        let part = |s: u64, z: u64| z.min(fe).saturating_sub(s.max(fs));
        (a..=b).map(|p| {
            let s = p as u64 * info.piece_len;
            if st.have[p as usize] { return part(s, s + info.piece_size(p)); }
            st.prog.get(&p).map_or(0, |x| x.recv.iter().enumerate().filter(|(_, r)| **r)
                .map(|(i, _)| part(s + i as u64 * BLOCK, (s + (i as u64 + 1) * BLOCK).min(s + info.piece_size(p)))).sum())
        }).sum()
    }

    /// A file cut into `n` equal parts: how full each one is, 0 (nothing) to 255 (all of it), verified or not.
    pub fn file_map(&self, f: usize, n: usize) -> Vec<u8> {
        let mut got = vec![0u64; n];
        let st = self.st.lock().unwrap();
        let Some((info, e)) = st.info.as_ref().and_then(|i| Some((i, i.files.get(f)?))) else { return vec![0; n] };
        if e.len == 0 || n == 0 { return vec![0; n]; }
        let edge = |i: usize| (e.len as u128 * i as u128 / n as u128) as u64;
        let mut add = |s: u64, z: u64| {
            let (s, z) = (s.max(e.offset) - e.offset, z.min(e.offset + e.len).saturating_sub(e.offset));
            if z <= s { return; }
            let mut i = ((s as u128 * n as u128 / e.len as u128) as usize).min(n - 1);
            while i < n && edge(i) < z { got[i] += z.min(edge(i + 1)).saturating_sub(s.max(edge(i))); i += 1; }
        };
        let (a, b) = info.file_pieces(f);
        for p in a..=b {
            let (s, z) = (p as u64 * info.piece_len, p as u64 * info.piece_len + info.piece_size(p));
            if st.have[p as usize] { add(s, z); continue; }
            let Some(x) = st.prog.get(&p) else { continue };
            for (i, _) in x.recv.iter().enumerate().filter(|(_, r)| **r) { add(s + i as u64 * BLOCK, (s + (i as u64 + 1) * BLOCK).min(z)); }
        }
        got.iter().enumerate().map(|(i, g)| { let w = edge(i + 1) - edge(i); if w == 0 || *g == 0 { 0 } else { (g * 255 / w).clamp(1, 255) as u8 } }).collect()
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

    /// Every known peer: address, "ok" if it was ever connected, else the last failure.
    pub fn diag_peers(&self) -> String {
        let st = self.st.lock().unwrap();
        st.peers.iter().map(|(a, r)| format!("PEER {a} {}\n", if r.ever { "ok".into() } else { r.why.map_or("untried".into(), |w| format!("{w:?}")) })).collect()
    }

    /// Open connections: address, transport, MB received, blocks asked for.
    pub fn diag_conns(&self) -> String {
        let st = self.st.lock().unwrap();
        st.conns.values().map(|c| format!("CONN {} {} {:.1} {} {}\n", c.addr, if c.utp { "utp" } else { "tcp" }, c.got as f64 / 1048576.0, c.outstanding.len(), if c.unchoked { "unchoked" } else { "choked" })).collect()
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
        let Some(info) = st.info.clone() else { st.plist = Some(Arc::new((vec![], HashSet::new()))); return };
        let mut v = vec![];
        let mut seen = HashSet::new();
        let mut urgent = HashSet::new();
        let mut rs: Vec<_> = st.readers.iter().map(|(id, pos)| (*id, *pos)).collect();
        rs.sort();
        // where each wanted file is being read: the rest of the file goes from there, the skipped start last
        let mut read_at: HashMap<usize, u32> = HashMap::new();
        for (_, pos) in rs.iter().copied() {
            if let Some(f) = info.files.iter().position(|e| pos >= e.offset && pos < e.offset + e.len) {
                read_at.entry(f).or_insert((pos / info.piece_len) as u32);
            }
        }
        let rs_empty = rs.is_empty();
        let at: Vec<u64> = rs.iter().map(|x| x.1).collect();
        for (_, pos) in rs {
            let f = info.files.iter().position(|e| pos >= e.offset && pos < e.offset + e.len).unwrap_or(0);
            let (_, fl) = info.file_pieces(f);
            let a = (pos / info.piece_len) as u32;
            let ahead = AHEAD.load(Ordering::Relaxed).min(st.window.get(&f).map_or(u64::MAX, |w| w.ahead));
            let b = (((pos + ahead) / info.piece_len) as u32).min(fl);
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
            if let Some(w) = st.window.get(&f) {
                let e = &info.files[f];
                for pos in at.iter().filter(|p| (e.offset..e.offset + e.len).contains(*p)) {
                    for p in (pos / info.piece_len) as u32..=(((pos + w.ahead) / info.piece_len) as u32).min(b) { if seen.insert(p) { v.push(p); } else { limit.remove(&p); } }
                }
                continue;
            }
            let from = read_at.get(&f).copied().unwrap_or(a).clamp(a, b);
            // nobody reads: pieces few peers have go first (they give us work for every peer, and something to trade)
            let order: Vec<u32> = if rs_empty { Self::rare_first(st, &info, a, b) } else { (from..=b).chain(a..from).collect() };
            for p in order {
                if seen.insert(p) { v.push(p); } else { limit.remove(&p); }
            }
        }
        v.retain(|p| !st.have[*p as usize]);
        st.plist = Some(Arc::new((v, urgent)));
        st.limit = limit;
    }

    /// Pieces a..=b: started ones, then the rarest among peers that have only a part; in file order when all are equally common.
    fn rare_first(st: &St, info: &Info, a: u32, b: u32) -> Vec<u32> {
        let np = info.npieces();
        let part: Vec<&ConnView> = st.conns.values().filter(|c| !c.is_seed(np)).collect();
        let n: Vec<u32> = (a..=b).map(|p| part.iter().filter(|c| c.has(p)).count() as u32).collect();
        let mut v: Vec<u32> = (a..=b).collect();
        if n.iter().all(|x| *x == n[0]) { return v; }
        v.sort_by_cached_key(|p| (!st.prog.contains_key(p), n[(*p - a) as usize], rand::random::<u32>()));
        v
    }

    /// Who may download from us: the peers that give us the most, and two others in turn (so new ones can prove themselves).
    /// Nobody once we have what we want.
    fn choke_round(&self, active: bool) {
        let mut st = self.st.lock().unwrap();
        let now = Instant::now();
        let dt = st.choke_t.map_or(f64::MAX, |t| now.duration_since(t).as_secs_f64());
        let on = active && upload_on() && st.nhave > 0;
        let free = on && st.conns.values().filter(|c| c.up).count() < 6 && st.conns.values().any(|c| c.interested && !c.up);
        if on && dt < 10.0 && !(free && dt > 1.0) { return; }
        if !on { for c in st.conns.values_mut() { c.up = false; } return; }
        st.choke_t = Some(now);
        for c in st.conns.values_mut() {
            if dt < 1000.0 { let s = (c.got - c.got_mark) as f64 / dt; c.speed = if dt < 5.0 { 0.8 * c.speed + 0.2 * s } else { s }; }
            c.got_mark = c.got;
        }
        let mut v: Vec<(u64, f64)> = st.conns.iter().filter(|(_, c)| c.interested).map(|(i, c)| (*i, c.speed)).collect();
        v.sort_by(|a, b| b.1.total_cmp(&a.1));
        let mut keep: HashSet<u64> = v.iter().filter(|x| x.1 > 1000.0).take(4).map(|x| x.0).collect();
        // optimistic slots last 30 s
        let slots = 6 - keep.len();
        let mut opt: Vec<(bool, f64, u32, u64)> = v.iter().filter(|x| !keep.contains(&x.0)).map(|x| {
            let c = &st.conns[&x.0];
            let age = c.opt_t.map_or(f64::MAX, |t| now.duration_since(t).as_secs_f64());
            (!(c.up && age < 30.0), -age, rand::random(), x.0)
        }).collect();
        opt.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.total_cmp(&b.1)).then(a.2.cmp(&b.2)));
        for o in opt.iter().take(slots) {
            if o.0 { st.conns.get_mut(&o.3).unwrap().opt_t = Some(now); }
            keep.insert(o.3);
        }
        for (i, c) in st.conns.iter_mut() { c.up = keep.contains(i); }
    }

    /// The pieces we have as a bitfield message body, and where the have log stands; None when there is nothing to show.
    pub fn bitfield(&self) -> (Option<Vec<u8>>, usize) {
        let st = self.st.lock().unwrap();
        if st.nhave == 0 { return (None, st.have_log.len()); }
        let mut v = vec![0u8; st.have.len().div_ceil(8)];
        for (i, h) in st.have.iter().enumerate() { if *h { v[i / 8] |= 0x80 >> (i % 8); } }
        (Some(v), st.have_log.len())
    }

    /// Bytes of a verified piece, for a peer that asked.
    pub fn read_verified(&self, p: u32, off: u32, len: u32) -> Option<Vec<u8>> {
        {
            let st = self.st.lock().unwrap();
            let info = st.info.as_ref()?;
            if !st.have.get(p as usize).copied()? || off as u64 + len as u64 > info.piece_size(p) { return None; }
        }
        let info = self.info()?;
        let mut b = vec![0u8; len as usize];
        self.file().ok()?.read_exact_at(&mut b, p as u64 * info.piece_len + off as u64).ok()?;
        // it may have been trimmed while we read
        let there = self.st.lock().unwrap().have.get(p as usize).copied().unwrap_or(false);
        there.then_some(b)
    }

    pub fn downloaded(&self) -> u64 { self.st.lock().unwrap().down }

    /// Still needs data and has someone to get it from.
    pub fn downloading(&self) -> bool {
        let st = self.st.lock().unwrap();
        st.plist.as_ref().map_or(true, |p| !p.0.is_empty()) && st.conns.values().any(|c| c.unchoked)
    }

    /// How many blocks may be asked for now (of n), when the torrent is held to a speed.
    pub fn allowance(&self, n: usize) -> usize {
        let cap = self.cap.load(Ordering::Relaxed) as f64;
        if cap == 0.0 { return n; }
        let mut b = self.budget.lock().unwrap();
        let now = Instant::now();
        let dt = b.1.map_or(0.0, |t| now.duration_since(t).as_secs_f64());
        b.0 = (b.0 + dt * cap).min((cap * 0.25).max(4.0 * BLOCK as f64));
        b.1 = Some(now);
        n.min((b.0 / BLOCK as f64) as usize)
    }

    /// Blocks actually asked for count against the allowance.
    pub fn spend(&self, n: usize) {
        if self.cap.load(Ordering::Relaxed) > 0 { self.budget.lock().unwrap().0 -= (n as u64 * BLOCK) as f64; }
    }

    /// Up to n blocks for a connection: pieces in priority order; within the urgent window a block
    /// requested from another peer more than a moment ago is requested again.
    pub fn pick(&self, conn: u64, n: usize) -> Vec<(u32, u32, u32)> {
        let mut guard = self.st.lock().unwrap();
        let st = &mut *guard;
        let Some(info) = st.info.clone() else { return vec![] };
        if st.plist.is_none() { Self::build_plist(st); }
        let pl = st.plist.clone().unwrap();
        let (plist, urgent) = (&pl.0, &pl.1);
        let now = Instant::now();
        let mut out = vec![];
        let Some(c) = st.conns.get(&conn) else { return vec![] };
        if !c.unchoked || st.banned.contains(&c.addr) { return vec![]; }
        let bad_from = &st.bad_from;
        let has = |p: u32| c.has(p) && !bad_from.get(&p).map_or(false, |s| s.contains(&c.addr));
        // urgency follows the readers as they move, not only where they were when priorities were built
        let rpos: Vec<u64> = st.readers.values().copied().collect();
        let near = |p: u32| { let a = p as u64 * info.piece_len; rpos.iter().any(|&r| a < r + URGENT && a + info.piece_len > r) };
        // shared files: (group, member, file start, file end) in torrent offsets
        let groups: Vec<(Arc<crate::group::Group>, usize, u64, u64)> = st.groups.iter()
            .filter_map(|(fi, (g, m))| info.files.get(*fi).map(|e| (g.clone(), *m, e.offset, e.offset + e.len))).collect();
        let mut imported: Vec<u32> = vec![];
        let file = if groups.is_empty() { None } else { self.file().ok() };
        for &p in plist.iter() {
            if out.len() >= n { break; }
            if st.have[p as usize] || !has(p) { continue; }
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
        // nothing new left for this peer: help with blocks that wait at slower ones; the first copy wins, the others are cancelled
        let mut dup = false;
        if out.len() < n && c.outstanding.len() < 16 && (groups.is_empty() || !st.window.is_empty()) && c.dup_t.map_or(true, |t| now.duration_since(t) > Duration::from_millis(200)) {
            dup = true;
            let max = out.len() + (n - out.len()).min(32);
            for &p in plist.iter() {
                if out.len() >= max { break; }
                if st.have[p as usize] || !has(p) || st.limit.contains_key(&p) { continue; }
                let Some(pr) = st.prog.get_mut(&p) else { continue };
                for b in 0..pr.recv.len() {
                    if out.len() >= max { break; }
                    let rq = &pr.req[b];
                    if pr.recv[b] || rq.is_empty() || rq.len() >= 3 || rq.iter().any(|x| x.0 == conn || now.duration_since(x.1) < Duration::from_secs(2)) { continue; }
                    pr.req[b].push((conn, now));
                    out.push((p, b as u32 * BLOCK as u32, (info.piece_size(p) - b as u64 * BLOCK).min(BLOCK) as u32));
                }
            }
        }
        if let Some(c) = st.conns.get_mut(&conn) {
            if dup { c.dup_t = Some(now); }
            for (p, off, _) in &out { c.outstanding.insert((*p, off / BLOCK as u32)); }
        }
        for p in &imported { st.received.insert(*p); }
        drop(guard);
        // pieces completed from other swarms' bytes: our own hashes check them
        for p in imported { self.verify(&info, p); }
        out
    }

    pub fn block_len(&self, p: u32, b: u32) -> u32 {
        self.info().map_or(BLOCK as u32, |i| (i.piece_size(p).saturating_sub(b as u64 * BLOCK)).min(BLOCK) as u32)
    }

    /// Someone is playing: requests queued deep at a peer would delay what a seek needs.
    pub fn streaming(&self) -> bool { !self.st.lock().unwrap().readers.is_empty() }

    /// Of these requested blocks, the ones outside every reader's window.
    pub fn far_from_readers(&self, blocks: impl Iterator<Item = (u32, u32)>) -> Vec<(u32, u32)> {
        let st = self.st.lock().unwrap();
        let Some(info) = st.info.as_ref() else { return vec![] };
        if st.readers.is_empty() { return vec![]; }
        let w = AHEAD.load(Ordering::Relaxed);
        blocks.filter(|(p, b)| {
            let a = *p as u64 * info.piece_len + *b as u64 * BLOCK;
            !st.readers.values().any(|&r| a + BLOCK > r && a < r + w)
        }).collect()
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
        if st.groups.get(&fi).is_some_and(|(a, _)| Arc::ptr_eq(a, &g)) { return; }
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
            let others: Vec<u64> = pr.req[bi].drain(..).map(|x| x.0).filter(|x| *x != conn).collect();
            let done = pr.nrecv == nb;
            for o in others { if let Some(c) = st.conns.get_mut(&o) { c.cancel.push((p, b)); } }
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

    /// Does the piece match its hash? None: the hash is not known yet (v2: it comes from peers).
    pub fn check(&self, info: &Info, p: u32, data: &[u8]) -> Option<bool> {
        let Some(l) = &info.v2 else { return Some(<[u8; 20]>::from(Sha1::digest(data)) == info.hashes[p as usize]) };
        let f = l.file_of(p);
        if f.n == 1 { return Some(v2::piece_hash(data, data.len().div_ceil(BLOCK as usize).next_power_of_two()) == f.root); }
        let want = self.st.lock().unwrap().layer[p as usize];
        (want != [0; 32]).then(|| v2::piece_hash(data, 1 << l.base) == want)
    }

    /// Checks a piece received in full. Without its hash (v2) it waits: on_hashes comes back to it.
    fn verify(&self, info: &Info, p: u32) {
        let mut buf = vec![0u8; info.piece_size(p) as usize];
        let read = self.file().and_then(|f| f.read_exact_at(&mut buf, p as u64 * info.piece_len)).is_ok();
        let Some(ok) = self.check(info, p, &buf).map(|x| x && read) else { return };
        let mut st = self.st.lock().unwrap();
        // checked by someone else meanwhile
        if !st.prog.get(&p).is_some_and(|x| x.nrecv as usize == x.recv.len()) { return; }
        let from = st.prog.remove(&p).map(|x| x.from).unwrap_or_default();
        if ok {
            st.have[p as usize] = true;
            st.nhave += 1;
            st.have_log.push(p);
            if let Some(pl) = st.plist.as_mut() { Arc::make_mut(pl).0.retain(|x| *x != p); }
            let new = Self::note_good(&mut st, &from.iter().copied().collect());
            drop(st);
            self.save_have();
            if new { self.save_good(); }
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

    /// v2: the next piece hashes to ask a connection for: those of the pieces wanted first, from a peer that has them.
    pub fn hash_ask(&self, conn: u64) -> Option<v2::Ask> {
        let mut guard = self.st.lock().unwrap();
        let st = &mut *guard;
        let info = st.info.clone()?;
        let l = info.v2.as_ref()?;
        if st.plist.is_none() { Self::build_plist(st); }
        let pl = st.plist.clone()?;
        let c = st.conns.get(&conn)?;
        let mut last = None;
        let mut skip = None;
        for &p in &pl.0 {
            if st.layer[p as usize] != [0; 32] || !c.has(p) { continue; }
            let f = l.file_of(p);
            let Some(a) = v2::Ask::new(f, l.base, p - f.first) else { continue };
            if a.proofs > 0 && st.no_proof.contains(&conn) {
                if skip.replace(f.first) == Some(f.first) || st.hash_no.get(&(f.first, c.addr)).is_some_and(|t| t.elapsed() < Duration::from_secs(30)) { continue; }
                if st.whole.get(&f.first).is_some_and(|w| w.t.elapsed() > Duration::from_secs(10)) { st.whole.remove(&f.first); }
                let w = st.whole.entry(f.first).or_insert_with(|| Whole { conn, t: Instant::now(), asked: 0, got: vec![None; v2::chunks(f)] });
                if w.conn != conn || w.asked == w.got.len() { continue; }
                w.asked += 1;
                return Some(v2::Ask::unproved(f, l.base, w.asked as u32 - 1));
            }
            let key = f.first + a.index;
            if last.replace(key) == Some(key) { continue; }
            if st.hash_req.get(&key).is_some_and(|x| x.1.elapsed() < Duration::from_secs(4)) { continue; }
            if st.hash_no.get(&(key, c.addr)).is_some_and(|t| t.elapsed() < Duration::from_secs(30)) { continue; }
            st.hash_req.insert(key, (conn, Instant::now()));
            return Some(a);
        }
        None
    }

    /// v2: an answer to a hash request (body None: refused). Proved hashes are kept, and pieces that waited for them checked.
    pub fn on_hashes(&self, conn: u64, a: &v2::Ask, body: Option<&[u8]>) {
        let Some(info) = self.info() else { return };
        let Some(l) = &info.v2 else { return };
        if let Some(f) = l.files.iter().find(|f| f.root == a.root && a.proofs == 0 && f.n.next_power_of_two() > a.count) { return self.on_whole(conn, &info, l, f, a, body); }
        // files with the same content have the same root
        let same: Vec<&v2::File> = l.files.iter().filter(|f| f.root == a.root && v2::Ask::new(f, l.base, a.index).as_ref() == Some(a)).collect();
        if same.is_empty() { return; }
        let hs = body.and_then(|b| a.check(b));
        let mut ready = vec![];
        {
            let mut st = self.st.lock().unwrap();
            let addr = st.conns.get(&conn).map(|c| c.addr);
            for f in &same {
                let key = f.first + a.index;
                if st.hash_req.get(&key).is_some_and(|x| x.0 == conn) { st.hash_req.remove(&key); }
                let Some(hs) = &hs else {
                    // refused with a proof: some clients never send one, this peer is asked for all hashes of the file instead
                    if body.is_none() && a.proofs > 0 && st.no_proof.insert(conn) { continue; }
                    if let Some(x) = addr { st.hash_no.insert((key, x), Instant::now()); }
                    continue;
                };
                ready.extend(self.keep_hashes(&mut st, key, &hs[..(f.n - a.index).min(a.count) as usize]));
            }
        }
        for p in ready { self.verify(&info, p); }
        self.wake.notify_waiters();
    }

    /// Stores proved hashes from piece key on; returns the pieces that waited for them.
    fn keep_hashes(&self, st: &mut St, key: u32, hs: &[v2::Hash]) -> Vec<u32> {
        st.layer[key as usize..][..hs.len()].copy_from_slice(hs);
        let file = std::fs::OpenOptions::new().write(true).create(true).truncate(false).open(self.dir.join("layer"));
        if let Ok(x) = file { let _ = x.write_all_at(&hs.concat(), key as u64 * 32); }
        (key..key + hs.len() as u32).filter(|p| st.prog.get(p).is_some_and(|x| x.nrecv as usize == x.recv.len())).collect()
    }

    /// A part of a file's hashes sent without proof: with the last part the root shows whether they are right.
    fn on_whole(&self, conn: u64, info: &Info, l: &v2::Layout, f: &v2::File, a: &v2::Ask, body: Option<&[u8]>) {
        let all = {
            let mut st = self.st.lock().unwrap();
            let addr = st.conns.get(&conn).map(|c| c.addr);
            let Some(w) = st.whole.get_mut(&f.first).filter(|w| w.conn == conn) else { return };
            let part = body.filter(|b| b.len() == 32 * a.count as usize).map(|b| b.chunks_exact(32).map(|c| c.try_into().unwrap()).collect());
            match (part, w.got.get_mut((a.index / a.count) as usize)) {
                (Some(v), Some(x)) => { *x = Some(v); w.t = Instant::now(); }
                _ => {
                    st.whole.remove(&f.first);
                    if let Some(x) = addr { st.hash_no.insert((f.first, x), Instant::now()); }
                    return;
                }
            }
            if w.got.iter().any(|x| x.is_none()) { return; }
            st.whole.remove(&f.first).unwrap().got.into_iter().flatten().flatten().collect()
        };
        let hs = v2::whole_layer(f, l.base, all);
        let mut ready = vec![];
        {
            let mut st = self.st.lock().unwrap();
            match &hs {
                Some(hs) => for g in l.files.iter().filter(|g| g.root == f.root && g.n == f.n) { ready.extend(self.keep_hashes(&mut st, g.first, hs)); },
                None => if let Some(x) = st.conns.get(&conn).map(|c| c.addr) { st.hash_no.insert((f.first, x), Instant::now()); },
            }
        }
        for p in ready { self.verify(info, p); }
        self.wake.notify_waiters();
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
                                       outstanding: HashSet::new(), utp, hp: false, hp_queue: vec![], interested: false, up: false,
                                       opt_t: None, got_mark: 0, speed: 0.0, cancel: vec![], dup_t: None });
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
        for (a, flags) in v {
            if a.port() == 0 { continue; }
            if !st.peers.contains_key(&a) { peer::count(9); }
            let r = st.peers.entry(a).or_default();
            if !r.ever && !r.connected && r.fails == 0 { r.pex = Some(r.pex == Some(true) || flags & 0x10 != 0); }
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
        let Some(n) = st.peers.get(&a).filter(|r| r.hp_n < 4 && !r.connected && r.hp_t.map_or(true, |t| t.elapsed() > Duration::from_secs(15))).map(|r| r.hp_n) else { return };
        let Some(rs) = st.relays.get(&a).cloned() else { return };
        // any relay: outgoing TCP shares the uTP port, so it sees the right one (uTP relays first)
        let mut rs: Vec<u64> = rs.into_iter().filter(|id| st.conns.get(id).map_or(false, |c| c.hp)).collect();
        rs.sort_by_key(|id| !st.conns[id].utp);
        if rs.is_empty() { return; }
        // each try goes through another relay
        let id = rs[n as usize % rs.len()];
        st.conns.get_mut(&id).unwrap().hp_queue.push(a);
        if let Some(r) = st.peers.get_mut(&a) { r.hp_n += 1; r.hp_t = Some(Instant::now()); }
        drop(st);
        self.wake.notify_waiters();
    }

    /// A holepunch connect for a: false if a is connected or being dialed already.
    pub fn hp_start(&self, a: SocketAddr) -> bool {
        let mut st = self.st.lock().unwrap();
        let r = st.peers.entry(a).or_default();
        if r.connected || r.dialing { return false; }
        r.dialing = true;
        true
    }

    /// The relay does not know that peer (any more): another one may be asked right away.
    pub fn hp_error(&self, a: SocketAddr) { if let Some(r) = self.st.lock().unwrap().peers.get_mut(&a) { r.hp_t = None; } }

    /// The port peers reach us on: the uTP socket's (outgoing TCP and the TCP listener use the same number).
    pub fn our_port(&self) -> u16 { self.utp.as_ref().map(|u| u.port()).unwrap_or(self.port) }

    /// A peer answered a knock: it is reachable over uTP now, dial it at once.
    pub fn knock_reply(&self, a: SocketAddr) {
        if let Some(r) = self.st.lock().unwrap().peers.get_mut(&a) {
            if !r.connected { r.next_try = None; r.fails = 0; r.tr = Some(peer::Tr::Utp); r.knocked_back = true; peer::count(15); }
        }
    }

    /// Whether to take an incoming connection from this address (marks it connected).
    pub fn take_incoming(&self, a: SocketAddr) -> bool {
        if !self.wants_anything() { return false; }
        let mut st = self.st.lock().unwrap();
        if st.conns.len() >= MAX_CONNS + 40 || st.banned.contains(&a) { return false; }
        let r = st.peers.entry(a).or_default();
        if r.connected { return false; }
        r.connected = true;
        r.ever = true;
        true
    }

    /// An incoming connection that failed before it ran.
    pub fn drop_incoming(&self, a: SocketAddr) { if let Some(r) = self.st.lock().unwrap().peers.get_mut(&a) { r.connected = false; } }

    /// Peers to knock on now: known, unreachable so far, not knocked on lately.
    fn knock_due(&self, n: usize) -> Vec<SocketAddr> {
        let mut st = self.st.lock().unwrap();
        let mut v: Vec<(Option<Instant>, SocketAddr)> = st.peers.iter()
            .filter(|(a, r)| r.fails > 0 && !r.connected && !r.dialing && a.is_ipv4() && r.knock_t.map_or(true, |t| t.elapsed() > KNOCK_EVERY))
            .map(|(a, r)| (r.knock_t, *a)).collect();
        v.sort();
        v.truncate(n);
        for (_, a) in &v { if let Some(r) = st.peers.get_mut(a) { r.knock_t = Some(Instant::now()); } }
        v.into_iter().map(|x| x.1).collect()
    }

    pub fn hp_done(&self, a: SocketAddr, ok: bool) {
        if let Some(r) = self.st.lock().unwrap().peers.get_mut(&a) { r.dialing = false; r.connected = ok; if ok { r.tr = Some(peer::Tr::Utp); } }
    }

    pub fn conn_drop(&self, id: u64, good: bool) {
        let out: Vec<_> = {
            let mut st = self.st.lock().unwrap();
            let Some(c) = st.conns.remove(&id) else { return };
            st.hash_req.retain(|_, x| x.0 != id);
            st.whole.retain(|_, w| w.conn != id);
            st.no_proof.remove(&id);
            let known = st.peers.len();
            if let Some(r) = st.peers.get_mut(&c.addr) {
                r.connected = false;
                if good { r.fails = 0; r.next_try = Some(Instant::now() + Duration::from_secs(if known < 60 { 4 } else { 20 })); }
                else { r.fails += 1; r.next_try = Some(Instant::now() + retry_after(r.fails, known)); }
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
        if st.info.is_none() { return self.used.lock().unwrap().elapsed() < if self.peek.load(Ordering::Relaxed) { PEEK_UNUSED } else { UNUSED }; }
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
                since.is_none() || (st.conns.len() < 8 && since.unwrap() > Duration::from_secs(if st.conns.len() < 3 { 15 } else { 30 })) || since.unwrap() > Duration::from_secs(300)
            };
            if need_lookup && self.wants_anything() {
                self.st.lock().unwrap().last_lookup = Some(Instant::now());
                let (d, ih, tx, port) = (self.dht.clone(), self.ih, ptx.clone(), self.our_port());
                tokio::spawn(async move { d.get_peers(ih, tx, Duration::from_secs(12), Some(port)).await });
                // trackers are asked less often than the DHT
                let ask = { let mut st = self.st.lock().unwrap(); let due = st.last_announce.map_or(true, |t| t.elapsed() > Duration::from_secs(60)); if due { st.last_announce = Some(Instant::now()); } due };
                for url in tracker::TRACKERS.iter().filter(|_| ask) {
                    let (t, tx) = (self.clone(), ptx.clone());
                    tokio::spawn(async move {
                        if let Some(a) = tracker::announce(url, &t.ih, &t.peer_id, t.our_port()).await {
                            { let mut st = t.st.lock().unwrap(); st.tracker_seeds = st.tracker_seeds.max(a.seeders); }
                            for p in a.peers { let _ = tx.send(p); }
                        }
                    });
                }
            }
            // peers we failed to dial that a connected peer knows: ask for holepunches (PEX often arrives after the dial failed)
            let hp: Vec<SocketAddr> = {
                let st = self.st.lock().unwrap();
                st.relays.keys().filter(|a| st.peers.get(*a).map_or(false, |r| r.hp_due())).take(8).copied().collect()
            };
            for a in hp { self.hp_request(a); }
            // new peers in, then dial the ones due
            let mut got = false;
            while let Ok(p) = prx.try_recv() { self.add_peers([p]); got = true; }
            let active = self.wants_anything();
            self.choke_round(active);
            crate::share::tick();
            // what is rare changes as peers come and go
            {
                let mut st = self.st.lock().unwrap();
                if st.readers.is_empty() && st.order_t.map_or(true, |t| t.elapsed() > Duration::from_secs(10)) { st.order_t = Some(Instant::now()); st.plist = None; }
            }
            // keep our NAT open for the peers we could not reach
            if let (true, Some(u)) = (active, &self.utp) {
                if std::env::var_os("BDX_NO_KNOCK").is_none() {
                    for a in self.knock_due(knock_quota()) { u.knock(a).await; }
                }
            }
            let to_dial: Vec<SocketAddr> = {
                let mut st = self.st.lock().unwrap();
                let now = Instant::now();
                let room = if !active { 0 } else if self.peek.load(Ordering::Relaxed) { PEEK_CONNS.saturating_sub(st.conns.len() + st.peers.values().filter(|r| r.dialing).count()) } else { MAX_CONNS.saturating_sub(st.conns.len()) };
                let mut v: Vec<_> = st.peers.iter().filter(|(a, r)| !r.connected && !r.dialing && r.next_try.map_or(true, |t| t <= now) && !st.banned.contains(*a))
                    .map(|(a, r)| (st.is_junk(a), r.fails, !r.proven, rand::random::<u32>(), *a)).collect();
                v.sort();
                let v: Vec<_> = v.into_iter().take(room.min(dials.available_permits())).map(|x| x.4).collect();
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
                    let (mse, pref, fails) = t.st.lock().unwrap().peers.get(&a).map_or((false, None, 0), |r| (r.mse, r.tr, r.fails));
                    // a quick pass over everyone first; later tries wait longer
                    let limit = Duration::from_millis(if fails == 0 { 2500 } else { 5000 });
                    let mut res = peer::connect(&t, a, mse, pref, limit).await;
                    let mut used = mse;
                    // closed at once in a network where nobody ever answered: a fake peer, encryption will not help
                    let fake = matches!(res, Err(peer::Fail::Closed)) && t.st.lock().unwrap().is_junk(&a);
                    if !mse && !fake && matches!(res, Err(peer::Fail::Closed | peer::Fail::Timeout)) {
                        let pref = pref.or(Some(peer::Tr::Tcp));
                        res = peer::connect(&t, a, true, pref, limit).await;
                        used = true;
                    }
                    if matches!(res, Err(peer::Fail::Dial)) { t.hp_request(a); }
                    drop(permit);
                    {
                        let mut st = t.st.lock().unwrap();
                        let known = st.peers.len();
                        if let Some(n) = net16(&a) {
                            let e = st.nets.entry(n).or_default();
                            match &res { Ok(_) => e.1 += 1, Err(peer::Fail::Closed) => e.0 += 1, _ => {} }
                        }
                        if let Some(r) = st.peers.get_mut(&a) {
                            r.dialing = false;
                            // the first dial only: is a peer flagged reachable by PEX easier to reach?
                            if let Some(f) = r.pex.take() { peer::count(if f { 18 } else { 20 }); if !matches!(res, Err(peer::Fail::Dial)) { peer::count(if f { 19 } else { 21 }); } }
                            if let Ok((_, _, tr)) = &res { if std::mem::take(&mut r.knocked_back) { peer::count(16); } r.connected = true; r.ever = true; r.mse = used; r.tr = Some(*tr); }
                            else { r.fails += 1; r.tr = None; r.why = res.as_ref().err().copied();
                                // answers knocks but not a handshake: leave it alone for a while
                                if std::mem::take(&mut r.knocked_back) { r.knock_t = Some(Instant::now() + Duration::from_secs(300)); }
                                r.next_try = Some(Instant::now() + retry_after(r.fails, known)); }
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
                self.t.seeks.fetch_add(1, Ordering::Relaxed);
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
                let moved = st.window.contains_key(&self.f) && abs / info.piece_len != (abs + r) / info.piece_len;
                let rebuild = moved || st.plist.as_ref().map_or(true, |pl| pl.0.first().map_or(false, |p| (*p as u64 + 1) * info.piece_len <= abs));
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
