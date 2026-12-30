//! bdx-crawler: discovers torrents in the Mainline DHT and downloads their metadata, fast.
//!
//! 1. Discovery: BEP 51 sample_infohashes over every node we learn about (find_node as fallback),
//!    re-sampling BEP 51 nodes when their interval expires. Passive: answers incoming queries
//!    and logs infohashes from get_peers / announce_peer.
//! 2. Peers: a full iterative get_peers per new infohash (the sampling node first, then --alpha queries
//!    in flight toward the --near closest node IDs, at most --lk-budget packets): full lookups found peers for 94%
//!    of hashes this way vs 33% asking the sampling node only. Swarms with peers go on a refresh cycle
//!   : one round to the nodes that held peers + the closest that answered (~10 packets), every
//!    10 min if someone wanted it, 30 min if >= 20 peers, 3 h otherwise; a full lookup instead when the
//!    nodes are > 6 h old or return nothing; dead swarms re-checked daily. Every lookup and refresh is
//!    logged to --live-out (ih, time, peers, f/r, holders). Alive swarms without metadata get a new job.
//! 3. Metadata (peer.rs, meta.rs): TCP and uTP raced per peer, MSE (mse.rs) retried when a
//!    plaintext handshake is dropped, BEP 9 from the first one that answers, PEX-learned peers
//!    tried next; verified by SHA-1, written as JSON lines.
//!    A sample of jobs probes BEP 55 holepunch through the winning peer (--hp). A sample of jobs
//!    that failed is retried over WebTorrent (wt.rs, --wt): WebRTC peers via a WebSocket tracker.
//!    --dial-rate caps new outgoing connections per second (TCP + uTP SYN): hosting providers
//!    null-route IPs that open too many connections to distinct hosts.
//! 4. IPv6 (BEP 32, --ipv6 auto|0|1): a second DHT socket, nodes6 / 18-byte values, v6 peers over
//!    TCP and uTP, PEX added6, BEP 55 with v6 addresses.
//! 5. Trap (trap.rs, --trap-port P): after a lookup we announce_peer ourselves on P to the nodes that
//!    gave us tokens; peers downloading that torrent dial us (TCP or uTP, plain or MSE), which gets
//!    through their NAT, and we take the metadata from them. --trap-share of the packet budget.
//!
//! Usage: bdx-crawler --duration 120 --pps 2000 --out data/crawl/ih.bin
//!        [--meta-out data/crawl/meta.jsonl] [--meta-conc 500] [--gp-share 0.5] [--fetch-secs 6] [--port 0]
//!        [--nodes data/crawl/nodes.txt] [--near 8] [--near-prio 0] [--utp 1] [--pex 0] [--mse 1] [--par 4] [--hp 0.0]
//!        [--wt wss://tracker --wt-sample 0.05 --wt-offers 3] [--dial-rate 0] [--ipv6 auto]
//!        [--trap-port 0 --trap-share 0.2 --trap-conc 2000 --trap-cap 300000 --trap-in-max 300 --ann-max 500 --ann-empty 0] [--mem-mb 700]
//!        bdx-crawler log-dump FILE   (a binary log as text: ih.bin, *.done.bin, live.bin)
//!        [--live-mb 512] [--dedup-only 1]   (remove repeats from the queues of --queue-dir and exit)
//!        bdx-crawler probe --ih HEX --peers ip:port,... [--utp 1] [--pex 1] [--hp 1] [--fetch-secs 10]
//!                          [--wt ws://127.0.0.1:PORT --wt-local 1]
//!        bdx-crawler replay --jobs FILE [--conc 300] [feature flags]   (FILE from --jobs-out)
//!        bdx-crawler trap --ih HEX --trap-port P [--secs 20]   (wait for one peer to dial in; self-test)
//! 6. Nothing found is dropped, everything is deduplicated (store.rs): every infohash ever seen sits in
//!    one compact map (12 bytes: which nodes showed it, demand, state, failed attempts) loaded at start from
//!    --out and --meta-out, so restarts don't redo work. Lookups wait in a 32-level priority queue (distinct
//!    nodes holding the hash, -failed attempts), metadata jobs in another
//!    (live peers), both spilling to --queue-dir on disk. A lookup without peers or a failed job is retried
//!    after 10 min, 1 h, 6 h, then daily. Incoming get_peers teach us new hashes but don't raise priority.
//! Known-good nodes are loaded from --nodes at start (before the bootstrap routers) and saved back
//! every 10 s and at exit, so a restart doesn't depend on the routers answering.
//! Prints metrics every 10 s and a final "SUMMARY {...}" line.

#![recursion_limit = "256"]

mod junk;
mod lists;
mod mmsg;
mod nodes;
mod banned;
mod nets;
mod bencode;
mod bloom;
mod crowd;
mod dhtkv;
mod dist;
mod hashlog;
mod torrent;
mod tried;
mod meta;
mod mse;
mod peer;
mod store;
mod segext;
mod segidx;
mod pubr;
mod rutracker;
mod source;
mod tracker;
mod trkreg;
mod trap;
mod utp;
mod words;
mod wt;

use bencode::{decode, B};
use rand::Rng;
use serde_json::json;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap, HashMap, HashSet, VecDeque};
use std::fs::OpenOptions;
use std::io::{BufWriter, Write};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, Semaphore};

const BOOTSTRAP: &[&str] = &[
    "router.bittorrent.com:6881",
    "dht.transmissionbt.com:6881",
    "router.utorrent.com:6881",
    "dht.libtorrent.org:25401",
    "dht.aelitis.com:6881",
];
const NODES_SAVE_MAX: usize = 5000;
const IDS_CAP: usize = 1_000_000;
const SEEN_CAP: usize = 250_000;
/// nodes known to answer, for the lookups to start from
const GOOD_NODES: usize = 200_000;
/// nodes waiting to be asked for samples (--node-queue): answers bring new nodes ~10x faster than they are asked
const NODE_QUEUE: &str = "200000";
/// BEP 51 nodes waiting for their interval to pass
/// peer -> waiting swarms entries (--express)
const WAITING_CAP: usize = 200_000;
/// retry delays after a lookup without peers or a failed metadata job: 10 min, 1 h, 6 h, then daily, forever
const RETRY_SECS: [u64; 4] = [600, 3600, 6 * 3600, 24 * 3600];
/// items kept in memory per queue bucket; the rest waits on disk (nothing is dropped)
const MEM_LK: usize = 20_000;
const MEM_META: usize = 2_000;
const MEM_RETRY: usize = 20_000;
// infohash states (one dedup map for discovery, lookups, metadata jobs and retries)
const S_NONE: u8 = 0;
const S_QUEUED: u8 = 1;
const S_LOOKUP: u8 = 2;
const S_META: u8 = 3;
const S_DONE: u8 = 4;
const S_RETRY: u8 = 5;
/// new hashes that wait for a merge into the map
const MERGE_AT: usize = 1 << 18;

/// What we know about one infohash, packed in 32 bits: which nodes showed it (a bit per IP hash,
/// popcount ~ distinct nodes), state, failed attempts, demand (incoming get_peers seen), refresh cycle flag,
/// cp: its one copy waits in the lookup queue on disk, in bucket qp (whatever st is: a hash looked up from the hot queue
/// leaves its copy there, and going back to S_QUEUED needs no new one).
#[derive(Default, Clone, Copy)]
struct Ent { mask: u32, st: u8, tries: u8, dem: u8, rf: bool, qp: u8, cp: bool }

impl Ent {
    fn pack(&self) -> u32 { (self.mask & 0xffff) | (self.st as u32 & 7) << 16 | (self.tries.min(15) as u32) << 19 | (self.dem.min(3) as u32) << 23 | (self.rf as u32) << 25 | (self.qp as u32 & 31) << 26 | (self.cp as u32) << 31 }
    fn unpack(v: u32) -> Ent { Ent { mask: v & 0xffff, st: ((v >> 16) & 7) as u8, tries: ((v >> 19) & 15) as u8, dem: ((v >> 23) & 3) as u8, rf: (v >> 25) & 1 == 1, qp: ((v >> 26) & 31) as u8, cp: v >> 31 == 1 } }
}

fn ent(st: &State, ih: &[u8; 20]) -> Option<Ent> { st.tr.get(store::key(ih)).map(Ent::unpack) }
fn put(st: &mut State, ih: &[u8; 20], e: Ent) { st.tr.set(store::key(ih), e.pack()); }
fn is_done(st: &Mutex<State>, ih: &[u8; 20]) -> bool { ent(&st.lock().unwrap(), ih).is_some_and(|e| e.st == S_DONE) }

/// What the map may forget when it is full (--track-mb), the highest first: a hash waiting for its next retry, the more failed
/// tries the sooner, and sooner by 8 tries if no node has ever shown it, only someone asked for it (13% of these have peers,
/// 90% of the shown ones). If the DHT shows a forgotten hash again it is simply new; age says nothing: two thirds of the
/// metadata come from hashes older than three days (exp/19). None: in work, queued or has its metadata.
fn forget_score(v: u32) -> Option<u8> {
    let e = Ent::unpack(v);
    (e.st == S_RETRY && !e.cp).then(|| e.tries + if e.mask == 0 { 8 } else { 0 })
}

/// Lookup priority 0..31: distinct nodes that hold the hash (more nodes ~ more announcing peers),
/// -2 per failed attempt. Demand (incoming get_peers) doesn't count: 13% of the hashes others ask for have peers
/// against 90% of the sampled ones, 0.9 against 11 metadata per 1000 packets (exp/13).
fn prio(e: &Ent) -> usize {
    (e.mask.count_ones() as i32 - 2 * e.tries as i32).clamp(0, 31) as usize
}

fn ip_bit(a: &SocketAddr) -> u32 {
    let x = match a.ip() { IpAddr::V4(v) => u32::from_be_bytes(v.octets()) as u64, IpAddr::V6(v) => u64::from_be_bytes(v.octets()[..8].try_into().unwrap()) };
    1 << (x.wrapping_mul(0x9E37_79B9_7F4A_7C15) >> 60)
}

fn unhex20(s: &str) -> Option<[u8; 20]> {
    let b = s.as_bytes();
    if b.len() < 40 { return None; }
    let mut out = [0u8; 20];
    for i in 0..20 { out[i] = u8::from_str_radix(std::str::from_utf8(&b[2 * i..2 * i + 2]).ok()?, 16).ok()?; }
    Some(out)
}

fn put_addr(v: &mut Vec<u8>, a: &SocketAddr) {
    match a {
        SocketAddr::V4(x) => { v.push(4); v.extend_from_slice(&x.ip().octets()); v.extend_from_slice(&x.port().to_be_bytes()); }
        SocketAddr::V6(x) => { v.push(6); v.extend_from_slice(&x.ip().octets()); v.extend_from_slice(&x.port().to_be_bytes()); }
    }
}

fn get_addr(b: &[u8], i: &mut usize) -> Option<SocketAddr> {
    let t = *b.get(*i)?; *i += 1;
    match t {
        4 => { let s = b.get(*i..*i + 6)?; *i += 6; Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(s[0], s[1], s[2], s[3])), u16::from_be_bytes([s[4], s[5]]))) }
        6 => { let s = b.get(*i..*i + 18)?; *i += 18; let ip: [u8; 16] = s[..16].try_into().unwrap(); Some(SocketAddr::new(IpAddr::V6(Ipv6Addr::from(ip)), u16::from_be_bytes([s[16], s[17]]))) }
        _ => None,
    }
}

/// Lookup queue item: infohash, origin node (the one that sampled it; none for demand and retries),
/// deferred flag and closer nodes for a near wave.
fn enc_lk(ih: &[u8; 20], origin: Option<SocketAddr>, deferred: bool, extra: &[([u8; 20], SocketAddr)]) -> Vec<u8> {
    let mut v = ih.to_vec();
    v.push(origin.is_some() as u8 | (deferred as u8) << 1);
    if let Some(o) = origin { put_addr(&mut v, &o); }
    v.push(extra.len().min(8) as u8);
    for (n, a) in extra.iter().take(8) { v.extend_from_slice(n); put_addr(&mut v, a); }
    v
}

type LkItem = ([u8; 20], Option<SocketAddr>, bool, Vec<([u8; 20], SocketAddr)>);
fn dec_lk(b: &[u8]) -> Option<LkItem> {
    let ih: [u8; 20] = b.get(..20)?.try_into().ok()?;
    let f = *b.get(20)?; let mut i = 21;
    let origin = if f & 1 == 1 { Some(get_addr(b, &mut i)?) } else { None };
    let n = *b.get(i)? as usize; i += 1;
    let mut ex = vec![];
    for _ in 0..n { let nid: [u8; 20] = b.get(i..i + 20)?.try_into().ok()?; i += 20; ex.push((nid, get_addr(b, &mut i)?)); }
    Some((ih, origin, f & 2 == 2, ex))
}

fn enc_job(ih: &[u8; 20], peers: &[SocketAddr]) -> Vec<u8> {
    let mut v = ih.to_vec();
    for p in peers.iter().take(64) { put_addr(&mut v, p); }
    v
}

fn dec_job(b: &[u8]) -> Option<([u8; 20], Vec<SocketAddr>)> {
    let ih: [u8; 20] = b.get(..20)?.try_into().ok()?;
    let (mut i, mut ps) = (20, vec![]);
    while i < b.len() { ps.push(get_addr(b, &mut i)?); }
    Some((ih, ps))
}

/// Queue item checks (store::Valid): the exact layout each writer makes, so garbage in a file is recognized.
fn ok_lk(b: &[u8]) -> bool { dec_lk(b).is_some_and(|(_, o, d, ex)| b.len() == 22 + o.iter().map(addr_len).sum::<usize>() + ex.iter().map(|(_, a)| 20 + addr_len(a)).sum::<usize>() && b[20] <= 3 && !d) }
fn ok_job(b: &[u8]) -> bool { b.len() > 20 && dec_job(b).is_some() }
fn ok_due(b: &[u8]) -> bool { b.get(..8).is_some_and(|t| (1_700_000_000..now_s() + 30 * 86400).contains(&u64::from_le_bytes(t.try_into().unwrap()))) }
/// due time, hash, tries, then maybe the node that showed the hash
fn ok_retry(b: &[u8]) -> bool { ok_due(b) && (b.len() == 29 || b.len() > 29 && { let mut i = 29; get_addr(b, &mut i).is_some() && i == b.len() }) }
fn ok_refresh(b: &[u8]) -> bool {
    if b.len() < 37 || !ok_due(b) { return false; }
    let mut i = 37;
    (0..b[36]).all(|_| get_addr(b, &mut i).is_some()) && i == b.len()
}
fn addr_len(a: &SocketAddr) -> usize { if a.is_ipv4() { 7 } else { 19 } }

/// Start: the queues are the source of truth for what waits where. Every queue is read once, each infohash keeps one
/// place (its state goes into the map, so a new sighting does not queue it again), repeats are removed from disk.
/// Order of preference: metadata job, lookup someone asked for, waiting retry, plain lookup.
/// With a snapshot of the map (saved by a clean stop) only the short metadata queue is read.
fn restore(st: &mut State, metaq: &mut store::DiskPq, snap: bool) {
    let t = Instant::now();
    let State { tr, lkq, retry, refresh, relk, .. } = st;
    // work that was in flight at the stop is in the queues again; jobs are claimed below
    // (a snapshot from before the cp bit: a queued hash has its copy)
    if snap { tr.each_mut(|v| { let mut e = Ent::unpack(*v); if e.st == S_QUEUED { e.cp = true; } if matches!(e.st, S_LOOKUP | S_META) { e.st = S_NONE; } *v = e.pack(); }); }
    // a whole queue of new keys comes in: fewer, larger merges
    if !snap { tr.merge_at(1 << 22); }
    let mut claim = |ih: &[u8], f: &dyn Fn(&mut Ent) -> bool| -> bool {
        let k = store::key(ih.try_into().unwrap());
        let mut e = tr.get(k).map(Ent::unpack).unwrap_or_default();
        let ok = f(&mut e);
        if ok { tr.set(k, e.pack()); }
        ok
    };
    let free = |e: &mut Ent, s: u8| { let ok = e.st == S_NONE; if ok { e.st = s; } ok };
    let (mut gm, mut gl, mut gr, mut gf) = (store::Gc::default(), store::Gc::default(), store::Gc::default(), store::Gc::default());
    // bucket 31 last: its express copies carry a single peer, the first copy has them all
    for p in (0..31).rev().chain([31]) { gm += metaq.compact(p, |it| claim(&it[..20], &|e| free(e, S_META))); }
    if snap { eprintln!("dedup metadata: {} of {} items kept; other queues as saved, {:.1}s", gm.kept, gm.total, t.elapsed().as_secs_f64()); return; }
    let mut look = |claim: &mut dyn FnMut(&[u8], &dyn Fn(&mut Ent) -> bool) -> bool, r: std::ops::Range<usize>| for p in r.rev() {
        gl += lkq.compact(p, |it| claim(&it[..20], &|e| { let ok = free(e, S_QUEUED); if ok { e.qp = p as u8; e.cp = true; } ok }));
    };
    look(&mut claim, 8..store::NPRIO);
    for q in retry.iter_mut().rev() { gr += q.compact(|it| claim(&it[8..28], &|e| { let ok = free(e, S_RETRY); if ok { e.tries = it[28].min(15); if let Some(o) = get_addr(it, &mut 29) { e.mask |= ip_bit(&o); } } ok })); }
    look(&mut claim, 0..8);
    let rf = |e: &mut Ent| !std::mem::replace(&mut e.rf, true);
    for q in refresh.iter_mut() { gf += q.compact(|it| claim(&it[8..28], &rf)); }
    gf += relk.compact(|it| claim(it, &rf));
    tr.merge_at(MERGE_AT);
    for (n, g) in [("metadata", gm), ("lookup", gl), ("retry", gr), ("refresh", gf)] {
        eprintln!("dedup {n}: {} of {} items kept, {} garbage bytes", g.kept, g.total, g.garbage);
    }
    eprintln!("dedup queues: {:.1}s", t.elapsed().as_secs_f64());
}

/// Queues a lookup. A hash has one copy on disk at most: if it is there already, only the state changes.
fn enqueue(st: &mut State, e: &mut Ent, ih: &[u8; 20], p: usize, origin: Option<SocketAddr>) {
    e.st = S_QUEUED;
    if e.cp { return; }
    e.cp = true;
    e.qp = p as u8;
    st.lkq.push(p, enc_lk(ih, origin, false, &[]));
}

/// a get_peers query not answered within this counts as lost (the lookup moves on without it)
const Q_TIMEOUT: Duration = Duration::from_millis(1500);
/// a refresh waits this long for the remembered nodes
const REFRESH_WAIT: Duration = Duration::from_millis(2000);
/// hard cap on one full lookup
const LK_DEADLINE: Duration = Duration::from_secs(8);
/// lookups in flight at most (each waits for answers; new ones start only when budget is spare)
const LK_MAX: usize = 20_000;
/// refresh classes: wanted now, popular (>= 20 peers), the rest, dead (no peers: full lookup)
const REFRESH_SECS: [u64; 4] = [600, 1800, 3 * 3600, 24 * 3600];
/// remembered holders are re-found by a full lookup after this (82% still answer after 3 h)
const HOLDERS_MAX_AGE: u64 = 6 * 3600;
const MEM_REFRESH: usize = 20_000;

#[derive(Clone, Copy)]
enum Q { Sample, FindNode, GetPeers([u8; 20]) }

#[derive(Clone, Copy, PartialEq)]
enum Kind { Full, Refresh }

/// One get_peers lookup. Full: iterative, alpha queries in flight toward the k closest node IDs
/// (the sampling node first). Refresh: one round to the nodes remembered from the last full lookup.
struct Lookup {
    kind: Kind,
    /// a full lookup started by the refresh cycle (holders too old or the swarm looked dead)
    relk: bool,
    /// candidates by XOR distance, closest first; lost ones are removed
    cand: Vec<([u8; 20], SocketAddr)>,
    asked: HashSet<SocketAddr>,
    infl: Vec<(SocketAddr, Instant)>,
    /// nodes that answered, with their IDs (the closest ones store the announces)
    resp: Vec<([u8; 20], SocketAddr)>,
    /// nodes that returned peers
    holders: Vec<SocketAddr>,
    peers: Vec<SocketAddr>,
    /// how many nodes listed each peer (same index as peers)
    pcount: Vec<u8>,
    origin: Option<SocketAddr>,
    origin_vals: bool,
    pk: u32,
    start: Instant,
    /// refresh: when its nodes were found by a full lookup (unix s)
    t_full: u64,
    /// (node, token) from get_peers answers: lets us announce ourselves there (trap)
    tokens: Vec<(SocketAddr, Vec<u8>)>,
    /// enough peers: ask nobody else, only wait for the answers on their way
    stop: bool,
}

/// How a lookup that starts from the node that showed the hash goes on (--lk-mode; ab: every hash gets one of them by
/// its last bits, and the ab: line compares them).
/// 0: ask it and the closest nodes at once, stop at its first peer; 1: the same, but wait for the answers on their way;
/// 2 (default): ask it alone, the others only if it has no peers (18.5 metadata per 1000 packets against 9.6 for 0, 2026-12-24); 3: the same, but go on until there are --lk-enough peers.
const LK_AB: u8 = 9;
/// columns: lookups, packets, lookups with peers, peers, metadata
type Arm = [u64; 5];

fn lk_mode(st: &State, ih: &[u8; 20]) -> u8 { if st.lk_mode == LK_AB { ih[19] & 3 } else { st.lk_mode } }

fn new_lookup(kind: Kind, origin: Option<SocketAddr>) -> Lookup {
    Lookup { kind, relk: false, cand: vec![], asked: HashSet::new(), infl: vec![], resp: vec![], holders: vec![], peers: vec![], pcount: vec![],
        origin, origin_vals: false, pk: 0, start: Instant::now(), t_full: 0, tokens: vec![], stop: false }
}

struct State {
    /// nodes never asked
    queue: nodes::Areas<(SocketAddr, Q)>,
    /// lookups waiting for get_peers budget, by priority; overflow on disk
    lkq: store::DiskPq,
    gp_out: VecDeque<([u8; 20], SocketAddr)>,
    /// by due time: intervals differ from 1 min to 6 h
    requery: nodes::Nodes,
    pending: HashMap<u32, ([u8; 20], Instant)>,
    lookups: HashMap<[u8; 20], Lookup>,
    timers: BinaryHeap<Reverse<(Instant, [u8; 20], u8)>>,
    ids: BTreeMap<[u8; 20], SocketAddr>,
    next_tid: u32,
    seen: nodes::Seen,
    fn_tried: HashSet<SocketAddr>,
    responded: HashSet<SocketAddr>,
    good: Vec<SocketAddr>,
    bep51: HashSet<SocketAddr>,
    /// every infohash ever seen, with its state: the single dedup point (never cleared)
    tr: store::Track,
    /// failed lookups and jobs, one FIFO per retry delay (so each is ordered by due time)
    retry: Vec<store::DiskFifo>,
    out: BufWriter<std::fs::File>,
    near: usize,
    launch: mpsc::UnboundedSender<([u8; 20], Vec<SocketAddr>)>,
    /// trap: announce_peer packets waiting for send budget (ann_hi: swarms that have peers, sent first)
    ann_hi: VecDeque<([u8; 20], SocketAddr, Vec<u8>)>,
    ann_out: VecDeque<([u8; 20], SocketAddr, Vec<u8>)>,
    trap: Option<Arc<trap::Trap>>,
    /// also announce swarms where the lookup found no peers (--ann-empty 1)
    ann_empty: bool,
    /// full lookup: queries in flight per lookup and packets at most
    alpha: usize,
    lk_budget: u32,
    /// only peers not tried for this torrent before count toward lk_enough; 2: for every second hash, see the ab: line
    lk_new: u8,
    /// swarms with peers, one FIFO per refresh class (so each is ordered by due time)
    refresh: Vec<store::DiskFifo>,
    /// full lookups asked by the refresh cycle
    relk: store::DiskFifo,
    /// liveness log: ih, time, peers, f(ull)/r(efresh), holders
    live: BufWriter<std::fs::File>,
    rf_turn: bool,
    rf_n: u64,
    /// one lookup start in this many goes to the refresh cycle (peer counts in the liveness log); 0: no cycle at all
    rf_every: u64,
    /// divides refresh delays (tests only)
    rf_div: u64,
    /// finish a lookup when the sampling node itself returns peers (1 packet instead of ~17)
    lk_early: bool,
    lk_mode: u8,
    arms: [Arm; 4],
    /// which kind of lookup each hash in work came from, and what the kinds bring (the yield: line)
    cls: HashMap<[u8; 20], u8>,
    yld: [[u64; 5]; CLASSES],
    /// jobs and metadata of the leech-again class by again_class
    again: [(u64, u64); 16],
    /// finish a full lookup once this many peers are known (0: ask all the closest nodes)
    lk_enough: usize,
    /// made-up peers don't count toward lk_enough (junk.rs)
    junk: bool,
    /// hashes a node has just sampled, by priority: hash, that node, when (--hot 0 turns it off)
    hot: Vec<VecDeque<([u8; 20], SocketAddr, Instant)>>,
    hot_on: bool,
    /// lookups started, those without a fresh hash at hand, and what the latter take (see next_share, Filler)
    starts: u64,
    /// untried hashes shown by nodes so far
    fresh_n: usize,
    fills: u64,
    filler: Filler,
    /// share of packets that goes to lookups now
    share: f64,
    /// class of the lookup about to start, when the start itself knows it
    cls_next: Option<u8>,
    /// taken off the disk queue for the trackers (take_disk): kinds that bring next to nothing when looked up in the DHT
    aside: VecDeque<Aside>,
    /// take_waiting: records read, of these still valid
    waited: (u64, u64),
    /// waiting hashes taken for spare packets (start_idle), and whether this tick has read the queue for them
    idle: VecDeque<([u8; 20], Option<SocketAddr>)>, idle_read: bool,
    /// sift: batches, ms spent waiting for a free slot, taking hashes, in the scrape, in the announces
    sift_ms: [u64; 5],
    /// public trackers are in use
    sifting: bool,
    /// hashes being looked up or fetched -> the node that showed them, kept for the retry
    org: HashMap<[u8; 20], SocketAddr>,
    /// failed a short while ago
    recent: nodes::Recent,
    /// hashes the trackers were asked about after a failure
    sifted: nodes::Recent,
    /// shown again by a node before their retry is due
    early: VecDeque<([u8; 20], SocketAddr, Instant)>,
    /// infohashes the collector already has (--filter): no lookup, no metadata
    known: Option<Arc<bloom::Bloom>>,
}

#[derive(Default)]
struct Stats {
    /// repeated copies skipped when popped from the lookup queue
    lk_stale: AtomicU64,
    filtered: AtomicU64,
    /// torrents taken from other crawlers' batches
    ingested: AtomicU64,
    sent: AtomicU64,
    resp: AtomicU64,
    samples: AtomicU64,
    new_ih: AtomicU64,
    new_sample: AtomicU64,
    new_gp: AtomicU64,
    new_ann: AtomicU64,
    inq: AtomicU64,
    gp_sent: AtomicU64,
    gp_resp: AtomicU64,
    lk: AtomicU64,
    lk_peers: AtomicU64,
    lk_origin_vals: AtomicU64,
    lk_peer_sum: AtomicU64,
    meta_started: AtomicU64,
    meta_done: AtomicU64,
    meta_ok: AtomicU64,
    meta_dropped: AtomicU64,
    meta_all_dead: AtomicU64,
    mem_shed: AtomicU64,
    lk_bumped: AtomicU64,
    retry_sched: AtomicU64,
    retry_run: AtomicU64,
    retry_now: AtomicU64,
    files: AtomicU64,
    nodes6: AtomicU64,
    peers6: AtomicU64,
    resp6: AtomicU64,
    ann_sent: AtomicU64,
    ann_ok: AtomicU64,
    ann_err: AtomicU64,
    /// announces per second allowed now (set by the inbound controller)
    ann_rate: AtomicU64,
    in_rate_max: AtomicU64,
    lk_pk: AtomicU64,
    rf_sched: AtomicU64,
    rf_run: AtomicU64,
    rf_alive: AtomicU64,
    rf_empty: AtomicU64,
    rf_relk: AtomicU64,
    rf_relk_dead: AtomicU64,
    /// metadata jobs pulled forward because one of their peers just accepted a connection elsewhere
    express: AtomicU64,
}

/// IPv6 in use (a global IPv6 route exists and --ipv6 isn't 0): v6 addresses are dropped otherwise.
pub static V6: AtomicBool = AtomicBool::new(false);
/// set at the end of a run (under the state lock): metadata that arrives later is not accepted
static STOPPING: AtomicBool = AtomicBool::new(false);

pub fn public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => !(ip.is_private() || ip.is_loopback() || ip.is_unspecified() || ip.is_link_local()
            || ip.is_broadcast() || ip.is_multicast() || ip.octets()[0] == 0 || ip.octets()[0] >= 240
            || (ip.octets()[0] == 100 && (64..128).contains(&ip.octets()[1]))),
        IpAddr::V6(ip) => {
            let s = ip.segments();
            // global unicast 2000::/3, minus documentation 2001:db8::/32 and Teredo 2001::/32
            V6.load(Relaxed) && s[0] & 0xe000 == 0x2000 && !(s[0] == 0x2001 && (s[1] == 0x0db8 || s[1] == 0))
        }
    }
}

/// IPv4-mapped IPv6 (::ffff:a.b.c.d) back to IPv4.
pub fn unmap(a: SocketAddr) -> SocketAddr {
    match a {
        SocketAddr::V6(v6) => match v6.ip().to_ipv4_mapped() { Some(ip) => SocketAddr::new(IpAddr::V4(ip), v6.port()), None => a },
        _ => a,
    }
}

/// True if the host has a global IPv6 route (connect() on UDP only consults the routing table).
fn have_v6() -> bool {
    let Ok(s) = std::net::UdpSocket::bind("[::]:0") else { return false };
    if s.connect("[2001:4860:4860::8888]:53").is_err() { return false; }
    matches!(s.local_addr(), Ok(SocketAddr::V6(a)) if { let x = a.ip().segments()[0]; x & 0xe000 == 0x2000 })
}

/// Loads "ip:port" lines; missing or unreadable file gives an empty list.
fn load_nodes(path: &str) -> Vec<SocketAddr> {
    std::fs::read_to_string(path).unwrap_or_default().lines()
        .filter_map(|l| l.trim().parse::<SocketAddr>().ok())
        .filter(|a| a.port() != 0 && public(a.ip())).collect()
}

/// Saves BEP 51 nodes first, then the most recently answering ones; write + rename, so a crash
/// mid-write never leaves a truncated file.
fn save_nodes(st: &State, path: &str) {
    let mut out: Vec<SocketAddr> = st.bep51.iter().copied().take(NODES_SAVE_MAX).collect();
    let picked: HashSet<SocketAddr> = out.iter().copied().collect();
    for a in st.good.iter().rev() {
        if out.len() >= NODES_SAVE_MAX { break; }
        if !picked.contains(a) { out.push(*a); }
    }
    if out.is_empty() { return; }
    let text: String = out.iter().map(|a| format!("{a}\n")).collect();
    let tmp = format!("{path}.tmp");
    if std::fs::write(&tmp, text).is_ok() { let _ = std::fs::rename(&tmp, path); }
}

/// CPU seconds (user + system) used by this process so far.
fn cpu_s() -> f64 {
    let s = std::fs::read_to_string("/proc/self/stat").unwrap_or_default();
    let f: Vec<&str> = s.rsplit(')').next().unwrap_or("").split_whitespace().collect();
    let t = |i: usize| f.get(i).and_then(|x| x.parse::<f64>().ok()).unwrap_or(0.0);
    (t(11) + t(12)) / 100.0
}

/// UDP socket with large kernel buffers: at 10k packets/s the 208 KB default holds ~70 ms.
pub fn udp_socket(port: u16, v6: bool) -> std::net::UdpSocket {
    use socket2::{Domain, Socket, Type};
    let s = Socket::new(if v6 { Domain::IPV6 } else { Domain::IPV4 }, Type::DGRAM, None).expect("udp socket");
    let _ = s.set_recv_buffer_size(8 << 20);
    let _ = s.set_send_buffer_size(8 << 20);
    let bind = if v6 { let _ = s.set_only_v6(true); SocketAddr::from(([0u16; 8], port)) } else { SocketAddr::from(([0, 0, 0, 0], port)) };
    s.bind(&bind.into()).expect("bind udp");
    s.set_nonblocking(true).expect("nonblocking");
    s.into()
}

/// Resident memory of this process, MB (Linux; 0 elsewhere).
fn rss_mb() -> u64 {
    std::fs::read_to_string("/proc/self/status").ok()
        .and_then(|t| t.lines().find(|l| l.starts_with("VmRSS:"))
            .and_then(|l| l.split_whitespace().nth(1).and_then(|x| x.parse::<u64>().ok())))
        .map(|kb| kb / 1024).unwrap_or(0)
}

/// glibc heap, MB: (in use, freed but kept by the allocator).
#[cfg(all(target_os = "linux", target_env = "gnu"))]
fn heap_mb() -> (usize, usize) {
    #[repr(C)]
    struct Mallinfo2 { arena: usize, ordblks: usize, smblks: usize, hblks: usize, hblkhd: usize, usmblks: usize, fsmblks: usize, uordblks: usize, fordblks: usize, keepcost: usize }
    extern "C" { fn mallinfo2() -> Mallinfo2; }
    let m = unsafe { mallinfo2() };
    ((m.uordblks + m.hblkhd) >> 20, m.fordblks >> 20)
}
#[cfg(not(all(target_os = "linux", target_env = "gnu")))]
fn heap_mb() -> (usize, usize) { (0, 0) }

/// Gives what the allocator keeps after frees back to the system.
fn trim_heap() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    { extern "C" { fn malloc_trim(pad: usize) -> i32; } unsafe { malloc_trim(0); } }
}

fn now_s() -> u64 { SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() }

fn xor(a: &[u8; 20], b: &[u8; 20]) -> [u8; 20] {
    let mut x = [0u8; 20];
    for i in 0..20 { x[i] = a[i] ^ b[i]; }
    x
}

/// Approximate k closest IDs by XOR: neighbours in key order share the longest prefixes.
fn nearest(ids: &BTreeMap<[u8; 20], SocketAddr>, t: &[u8; 20], k: usize) -> Vec<([u8; 20], SocketAddr)> {
    let mut c: Vec<([u8; 20], SocketAddr)> = ids.range(..*t).rev().take(2 * k)
        .chain(ids.range(*t..).take(2 * k)).map(|(i, a)| (*i, *a)).collect();
    c.sort_by_key(|(i, _)| xor(i, t));
    c.truncate(k);
    c
}

fn bstr(out: &mut Vec<u8>, s: &[u8]) {
    out.extend_from_slice(s.len().to_string().as_bytes());
    out.push(b':');
    out.extend_from_slice(s);
}

fn query(kind: Q, id: &[u8; 20], target: &[u8; 20], tid: &[u8]) -> Vec<u8> {
    let mut m = b"d1:ad2:id".to_vec();
    bstr(&mut m, id);
    let q: &[u8] = match kind {
        Q::GetPeers(ih) => { m.extend_from_slice(b"9:info_hash"); bstr(&mut m, &ih); b"get_peers" }
        Q::Sample => { m.extend_from_slice(b"6:target"); bstr(&mut m, target); b"sample_infohashes" }
        Q::FindNode => { m.extend_from_slice(b"6:target"); bstr(&mut m, target); b"find_node" }
    };
    // BEP 32: ask for both node families, so each socket learns about the other network too
    if V6.load(Relaxed) { m.extend_from_slice(b"4:wantl2:n42:n6e"); }
    m.extend_from_slice(b"e1:q");
    bstr(&mut m, q);
    m.extend_from_slice(b"1:t");
    bstr(&mut m, tid);
    m.extend_from_slice(b"1:y1:qe");
    m
}

/// announce_peer: we claim to have ih on the trap port, so peers looking for it dial us.
fn announce(id: &[u8; 20], ih: &[u8; 20], port: u16, token: &[u8], tid: &[u8]) -> Vec<u8> {
    let mut m = b"d1:ad2:id".to_vec();
    bstr(&mut m, id);
    m.extend_from_slice(b"12:implied_porti0e9:info_hash");
    bstr(&mut m, ih);
    m.extend_from_slice(format!("4:porti{port}e5:token").as_bytes());
    bstr(&mut m, token);
    m.extend_from_slice(b"e1:q13:announce_peer1:t");
    bstr(&mut m, tid);
    m.extend_from_slice(b"1:y1:qe");
    m
}

fn reply(id: &[u8; 20], tid: &[u8], body: &[u8]) -> Vec<u8> {
    let mut m = b"d1:rd2:id".to_vec();
    bstr(&mut m, id);
    m.extend_from_slice(body);
    m.extend_from_slice(b"e1:t");
    bstr(&mut m, tid);
    m.extend_from_slice(b"1:y1:re");
    m
}

fn hex(b: &[u8]) -> String { b.iter().map(|x| format!("{x:02x}")).collect() }

fn unhex(s: &str) -> Option<[u8; 20]> {
    if s.len() != 40 { return None; }
    let mut o = [0u8; 20];
    for i in 0..20 { o[i] = u8::from_str_radix(s.get(2 * i..2 * i + 2)?, 16).ok()?; }
    Some(o)
}

/// Returns true if the infohash is new.
/// Every sighting of an infohash: logged to --out once, its priority raised by distinct nodes
/// that hold it, a lookup queued unless one is pending or done. Demand (incoming get_peers) is only counted.
fn sight(st: &mut State, stats: &Stats, ih: &[u8], src: &str, from: SocketAddr) -> Option<[u8; 20]> {
    let Ok(k) = <[u8; 20]>::try_from(ih) else { return None };
    let cur = ent(st, &k);
    if cur.is_none() {
        stats.new_ih.fetch_add(1, Relaxed);
        match src {
            "s" => { st.queue.own[k[0] as usize] += 1; stats.new_sample.fetch_add(1, Relaxed) }
            "g" => { st.queue.others[k[0] as usize] += 1; stats.new_gp.fetch_add(1, Relaxed) }
            _ => stats.new_ann.fetch_add(1, Relaxed),
        };
        let _ = st.out.write_all(&hashlog::ih_rec(&k, now_s()));
    }
    let mut e = cur.unwrap_or_default();
    if cur.is_none() && st.known.as_ref().is_some_and(|b| b.has(&k)) {
        e.st = S_DONE;
        stats.filtered.fetch_add(1, Relaxed);
    }
    // a node that asks for the hash is looking for it, not holding it: known from demand alone, it stays in the last bucket
    if src == "g" { e.dem = e.dem.saturating_add(1); } else { e.mask |= ip_bit(&from); }
    let p = prio(&e);
    let origin = if src == "s" { Some(from) } else { None };
    match e.st {
        S_NONE => enqueue(st, &mut e, &k, p, origin),
        // already queued: a second copy only for a priority twice as high (1, 2, 4, 8, 16), not for every new node
        // (the hot queue makes even that needless)
        S_QUEUED if !st.hot_on && p >= (2 * e.qp as usize).max(1) => { e.cp = false; enqueue(st, &mut e, &k, p, origin); stats.lk_bumped.fetch_add(1, Relaxed); }
        _ => {}
    }
    put(st, &k, e);
    if src == "s" && st.hot_on && e.st == S_QUEUED {
        // failed before: only when nothing untried is hot (they bring next to nothing even when seen again)
        let q = &mut st.hot[if e.tries > 0 { 0 } else { p.min(HOT_PRIO - 1) }];
        if q.len() >= HOT_CAP { q.pop_front(); }
        q.push_back((k, from, Instant::now()));
        if e.tries == 0 { st.fresh_n += 1; st.queue.fresh[(k[0] >> 4) as usize] += 1; }
    } else if src == "s" && st.hot_on && e.st == S_RETRY && !st.recent.has(&k) {
        if st.early.len() >= HOT_CAP { st.early.pop_front(); }
        st.early.push_back((k, from, Instant::now()));
    }
    Some(k)
}

/// What to look up once no fresh hash waits: hashes that failed before and were shown again, or the queue on disk.
/// The one that brings more metadata per packet gets most of the turns, the other enough to keep measuring it.
#[derive(Default)]
struct Filler { last: [(u64, u64); 2], avg: [(f64, f64); 2] }

impl Filler {
    /// totals so far, (packets, metadata), of the hot retries and of the disk queue; call it every 10 s or so
    fn update(&mut self, tot: [(u64, u64); 2]) {
        for i in 0..2 {
            let d = (tot[i].0.saturating_sub(self.last[i].0) as f64, tot[i].1.saturating_sub(self.last[i].1) as f64);
            // memory of ~5 minutes: metadata comes some seconds after the packets, and the yield drifts
            self.avg[i] = (self.avg[i].0 * 0.97 + d.0, self.avg[i].1 * 0.97 + d.1);
        }
        self.last = tot;
    }
    /// share of the turns that goes to the disk queue
    fn disk(&self) -> f64 {
        if self.avg.iter().any(|a| a.0 < 20_000.0) { return 0.5; }
        let y = self.avg.map(|a| a.1 / a.0);
        if y[1] > y[0] { 0.9 } else { 0.1 }
    }
}

/// Share of packets for lookups, the rest samples nodes for hashes. filler: part of the lookups started without a fresh
/// hash, fresh: how many wait. Too few fresh ones: sample more; plenty: look up more.
fn next_share(share: f64, filler: f64, fresh: usize, min: f64, max: f64) -> f64 {
    let d = if filler > 0.1 { -0.005 } else if filler < 0.02 && fresh > 1000 { 0.005 } else { 0.0 };
    (share + d).clamp(min.min(max), max)
}

/// Nodes list only hashes announced to them lately, so a hash sampled a moment ago has live peers and that node knows them,
/// while the disk queue is mostly swarms that have died since. Looked up first: highest priority, newest sighting.
/// Nothing is lost when an entry falls out: the copy in the disk queue stays.
const HOT_PRIO: usize = 8;
const HOT_CAP: usize = 4096;
const HOT_AGE: Duration = Duration::from_secs(120);

/// prios: 1..HOT_PRIO are hashes never tried, 0 the ones that failed before
fn pop_hot(st: &mut State, prios: std::ops::Range<usize>) -> Option<([u8; 20], SocketAddr, Ent)> {
    for p in prios.rev() {
        while let Some((ih, from, t)) = st.hot[p].pop_back() {
            if t.elapsed() > HOT_AGE { st.hot[p].clear(); break; }
            // looked up or fetched since then
            if let Some(e) = ent(st, &ih).filter(|e| e.st == S_QUEUED) { return Some((ih, from, e)); }
        }
    }
    None
}

/// A hash whose retry isn't due (up to a day), but a node has just shown it again: it is alive there now.
/// Its record in the retry queue goes stale and is skipped, the number of tries won't match.
fn pop_early(st: &mut State) -> Option<([u8; 20], SocketAddr, Ent)> {
    while let Some((ih, from, t)) = st.early.pop_back() {
        if t.elapsed() > HOT_AGE { st.early.clear(); break; }
        if st.recent.has(&ih) { continue; }
        if let Some(e) = ent(st, &ih).filter(|e| e.st == S_RETRY) { return Some((ih, from, e)); }
    }
    None
}

/// Hashes from the disk queue that were never tried or that others asked for: 0.7 and 0.3 metadata per 1000 packets
/// against 2.7 of the other retries (exp/13), so the trackers check them, which costs no lookup.
/// So do retries without a node that showed the hash: 10 packets each and 0.1 metadata per 1000. A node that shows it brings it back.
fn for_trackers(e: &Ent, origin: Option<SocketAddr>) -> bool { e.tries == 0 || e.dem > 0 || origin.is_none() }
const ASIDE_CAP: usize = 5000;
/// A hash for the trackers. shown: a node has just shown it and the lookup failed.
/// One tracker is asked, though of 31 hashes with a seeder 14 were known to one of three only: a second one found seeders half as
/// often as the first and took the turns of the long queue, 167 hashes a second instead of 707 (exp/18).
struct Aside { ih: [u8; 20], origin: Option<SocketAddr>, shown: bool }
/// A failed hash that nodes keep showing was only ever looked up in the DHT, where it had failed: every new failure put it
/// off for a day, so its turn at the trackers never came, though they had its seeders (exp/18). Now the trackers are asked right after
/// a failure, once in this to twice this.
const SIFTED_TURN: Duration = Duration::from_secs(2 * 3600);

/// Hashes whose retry isn't due yet, longest waiting first: a scrape costs next to nothing, and a third of those with
/// seeders give metadata at the first try (exp/13). None that was looked at within EARLY_SECS.
const EARLY_SECS: u64 = 6 * 3600;
fn take_waiting(st: &mut State, n: usize) -> Vec<([u8; 20], Option<SocketAddr>)> {
    let lvl = RETRY_SECS.len() - 1;
    let last = now_s() + RETRY_SECS[lvl] - EARLY_SECS;
    let mut v = vec![];
    // the head of the queue is mostly stale copies (looked up since for another reason): skip them, but don't hold the lock for long
    let t = Instant::now();
    while v.len() < n {
        if st.waited.0 % 64 == 0 && t.elapsed() > Duration::from_millis(4) { break; }
        match st.retry[lvl].peek() { Some(it) if it.len() >= 29 && u64::from_le_bytes(it[..8].try_into().unwrap()) > last => break, Some(_) => {} None => break }
        let it = st.retry[lvl].pop().unwrap();
        st.waited.0 += 1;
        if it.len() < 29 { continue; }
        let ih: [u8; 20] = it[8..28].try_into().unwrap();
        // another number of tries: a stale copy
        let Some(mut e) = ent(st, &ih).filter(|e| e.st == S_RETRY && e.tries == it[28].min(15)) else { continue };
        e.st = S_LOOKUP;
        put(st, &ih, e);
        let mut i = 29;
        st.waited.1 += 1;
        v.push((ih, get_addr(&it, &mut i)));
    }
    v
}

/// Nothing better to do with a packet: looks up a hash whose retry isn't due yet, the way take_waiting picks them.
/// The queue is read once a tick at most: its head is half stale copies, and the lock is held meanwhile.
fn start_idle(st: &mut State, stats: &Stats) -> bool {
    if st.lookups.len() >= LK_MAX || st.ids.len() < 200 { return false; }
    if st.idle.is_empty() && !st.idle_read { st.idle_read = true; st.idle = take_waiting(st, 32).into(); }
    let Some((ih, origin)) = st.idle.pop_front() else { return false };
    if st.lookups.contains_key(&ih) || ent(st, &ih).is_none_or(|e| e.st != S_LOOKUP) { return true; }
    st.cls_next = Some(CLS_IDLE);
    start_full(st, stats, ih, origin, &[], false);
    true
}

/// Takes up to n waiting hashes off the disk queue, best first; they are in work (S_LOOKUP) from here on.
fn take_disk(st: &mut State, stats: &Stats, n: usize) -> Vec<Aside> {
    let mut v: Vec<_> = (0..n).map_while(|_| st.aside.pop_front()).collect();
    // stale copies are cheap to skip, but not without end under the lock
    for _ in 0..20 * n {
        if v.len() >= n { break; }
        let Some((p, item)) = st.lkq.pop() else { break };
        let Some((ih, origin, _, _)) = dec_lk(&item) else { continue };
        let Some(mut e) = ent(st, &ih) else { continue };
        if !e.cp || e.qp as usize != p { stats.lk_stale.fetch_add(1, Relaxed); continue; }
        e.cp = false;
        let ok = matches!(e.st, S_QUEUED | S_NONE);
        if ok { e.st = S_LOOKUP; } else { stats.lk_stale.fetch_add(1, Relaxed); }
        put(st, &ih, e);
        if ok { v.push(Aside { ih, origin, shown: false }); }
    }
    v
}

/// The trackers know no seeder: ask again in 1 h, then 6 h, then daily, sooner if a node shows the hash (it isn't marked as a
/// recent failure). Straight to a day, a new torrent whose first seeder came a little later was missed until the next one:
/// 12 of 14 new downloadable ones that were lacking waited there (exp/18).
/// shown: a node has just shown it; a new torrent isn't at the trackers yet, so its first retries come as soon as after any failure.
fn no_seeder(st: &mut State, ih: &[u8; 20], origin: Option<SocketAddr>, shown: bool) {
    let Some(mut e) = ent(st, ih).filter(|e| e.st == S_LOOKUP) else { return };
    let last = RETRY_SECS.len() - 1;
    // a hash that some node holds goes through all the steps: skipping one, some were left for a day in their second hour
    let t = e.tries as usize;
    let lvl = if shown { t } else if e.mask != 0 { t.max(1) } else { t + 1 }.min(last);
    e.tries = e.tries.saturating_add(1).min(15);
    e.st = S_RETRY;
    let mut v = (now_s() + RETRY_SECS[lvl]).to_le_bytes().to_vec();
    v.extend_from_slice(ih);
    v.push(e.tries);
    if let Some(o) = origin { put_addr(&mut v, &o); }
    st.retry[lvl].push(v);
    put(st, ih, e);
}

/// Sifts the disk queue through a public tracker, rate scrapes a second, and looks up what has seeders.
/// ab: every second one gets its peers from the tracker instead of the DHT; 1: all of them; 0: none.
/// Peers of a hash from several trackers at once, each peer once.
async fn peers_of(trk: &[Arc<tracker::Tracker>], ih: [u8; 20]) -> Vec<SocketAddr> {
    let mut js = tokio::task::JoinSet::new();
    for t in trk { let t = t.clone(); // one that is gone for now must not hold up the others
        js.spawn(async move { tokio::time::timeout(Duration::from_secs(9), t.peers(&ih)).await.ok().flatten().unwrap_or_default() }); }
    let (mut v, mut seen) = (vec![], HashSet::new());
    while let Some(p) = js.join_next().await { v.extend(p.unwrap_or_default().into_iter().filter(|a| seen.insert(*a))); }
    v
}

/// all: every tracker; they know different peers, so a hash with seeders is asked for at all of them.
async fn sift(j: Arc<lists::Judge>, t: Arc<tracker::Tracker>, all: Arc<Vec<Arc<tracker::Tracker>>>, st: Arc<Mutex<State>>, stats: Arc<Stats>, rate: f64, from_tracker: String) {
    let mut tick = tokio::time::interval(Duration::from_secs_f64(1.0 / rate));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let busy = Arc::new(Semaphore::new(96));
    loop {
        tick.tick().await;
        // gone for now: takes no hashes and holds no slot, the other trackers go on with the queue
        t.ready().await;
        let t0 = Instant::now();
        let permit = busy.clone().acquire_owned().await.unwrap();
        let t1 = Instant::now();
        let (v, first) = {
            let mut s = st.lock().unwrap();
            let mut v = take_disk(&mut s, &stats, tracker::BATCH);
            let first = v.len();
            v.extend(take_waiting(&mut s, tracker::BATCH - first).into_iter().map(|(ih, origin)| Aside { ih, origin, shown: false }));
            for (i, x) in [1, (t1 - t0).as_millis() as u64, t1.elapsed().as_millis() as u64].into_iter().enumerate() { s.sift_ms[i] += x; }
            (v, first)
        };
        if v.is_empty() { tokio::time::sleep(Duration::from_secs(1)).await; continue; }
        let (j, t, all, st, stats, mode) = (j.clone(), t.clone(), all.clone(), st.clone(), stats.clone(), from_tracker.clone());
        tokio::spawn(async move {
            let t0 = Instant::now();
            let r = t.scrape(&v.iter().map(|x| x.ih).collect::<Vec<_>>()).await;
            let t1 = Instant::now();
            let _permit = permit;
            let mut seeded = vec![];
            let jobs = stats.meta_started.load(Relaxed).saturating_sub(stats.meta_done.load(Relaxed));
            {
                let mut s = st.lock().unwrap();
                match r {
                    Some(r) => for (i, (Aside { ih, origin: o, shown }, (seeds, leech))) in v.into_iter().zip(r).enumerate() {
                        // only leechers: about 1 % give metadata at a try, but most of what is still missing is there (exp/18);
                        // a hash that failed before is tried again only with connections to spare
                        let first_time = i < first && ent(&s, &ih).is_some_and(|e| e.tries == 0);
                        if seeds > 0 || leech > 0 && mode != "0" && (first_time || jobs < AGAIN_BELOW[(leech > 1) as usize]) {
                            let k = if seeds > 0 { 11 } else if first_time { 12 } else { again_class(leech, ent(&s, &ih).map_or(0, |e| e.tries)) };
                            seeded.push((ih, o, k));
                        }
                        else { no_seeder(&mut s, &ih, o, shown); }
                    },
                    // no answer: back where they were
                    None => for Aside { ih, origin: o, .. } in v { if let Some(mut e) = ent(&s, &ih).filter(|e| e.st == S_LOOKUP) { let p = prio(&e); enqueue(&mut s, &mut e, &ih, p, o); put(&mut s, &ih, e); } },
                }
            }
            st.lock().unwrap().sift_ms[3] += (t1 - t0).as_millis() as u64;
            for (ih, o, k) in seeded {
                let seeds = k == 11;
                let t0 = Instant::now();
                let peers = if mode == "1" || !seeds || mode == "ab" && ih[17] & 1 == 1 { peers_of(if seeds { &all } else { std::slice::from_ref(&t) }, ih).await } else { vec![] };
                let ms = t0.elapsed().as_millis() as u64;
                j.asked(ih, !seeds as usize, |ih| has_meta(&st, ih));
                if !peers.is_empty() { j.row.peers.fetch_add(1, Relaxed); }
                let mut s = st.lock().unwrap();
                s.sift_ms[4] += ms;
                let Some(mut e) = ent(&s, &ih).filter(|e| e.st == S_LOOKUP) else { continue };
                if peers.is_empty() && !seeds {
                    no_seeder(&mut s, &ih, o, false);
                } else if peers.is_empty() {
                    if s.lookups.contains_key(&ih) { continue; }
                    s.cls_next = Some(10);
                    start_full(&mut s, &stats, ih, o, &[], false);
                } else {
                    s.cls.insert(ih, k);
                    for c in [Y_LK, Y_PEERS, Y_JOB] { s.yld[k.min(CLS_AGAIN) as usize][c] += 1; }
                    if k >= CLS_AGAIN { s.again[(k - CLS_AGAIN) as usize].0 += 1; }
                    if let Some(o) = o { s.org.insert(ih, o); }
                    e.st = S_META;
                    put(&mut s, &ih, e);
                    let _ = s.launch.send((ih, peers));
                }
            }
        });
    }
}

/// The lists merged so that each one's items are spread evenly over the result.
fn interleave<T>(l: Vec<Vec<T>>) -> Vec<T> {
    let mut v: Vec<(f64, T)> = l.into_iter().flat_map(|l| { let n = l.len() as f64; l.into_iter().enumerate().map(move |(i, x)| ((i as f64 + 0.5) / n, x)) }).collect();
    v.sort_by(|a, b| a.0.total_cmp(&b.0));
    v.into_iter().map(|x| x.1).collect()
}

/// in work or done already
fn busy(e: Option<Ent>) -> bool { e.is_some_and(|e| matches!(e.st, S_LOOKUP | S_META | S_DONE)) }

/// Starts a job for a hash that came with its peers, not from the DHT.
fn launch_known(st: &Mutex<State>, stats: &Stats, ih: [u8; 20], peers: Vec<SocketAddr>, class: u8) {
    let mut s = st.lock().unwrap();
    let cur = ent(&s, &ih);
    if busy(cur) { return; }
    if cur.is_none() {
        stats.new_ih.fetch_add(1, Relaxed);
        let _ = s.out.write_all(&hashlog::ih_rec(&ih, now_s()));
    }
    // a copy in the disk queue or the retry log is stale from here on
    let mut e = cur.unwrap_or_default();
    e.st = S_META;
    put(&mut s, &ih, e);
    s.cls.insert(ih, class);
    for c in [Y_LK, Y_PEERS, Y_JOB] { s.yld[class as usize][c] += 1; }
    let _ = s.launch.send((ih, peers));
}

/// What the tasks that work through trackers' lists share.
struct Lists { trk: HashMap<String, Arc<tracker::Tracker>>, peer_id: [u8; 20], tried: lists::Tried, ls: lists::Stats, st: Arc<Mutex<State>>, stats: Arc<Stats>, reg: trkreg::Reg, rows: Rows, on: Mutex<HashMap<String, SocketAddr>> }

/// the score of every source: the trackers that sift our queue, those that give lists, RuTracker
type Rows = Arc<Mutex<Vec<Arc<lists::Row>>>>;

fn judge(rows: &Rows, name: String) -> Arc<lists::Judge> {
    let j = Arc::new(lists::Judge::new(name));
    rows.lock().unwrap().push(j.row.clone());
    j
}

fn has_meta(st: &Mutex<State>, ih: &[u8; 20]) -> bool { ent(&st.lock().unwrap(), ih).is_some_and(|e| e.st == S_DONE) }

/// a tracker whose list was just looked at to check it: opentracker refuses to give it again for a while
const LIST_AGAIN: u64 = 1200;
/// reads of a list that failed in a row (over ~10 h) before the tracker goes back to the ones to be checked
const LIST_FAILS: u32 = 6;

/// Goes through the whole list of a public tracker and launches jobs for the living hashes we have no metadata of,
/// with the tracker's peers. by_http: there is no UDP side to announce to; fixed: given by hand, never dropped;
/// rate: announces a second (None: by what the hashes give).
async fn list_run(c: Arc<Lists>, a: String, tls: bool, by_http: bool, fixed: bool, rate: Option<f64>, from: u64) {
    // one that sifts our queue too has its connection already
    let (t, own) = match c.trk.get(&a) {
        Some(t) => (t.clone(), false),
        None => { let Ok(t) = tracker::Tracker::start(a.clone(), c.peer_id, !fixed).await else { return }; (t, true) }
    };
    let j = judge(&c.rows, a.clone());
    let row = j.row.clone();
    let base = trkreg::base(&a, tls);
    let feed = source::Feed::new(j.clone(), c.st.clone(), c.stats.clone(), 14, rate, 128);
    let udp = Arc::new(source::Announcer::Udp(t.clone()));
    let mut fails = 0;
    // the address is taken while waiting too: another name of it must not be asked meanwhile
    let path = c.reg.list_path(&a);
    let mut saved = lists::load(&path).filter(|(at, _)| now_s() < at + lists::OLD);
    if from > now_s() { if let Some((_, ip)) = trkreg::client(&a, !fixed).await { let mut on = c.on.lock().unwrap(); if !on.values().any(|i| *i == ip) { on.insert(a.clone(), ip); c.reg.take(ip); } } }
    if saved.is_none() { tokio::time::sleep(Duration::from_secs(from.saturating_sub(now_s()))).await; }
    loop {
        let mut t0 = Instant::now();
        let (mut v, mut leeched): (Vec<[u8; 20]>, Vec<[u8; 20]>) = (vec![], vec![]);
        let http = trkreg::client(&a, !fixed).await;
        // another name of a tracker that is in work already
        if let Some((_, ip)) = &http {
            let mut on = c.on.lock().unwrap();
            if !fixed && on.iter().any(|(n, i)| n != &a && i == ip) { drop(on); c.reg.checked(&a, trkreg::Kind::NoList, now_s()); break; }
            if let Some(old) = on.insert(a.clone(), *ip).filter(|old| old != ip) { c.reg.give_back(old, now_s()); }
            c.reg.take(*ip);
        }
        let r = match &http {
            // what the last run left
            Some(_) if saved.is_some() => {
                let (at, l) = saved.take().unwrap();
                [v, leeched] = l;
                t0 = t0.checked_sub(Duration::from_secs(now_s().saturating_sub(at))).unwrap_or(t0);
                Some(true)
            }
            Some((http, to)) => {
                c.reg.read_now(&a, now_s());
                lists::read(http, &base, *to, &c.ls, |b| {
                    let s = c.st.lock().unwrap();
                    for (ih, seeded) in b {
                        if (if *seeded { v.len() >= lists::CAP[0] } else { leeched.len() >= lists::CAP[1] }) || busy(ent(&s, ih)) || c.tried.has(ih) { continue; }
                        if *seeded { v.push(*ih) } else { leeched.push(*ih) }
                    }
                    v.len() < lists::CAP[0] || leeched.len() < lists::CAP[1]
                }).await.inspect(|ok| if *ok { let _ = lists::save(&path, now_s(), &[v.clone(), leeched.clone()]); })
            }
            None => None,
        };
        if r != Some(true) {
            c.ls.errors.fetch_add(1, Relaxed);
            if r.is_none() { fails += 1; }
            if fails >= LIST_FAILS && !fixed { c.reg.checked(&a, trkreg::Kind::Dead, now_s()); break; }
            let wait = match (r, &http) { (Some(_), Some((_, to))) => c.reg.refused(&a, *to), _ => 600u64 << fails.saturating_sub(1).min(5) };
            eprintln!("list of {a}: {}, again in {} min", if r.is_none() { "none" } else { "not now" }, wait / 60);
            tokio::time::sleep(Duration::from_secs(wait)).await;
            continue;
        }
        fails = 0;
        eprintln!("list of {a}: {} seeded and {} others to ask for, {:.0} s", v.len(), leeched.len(), t0.elapsed().as_secs_f64());
        let ann = [if by_http { Arc::new(source::Announcer::http(http.unwrap().0, format!("{base}/announce"), c.peer_id, Default::default())) } else { udp.clone() }];
        let mut left = [v, leeched];
        // not more than once an hour, the lists are big
        let again = Duration::from_secs(c.reg.pause(&a).max(3600));
        // seeded a moment ago
        let mut sure: Vec<[u8; 20]> = vec![];
        while t0.elapsed() < Duration::from_secs(lists::OLD) {
            // those with leechers only are worth little: better read the list again for new seeded ones
            if left[0].is_empty() && sure.is_empty() && t0.elapsed() > again { break; }
            let Some(kind) = j.pick([left[0].len() + sure.len(), left[1].len()]) else { break };
            row.left.store((left[0].len() + left[1].len()) as u64, Relaxed);
            // the list gets old while it is worked on: a third of its seeders are gone after an hour and a half, in places two thirds.
            // One packet tells of a whole batch
            if kind == 0 && sure.is_empty() && !by_http && t0.elapsed() > lists::CHECK_AFTER {
                let mut b = vec![];
                while b.len() < tracker::BATCH { let Some(ih) = left[0].pop() else { break }; if !feed.busy(&ih) && !c.tried.has(&ih) { b.push(ih); } }
                if b.is_empty() { continue; }
                sure = match t.scrape(&b).await { Some(r) => b.into_iter().zip(r).filter(|(_, x)| x.0 > 0).map(|x| x.0).collect(), None => b };
                continue;
            }
            let Some(ih) = (if kind == 0 { sure.pop() } else { None }).or_else(|| left[kind].pop()) else { continue };
            if feed.busy(&ih) || !c.tried.first(&ih, now_s()) { continue; }
            c.ls.wanted.fetch_add(1, Relaxed);
            feed.push(ih, kind, &ann).await;
        }
        row.left.store(0, Relaxed);
        // the list is big: not more than once an hour
        tokio::time::sleep(Duration::from_secs(c.reg.pause(&a).max(3600)).saturating_sub(t0.elapsed())).await;
    }
    if own { t.stop(); }
    row.gone.store(true, Relaxed);
    if let Some(ip) = c.on.lock().unwrap().remove(&a) { c.reg.give_back(ip, now_s()); }
}

/// Keeps the list of trackers: reads the public lists once a day, checks what is due, puts to work what gives a list.
async fn trackers_run(c: Arc<Lists>, sources: String) {
    let (slots, mut fetch_at) = (Arc::new(Semaphore::new(12)), Instant::now());
    loop {
        if Instant::now() >= fetch_at { fetch_at = Instant::now() + Duration::from_secs(if trkreg::fetch(&c.reg, &sources).await { 86400 } else { 3600 }); }
        let due = c.reg.due(now_s(), 50);
        if due.is_empty() { tokio::time::sleep(Duration::from_secs(60)).await; }
        for (a, r) in due {
            let permit = slots.clone().acquire_owned().await.unwrap();
            let c = c.clone();
            tokio::spawn(async move {
                let kind = trkreg::check(&c.reg, &a, r.tls, c.peer_id, true, now_s()).await;
                drop(permit);
                c.reg.checked(&a, kind, now_s());
                if !kind.works() { return; }
                c.reg.read_now(&a, now_s());
                eprintln!("trackers: {a} gives its list, peers by {kind:?}");
                tokio::spawn(list_run(c, a, r.tls, kind == trkreg::Kind::Http, false, None, now_s() + LIST_AGAIN));
            });
        }
        c.rows.lock().unwrap().retain(|r| !r.gone.load(Relaxed));
        c.reg.save();
    }
}

/// What the forums have that we lack, forum by forum, and the forums that could be read.
async fn forums_load(feed: &source::Feed, t: &rutracker::Rt, ids: &[String], gap: Duration) -> (Vec<Vec<[u8; 20]>>, Vec<String>) {
    let (mut lists, mut ok) = (vec![], vec![]);
    for id in ids {
        let Some(mut v) = t.forum(id).await else { t.stats.errors.fetch_add(1, Relaxed); tokio::time::sleep(Duration::from_secs(5)).await; continue };
        v.retain(|ih| !feed.busy(ih));
        v.shrink_to_fit();
        lists.push(v);
        ok.push(id.clone());
        tokio::time::sleep(gap).await;
    }
    (lists, ok)
}

/// Goes through RuTracker for what we have no metadata of.
async fn rutracker_run(feed: source::Feed, t: Arc<rutracker::Rt>, peer_id: [u8; 20]) {
    let ann = [Arc::new(source::Announcer::http(t.http.clone(), rutracker::ANN.into(), peer_id, source::opt_of(rutracker::ANN)))];
    if !t.rest.is_zero() { eprintln!("rutracker: all was seen, again in {} min", t.rest.as_secs() / 60); tokio::time::sleep(t.rest).await; }
    let (mut passes, mut wait) = (0, Duration::from_secs(10));
    loop {
        let Some((fresh, left)) = t.forums().await else {
            eprintln!("rutracker: no list of forums, again in {} s", wait.as_secs());
            tokio::time::sleep(wait).await;
            wait = (2 * wait).min(source::BREAK);
            continue;
        };
        wait = Duration::from_secs(10);
        // everything was seen in this run: again in a day
        if fresh && passes > 0 { tokio::time::sleep(rutracker::PASS).await; }
        passes += 1;
        // many forums at once: most of a forum is held by a few peers, and they don't take a connection for every topic at once
        let mut parts = left.chunks(150);
        let mut cur = match parts.next() { Some(ids) => forums_load(&feed, &t, ids, Duration::ZERO).await, None => continue };
        loop {
            // the next ones are read meanwhile, without haste: the source does not stand still between them
            let ahead = async { match parts.next() { Some(ids) => Some(forums_load(&feed, &t, ids, Duration::from_secs(1)).await), None => None } };
            let work = async {
                for ih in interleave(std::mem::take(&mut cur.0)) {
                    if feed.busy(&ih) || !t.first_try(&ih) { continue; }
                    t.stats.wanted.fetch_add(1, Relaxed);
                    feed.push(ih, 0, &ann).await;
                }
            };
            let ((), next) = tokio::join!(work, ahead);
            for id in &cur.1 { t.done(id); }
            t.next_forums();
            match next { Some(n) => cur = n, None => break }
        }
    }
}

/// A lookup found no peers or a metadata job failed: try again later (10 min, 1 h, 6 h, then daily).
fn fail(st: &mut State, stats: &Stats, ih: [u8; 20]) {
    let mut e = ent(st, &ih).unwrap_or_default();
    if e.st == S_DONE || e.st == S_RETRY { st.org.remove(&ih); return; }
    // it failed with the peers of the DHT or of one tracker: the others may know better ones
    if st.sifting && st.aside.len() < ASIDE_CAP && !st.cls.get(&ih).is_some_and(|c| (10..14).contains(c) || *c >= CLS_IDLE) && !st.sifted.has(&ih) {
        st.sifted.add(&ih);
        e.st = S_LOOKUP;
        put(st, &ih, e);
        let o = st.org.remove(&ih);
        st.aside.push_back(Aside { ih, origin: o, shown: true });
        return;
    }
    // a tracker sees seeders: the peers it names differ from time to time, and every new try gets a quarter of these (exp/13)
    let seeded = st.cls.get(&ih).is_some_and(|c| matches!(c, 10 | 11 | 13));
    // two leechers and more: 1 % of the tries, however many failed before; a day is too long
    let some = st.cls.get(&ih).is_some_and(|c| *c >= CLS_AGAIN + 4);
    let lvl = if seeded { 1 } else { (e.tries as usize).min(if some { 2 } else { RETRY_SECS.len() - 1 }) };
    e.tries = e.tries.saturating_add(1);
    e.st = S_RETRY;
    let mut v = (now_s() + RETRY_SECS[lvl]).to_le_bytes().to_vec();
    v.extend_from_slice(&ih);
    v.push(e.tries);
    // the node that showed the hash: asking it first is half the packets of a search from scratch
    if let Some(o) = st.org.remove(&ih) { put_addr(&mut v, &o); }
    st.recent.add(&ih);
    st.retry[lvl].push(v);
    put(st, &ih, e);
    stats.retry_sched.fetch_add(1, Relaxed);
}

/// Due retries go back to the lookup queue (no origin: a fresh near lookup finds the current peers).
fn due_retries(st: &mut State, stats: &Stats) {
    let now = now_s();
    for lvl in 0..st.retry.len() {
        for _ in 0..2000 {
            let due = match st.retry[lvl].peek() { Some(it) if it.len() >= 29 => u64::from_le_bytes(it[..8].try_into().unwrap()), Some(_) => 0, None => break };
            if due > now { break; }
            let it = st.retry[lvl].pop().unwrap();
            if it.len() < 29 { continue; }
            let ih: [u8; 20] = it[8..28].try_into().unwrap();
            let mut e = ent(st, &ih).unwrap_or_default();
            // another number of tries: a stale copy, the hash was looked up on demand and failed again since
            if e.st == S_RETRY && e.tries == it[28].min(15) {
                // with the hot queue a hash that failed comes up again when a node shows it again, not blindly
                let p = if st.hot_on { 0 } else { prio(&e) };
                let mut i = 29;
                enqueue(st, &mut e, &ih, p, get_addr(&it, &mut i));
                put(st, &ih, e);
                stats.retry_run.fetch_add(1, Relaxed);
            }
        }
    }
}

/// kinds of lookups: never tried, tried before, someone asked for it, refresh cycle; from the hot queue: seen on 1, 2-3, 4+ nodes, tried before
/// not due yet but seen again; from the disk queue: tried before and the node that showed it is known
/// a tracker says it has seeders: peers from the DHT, peers from the tracker (its packets are not counted); only leechers;
/// a topic of RuTracker with peers from its tracker; from the whole list of a public tracker, with its peers
/// not due yet, looked up with spare packets
const CLS_IDLE: u8 = 15;
const CLS_AGAIN: u8 = 16;
/// CLS_AGAIN + 4 * leechers (1, 2-3, 4-9, more) + failed tries before (up to 3, 7, 14, more): which of them are worth it
fn again_class(leech: u32, tries: u8) -> u8 {
    let l = match leech { 0..=1 => 0, 2..=3 => 1, 4..=9 => 2, _ => 3 };
    let t = match tries { 0..=3 => 0, 4..=7 => 1, 8..=14 => 2, _ => 3 };
    CLS_AGAIN + 4 * l + t
}
/// jobs in flight, below which hashes with leechers only are tried again
/// (a single one: 0.4 % of the tries give metadata, more of them: 1 %, 2026-12-27)
const AGAIN_BELOW: [u64; 2] = [1000, 2000];
const CLASSES: usize = 17;
const CLASS_NAMES: [&str; CLASSES] = ["new", "retry", "wanted", "relook", "hot1", "hot2", "hot4", "hot-retry", "hot-early", "retry-node", "trk-dht", "trk-peers", "trk-leech", "rutracker", "lists", "idle", "leech-again"];
/// columns of State::yld
const Y_LK: usize = 0;
const Y_PK: usize = 1;
const Y_PEERS: usize = 2;
const Y_JOB: usize = 3;
const Y_META: usize = 4;

const T_STEP: u8 = 0;
const T_FINAL: u8 = 1;

/// short: tokens are only good for some minutes
const ANN_QUEUE_CAP: usize = 300;

/// Announces per second for the next 10 s, from the incoming connections per second of the last 10 s: grows slowly,
/// halves above the limit, down to none at all. `stop`: the no-announce file is there (the watchdog puts it after an outage).
fn ann_next(cur: u64, rate: f64, in_max: f64, ann_max: u64, stop: bool) -> u64 {
    if stop { return 0; }
    let c = cur as f64;
    let next = if rate > in_max { c * 0.5 } else if rate < in_max * 0.7 { c * 1.1 + 2.0 } else { c };
    (next as u64).min(ann_max)
}

/// Trap: queue announce_peer to the nodes that gave us a token for ih. A swarm with peers has
/// seeders that will see us: 3 closest nodes, high priority. A swarm without peers: 1 node, low.
fn trap_announce(st: &mut State, ih: [u8; 20], l: &Lookup, tries: u8) {
    let Some(t) = st.trap.clone() else { return };
    let (tokens, peered) = (&l.tokens, !l.peers.is_empty());
    if t.v6_only {
        // exp/22: torrents that dialing did not get, with IPv6 peers: 15 % came through peers that dialed us, 0.1 % without
        if tries == 0 || st.ann_hi.len() >= ANN_QUEUE_CAP || !l.peers.iter().any(|p| p.is_ipv6()) { return; }
        let c = v6_nearest(&ih, tokens, &l.resp);
        if c.is_empty() { return; }
        t.add(ih);
        for (a, tok) in c { st.ann_hi.push_back((ih, a, tok)); }
        return;
    }
    // a swarm with no peers rarely has anyone with metadata to dial us; its announces mostly
    // bring other crawlers, i.e. inbound SYNs that count against the hoster's flood limit
    if !peered && !st.ann_empty { return; }
    let q = if peered { &mut st.ann_hi } else { &mut st.ann_out };
    if tokens.is_empty() || q.len() >= ANN_QUEUE_CAP { return; }
    t.add(ih);
    for (a, tok) in tokens.iter().take(if peered { 3 } else { 1 }) { q.push_back((ih, *a, tok.clone())); }
}

/// Where to announce in the IPv6 DHT: the two nodes nearest to the hash, others are rarely asked about it.
fn v6_nearest(ih: &[u8; 20], tokens: &[(SocketAddr, Vec<u8>)], resp: &[([u8; 20], SocketAddr)]) -> Vec<(SocketAddr, Vec<u8>)> {
    let mut c: Vec<_> = tokens.iter().filter(|t| t.0.is_ipv6())
        .filter_map(|t| Some((xor(&resp.iter().find(|r| r.1 == t.0)?.0, ih), t))).collect();
    c.sort_by_key(|x| x.0);
    c.into_iter().take(2).map(|x| x.1.clone()).collect()
}

/// Starts a full lookup: the sampling node (if any) right away, then the closest IDs we know.
fn start_full(st: &mut State, stats: &Stats, ih: [u8; 20], origin: Option<SocketAddr>, extra: &[([u8; 20], SocketAddr)], relk: bool) {
    let now = Instant::now();
    let mut l = new_lookup(Kind::Full, origin);
    l.relk = relk;
    let e = ent(st, &ih).unwrap_or_default();
    let c = if let Some(c) = st.cls_next.take() { c } else if relk { 3 } else if e.dem > 0 { 2 } else if e.tries > 0 { 1 } else { 0 };
    if st.cls.len() > 200_000 { st.cls.clear(); }
    st.cls.insert(ih, c);
    st.yld[c as usize][Y_LK] += 1;
    let mut c = nearest(&st.ids, &ih, 2 * st.near.max(1));
    c.extend_from_slice(extra);
    if st.junk { c.retain(|(_, a)| !junk::cut_off(a)); }
    c.sort_by_key(|(i, _)| xor(i, &ih));
    c.dedup_by_key(|(_, a)| *a);
    l.cand = c;
    if st.org.len() > 200_000 { st.org.clear(); }
    if let Some(o) = origin { st.org.insert(ih, o); l.asked.insert(o); l.infl.push((o, now)); l.pk += 1; st.gp_out.push_back((ih, o)); }
    let alone = origin.is_some() && lk_mode(st, &ih) >= 2;
    st.lookups.insert(ih, l);
    st.timers.push(Reverse((now + LK_DEADLINE + Q_TIMEOUT, ih, T_FINAL)));
    if relk { stats.rf_relk.fetch_add(1, Relaxed); } else { stats.lk.fetch_add(1, Relaxed); }
    // no answer in time: the timer goes on with the closest nodes
    if alone { st.timers.push(Reverse((now + Q_TIMEOUT, ih, T_STEP))); } else { step(st, stats, ih); }
}

/// Starts a refresh from a due queue item: one round to the remembered nodes, or a full lookup when
/// there are none or they are old.
fn start_refresh(st: &mut State, stats: &Stats, it: &[u8]) {
    if it.len() < 37 { return; }
    let ih: [u8; 20] = it[8..28].try_into().unwrap();
    let t_full = u64::from_le_bytes(it[28..36].try_into().unwrap());
    let mut i = 37;
    let mut addrs = vec![];
    for _ in 0..it[36] { match get_addr(it, &mut i) { Some(a) => addrs.push(a), None => break } }
    if st.lookups.contains_key(&ih) {
        // looked up right now: that lookup puts it back on the cycle
        if let Some(mut e) = ent(st, &ih) { e.rf = false; put(st, &ih, e); }
        return;
    }
    if addrs.is_empty() || now_s().saturating_sub(t_full) > HOLDERS_MAX_AGE / st.rf_div { start_full(st, stats, ih, None, &[], true); return; }
    let now = Instant::now();
    let mut l = new_lookup(Kind::Refresh, None);
    l.t_full = t_full;
    for a in addrs { l.asked.insert(a); l.infl.push((a, now)); l.pk += 1; st.gp_out.push_back((ih, a)); }
    st.lookups.insert(ih, l);
    st.timers.push(Reverse((now + REFRESH_WAIT, ih, T_FINAL)));
    stats.rf_run.fetch_add(1, Relaxed);
}

/// Next wave of a full lookup: up to alpha queries in flight to the closest unasked candidates.
/// Done when the k closest live candidates have all been asked and nothing is in flight.
fn step(st: &mut State, stats: &Stats, ih: [u8; 20]) {
    let (k, alpha, budget) = (st.near.max(1), st.alpha, st.lk_budget);
    let now = Instant::now();
    let send: Vec<SocketAddr> = {
        let Some(l) = st.lookups.get_mut(&ih) else { return };
        if l.kind != Kind::Full { return; }
        let lost: Vec<SocketAddr> = l.infl.iter().filter(|(_, t)| now.duration_since(*t) >= Q_TIMEOUT).map(|x| x.0).collect();
        if !lost.is_empty() {
            l.infl.retain(|(_, t)| now.duration_since(*t) < Q_TIMEOUT);
            l.cand.retain(|(_, a)| !lost.contains(a));
        }
        let mut send = vec![];
        if !l.stop && l.pk < budget && now.duration_since(l.start) < LK_DEADLINE {
            for (_, a) in l.cand.iter().take(k) {
                if l.infl.len() + send.len() >= alpha || l.pk as usize + send.len() >= budget as usize { break; }
                if !l.asked.contains(a) { send.push(*a); }
            }
        }
        for a in &send { l.asked.insert(*a); l.infl.push((*a, now)); }
        l.pk += send.len() as u32;
        if l.infl.is_empty() && send.is_empty() { None } else { Some(send) }
    }.unwrap_or_else(|| { finish(st, stats, ih); vec![] });
    if !send.is_empty() || st.lookups.contains_key(&ih) {
        if !send.is_empty() { st.timers.push(Reverse((now + Q_TIMEOUT, ih, T_STEP))); }
        for a in send { st.gp_out.push_back((ih, a)); }
    }
}

/// Puts a swarm on the refresh cycle: class by demand and size, nodes to ask next time.
fn schedule_refresh(st: &mut State, stats: &Stats, ih: &[u8; 20], e: &mut Ent, np: usize, t_full: u64, addrs: &[SocketAddr]) {
    if st.rf_every == 0 { return; }
    let c = if addrs.is_empty() || np == 0 { 3 } else if e.dem > 0 { 0 } else if np >= 20 { 1 } else { 2 };
    let mut v = (now_s() + REFRESH_SECS[c] / st.rf_div).to_le_bytes().to_vec();
    v.extend_from_slice(ih);
    v.extend_from_slice(&t_full.to_le_bytes());
    let n = if c == 3 { 0 } else { addrs.len().min(12) };
    v.push(n as u8);
    for a in addrs.iter().take(n) { put_addr(&mut v, a); }
    st.refresh[c].push(v);
    // demand counts per interval: the next class depends on demand seen since now
    e.rf = true;
    e.dem = 0;
    stats.rf_sched.fetch_add(1, Relaxed);
}

/// Due refresh item, most urgent class first.
fn pop_refresh(st: &mut State) -> Option<Vec<u8>> {
    let now = now_s();
    for c in 0..st.refresh.len() {
        let due = match st.refresh[c].peek() { Some(it) if it.len() >= 37 => u64::from_le_bytes(it[..8].try_into().unwrap()), Some(_) => 0, None => continue };
        if due <= now { return st.refresh[c].pop(); }
    }
    None
}

fn finish(st: &mut State, stats: &Stats, ih: [u8; 20]) {
    let Some(mut l) = st.lookups.remove(&ih) else { return };
    // peers listed by more nodes first: more likely still there
    let mut ord: Vec<(u8, SocketAddr)> = l.pcount.iter().copied().zip(l.peers.iter().copied()).collect();
    ord.sort_by_key(|x| Reverse(x.0));
    l.peers = ord.into_iter().map(|x| x.1).collect();
    let np = l.peers.len();
    let _ = st.live.write_all(&hashlog::live_rec(&ih, now_s(), np, l.kind == Kind::Full, l.holders.len()));
    stats.lk_pk.fetch_add(l.pk as u64, Relaxed);
    let mut e = ent(st, &ih).unwrap_or_default();
    if l.kind == Kind::Full {
        let a = &mut st.arms[(ih[19] & 3) as usize];
        for (x, n) in a.iter_mut().zip([1, l.pk as u64, (np > 0) as u64, np as u64]) { *x += n; }
        if let Some(&c) = st.cls.get(&ih) {
            let y = &mut st.yld[c.min(CLS_AGAIN) as usize];
            y[Y_PK] += l.pk as u64;
            if np > 0 { y[Y_PEERS] += 1; }
            if np > 0 && matches!(e.st, S_LOOKUP | S_RETRY | S_NONE | S_QUEUED) { y[Y_JOB] += 1; } else { st.cls.remove(&ih); }
        }
    }
    if l.kind == Kind::Refresh {
        if np == 0 {
            // the remembered nodes have nothing now: find the current ones
            stats.rf_empty.fetch_add(1, Relaxed);
            st.relk.push(ih.to_vec());
            return;
        }
        stats.rf_alive.fetch_add(1, Relaxed);
        let mut keep = l.holders.clone();
        for (_, a) in &l.resp { if !keep.contains(a) { keep.push(*a); } }
        schedule_refresh(st, stats, &ih, &mut e, np, l.t_full, &keep);
    } else {
        trap_announce(st, ih, &l, e.tries);
        if np == 0 {
            if e.st == S_LOOKUP { fail(st, stats, ih); return; }
            if l.relk {
                // was alive, now no peers anywhere: check again daily
                stats.rf_relk_dead.fetch_add(1, Relaxed);
                schedule_refresh(st, stats, &ih, &mut e, 0, now_s(), &[]);
                put(st, &ih, e);
            }
            return;
        }
        stats.lk_peers.fetch_add(1, Relaxed);
        stats.lk_peer_sum.fetch_add(np as u64, Relaxed);
        if l.origin_vals { stats.lk_origin_vals.fetch_add(1, Relaxed); }
        // remember where the peers are: nodes that returned them, then the closest that answered
        let mut resp = l.resp.clone();
        resp.sort_by_key(|(i, _)| xor(i, &ih));
        let mut keep = l.holders.clone();
        for (_, a) in resp.iter().take(8) { if !keep.contains(a) { keep.push(*a); } }
        // stopped early at the sampling node: its first refresh is a full lookup (t_full 0 = too old)
        let t_full = if l.cand.iter().any(|(_, a)| l.asked.contains(a)) || l.origin.is_none() { now_s() } else { 0 };
        if l.relk || !e.rf { schedule_refresh(st, stats, &ih, &mut e, np, t_full, &keep); }
    }
    // alive and no metadata yet (new, or an earlier job failed): fetch with these peers
    if matches!(e.st, S_LOOKUP | S_RETRY | S_NONE | S_QUEUED) {
        e.st = S_META;
        put(st, &ih, e);
        let _ = st.launch.send((ih, l.peers));
    } else {
        put(st, &ih, e);
    }
}

fn timers(st: &mut State, stats: &Stats) {
    due_retries(st, stats);
    let now = Instant::now();
    while let Some(Reverse((t, ih, kind))) = st.timers.peek().copied() {
        if t > now { break; }
        st.timers.pop();
        if !st.lookups.contains_key(&ih) { continue; }
        if kind == T_STEP { step(st, stats, ih); } else { finish(st, stats, ih); }
    }
}

/// Handles every packet waiting on the socket, then lets new ones gather for a moment: one wake-up and one lock per
/// batch instead of per packet.
async fn take_packets(sock: &UdpSocket, rx: &mut mmsg::Rx, st: &Mutex<State>, stats: &Stats, id: &[u8; 20]) {
    loop {
        let mut out: Vec<(SocketAddr, Vec<u8>)> = vec![];
        let n = {
            let mut s = st.lock().unwrap();
            rx.recv(sock, |from, b| if let Some(msg) = decode(b) { if let Some(m) = handle(&mut s, stats, id, from, &msg) { out.push((from, m)); } })
        };
        if !out.is_empty() { mmsg::send(sock, &out.iter().map(|x| (x.0, &x.1[..])).collect::<Vec<_>>()); }
        if n < mmsg::BATCH { break; }
        // a long queue must not hold up the sender, which runs on this thread too
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(Duration::from_millis(3)).await;
}

fn handle(st: &mut State, stats: &Stats, id: &[u8; 20], from: SocketAddr, msg: &B) -> Option<Vec<u8>> {
    let y = msg.get(b"y").and_then(|x| x.bytes())?;
    match y {
        b"r" | b"e" if msg.get(b"t").and_then(|x| x.bytes()).is_some_and(|t| t.len() == 3 && t[0] == b'a') => {
            // answer to our announce_peer (tid "a" + 2 bytes): counts whether nodes took the token
            if y == b"r" { stats.ann_ok.fetch_add(1, Relaxed); } else { stats.ann_err.fetch_add(1, Relaxed); }
            None
        }
        b"r" => {
            stats.resp.fetch_add(1, Relaxed);
            let r = msg.get(b"r")?;
            if st.good.len() < GOOD_NODES && st.responded.insert(from) { st.good.push(from); }
            let rid = r.get(b"id").and_then(|x| x.bytes()).and_then(|b| <[u8; 20]>::try_from(b).ok());
            if let Some(nid) = rid {
                if st.ids.len() < IDS_CAP { st.ids.insert(nid, from); }
            }
            let mut got_nodes: Vec<([u8; 20], SocketAddr)> = vec![];
            if from.is_ipv6() { stats.resp6.fetch_add(1, Relaxed); }
            let n4 = r.get(b"nodes").and_then(|n| n.bytes()).unwrap_or(&[]).chunks_exact(26).map(|c| {
                (c[..20].try_into().unwrap(), SocketAddr::new(IpAddr::V4(Ipv4Addr::new(c[20], c[21], c[22], c[23])), u16::from_be_bytes([c[24], c[25]])))
            });
            let n6 = r.get(b"nodes6").and_then(|n| n.bytes()).unwrap_or(&[]).chunks_exact(38).map(|c| {
                let ip: [u8; 16] = c[20..36].try_into().unwrap();
                (c[..20].try_into().unwrap(), SocketAddr::new(IpAddr::V6(Ipv6Addr::from(ip)), u16::from_be_bytes([c[36], c[37]])))
            });
            for (nid, a) in n4.chain(n6) {
                let nid: [u8; 20] = nid;
                if a.port() == 0 || !public(a.ip()) { continue; }
                got_nodes.push((nid, a));
                if st.ids.len() < IDS_CAP { st.ids.insert(nid, a); }
                // a full queue: the node is not marked as seen, so it gets in when it shows up again
                if st.queue.has_room(&nid) && st.seen.insert(a) {
                    if a.is_ipv6() { stats.nodes6.fetch_add(1, Relaxed); }
                    st.queue.push(&nid, (a, Q::Sample));
                }
            }
            // get_peers answer: 4-byte transaction id maps back to the infohash
            if let Some(t) = msg.get(b"t").and_then(|x| x.bytes()) {
                if t.len() == 4 {
                    if let Some((ih, _)) = st.pending.remove(&u32::from_be_bytes([t[0], t[1], t[2], t[3]])) {
                        stats.gp_resp.fetch_add(1, Relaxed);
                        let peers: Vec<SocketAddr> = r.get(b"values").and_then(|v| v.list()).unwrap_or(&[]).iter()
                            .filter_map(|v| v.bytes()).filter_map(|b| match b.len() {
                                6 => Some(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(b[0], b[1], b[2], b[3])), u16::from_be_bytes([b[4], b[5]]))),
                                18 => { let ip: [u8; 16] = b[..16].try_into().unwrap(); Some(SocketAddr::new(IpAddr::V6(Ipv6Addr::from(ip)), u16::from_be_bytes([b[16], b[17]]))) }
                                _ => None,
                            })
                            .filter(|a| a.port() != 0 && public(a.ip())).collect();
                        stats.peers6.fetch_add(peers.iter().filter(|a| a.is_ipv6()).count() as u64, Relaxed);
                        let token = r.get(b"token").and_then(|x| x.bytes()).filter(|t| !t.is_empty() && t.len() <= 64).map(|t| t.to_vec());
                        let mode = lk_mode(st, &ih);
                        if let Some(l) = st.lookups.get_mut(&ih) {
                            if let Some(tok) = token { if l.tokens.len() < 32 { l.tokens.push((from, tok)); } }
                            l.infl.retain(|(a, _)| *a != from);
                            if let Some(nid) = rid { if l.resp.len() < 64 { l.resp.push((nid, from)); } }
                            if !peers.is_empty() {
                                if !l.holders.contains(&from) { l.holders.push(from); }
                                if l.origin == Some(from) { l.origin_vals = true; }
                            }
                            for p in &peers {
                                match l.peers.iter().position(|x| x == p) {
                                    Some(i) => l.pcount[i] = l.pcount[i].saturating_add(1),
                                    None if l.peers.len() < 200 => { l.peers.push(*p); l.pcount.push(1); }
                                    None => {}
                                }
                            }
                            // peers that failed this torrent before fail again (tried.rs): they are not what the lookup is for
                            let fresh_only = st.lk_new == 1 || st.lk_new == 2 && ih[19] & 1 == 1;
                            let useful = |p: &[SocketAddr]| if !fresh_only { junk::useful(p) } else { junk::useful(&p.iter().copied().filter(|a| tried::last(&ih, a) == 0).collect::<Vec<_>>()) };
                            let enough = st.lk_enough > 0 && l.peers.len() >= st.lk_enough && (!st.junk || useful(&l.peers) >= st.lk_enough);
                            let early = st.lk_early && l.origin == Some(from) && !peers.is_empty() && (!st.junk || useful(&l.peers) > 0);
                            if l.kind == Kind::Full && mode == 1 && (enough || early || l.stop) {
                                l.stop = true;
                                if l.infl.is_empty() { finish(st, stats, ih); }
                            } else if l.kind == Kind::Full && (enough || early && mode != 3) {
                                // the sampling node already has peers: enough for metadata now; the refresh
                                // cycle does the full lookup later (holders older than the max age)
                                finish(st, stats, ih);
                            } else if l.kind == Kind::Full {
                                for (nid, a) in &got_nodes { if !(st.junk && junk::cut_off(a)) && !l.cand.iter().any(|(_, x)| x == a) { l.cand.push((*nid, *a)); } }
                                l.cand.sort_by_key(|(i, _)| xor(i, &ih));
                                l.cand.truncate(64);
                                step(st, stats, ih);
                            } else if l.infl.is_empty() {
                                finish(st, stats, ih);
                            }
                        }
                    }
                }
            }
            if let Some(s) = r.get(b"samples").and_then(|n| n.bytes()) {
                stats.samples.fetch_add((s.len() / 20) as u64, Relaxed);
                let had = st.fresh_n;
                for c in s.chunks_exact(20) {
                    sight(st, stats, c, "s", from);
                }
                let iv = r.get(b"interval").and_then(|x| x.int()).unwrap_or(300).clamp(60, 21600) as u64;
                let num = r.get(b"num").and_then(|x| x.int()).unwrap_or(0);
                st.bep51.insert(from);
                st.requery.interval(iv);
                // everything it holds was in this answer: look again when new hashes may have come
                let wait = if num > (s.len() / 20) as i64 { iv } else { iv.max(3600) };
                st.requery.answered(from, st.fresh_n - had, Some(Instant::now() + Duration::from_secs(wait)));
            }
            None
        }
        b"e" => {
            if st.fn_tried.insert(from) { st.queue.push_misc((from, Q::FindNode)); }
            None
        }
        b"q" => {
            stats.inq.fetch_add(1, Relaxed);
            let (tid, q, a) = (msg.get(b"t").and_then(|x| x.bytes())?, msg.get(b"q").and_then(|x| x.bytes())?, msg.get(b"a")?);
            match q {
                b"ping" => Some(reply(id, tid, b"")),
                b"announce_peer" => {
                    if let Some(ih) = a.get(b"info_hash").and_then(|x| x.bytes()) {
                        let implied = a.get(b"implied_port").and_then(|x| x.int()).unwrap_or(0) == 1;
                        let port = if implied { from.port() } else { a.get(b"port").and_then(|x| x.int()).unwrap_or(0) as u16 };
                        let peer = SocketAddr::new(from.ip(), port);
                        if let Some(k) = sight(st, stats, ih, "a", from) {
                            // the announcing peer has it: fetch right away unless a job is running or done
                            if let Some(mut e) = ent(st, &k) {
                                if port != 0 && matches!(e.st, S_NONE | S_QUEUED | S_LOOKUP | S_RETRY) {
                                    e.st = S_META;
                                    put(st, &k, e);
                                    let _ = st.launch.send((k, vec![peer]));
                                }
                            }
                        }
                    }
                    Some(reply(id, tid, b""))
                }
                b"find_node" => Some(reply(id, tid, b"5:nodes0:")),
                b"get_peers" => {
                    // a new hash is learned this way too
                    if let Some(ih) = a.get(b"info_hash").and_then(|x| x.bytes()) { sight(st, stats, ih, "g", from); }
                    Some(reply(id, tid, b"5:nodes0:5:token4:bdx1"))
                }
                b"sample_infohashes" => Some(reply(id, tid, b"8:intervali300e5:nodes0:3:numi0e7:samples0:")),
                _ => None,
            }
        }
        _ => None,
    }
}

struct Args(Vec<String>);
impl Args {
    fn get(&self, k: &str, d: &str) -> String {
        self.0.iter().position(|a| a == k).and_then(|i| self.0.get(i + 1).cloned()).unwrap_or(d.to_string())
    }
    fn num<T: std::str::FromStr>(&self, k: &str, d: &str) -> T where T::Err: std::fmt::Debug { self.get(k, d).parse().unwrap() }
}

async fn make_ctx(a: &Args, allow_local: bool) -> Arc<peer::Ctx> {
    let utp_mode: u8 = a.num("--utp", "1");
    // with the trap on, uTP listens on the trap port (peers dial the announced port over uTP too)
    let trap_port: u16 = a.num("--trap-port", "0");
    let utp_port: u16 = a.num("--utp-port", &trap_port.to_string());
    let utp = if utp_mode > 0 || trap_port > 0 { Some(utp::Utp::bind(utp_port, V6.load(Relaxed)).await.expect("bind utp")) } else { None };
    let mut peer_id = *b"-BX0001-000000000000";
    rand::thread_rng().fill(&mut peer_id[8..]);
    let wt_url = a.get("--wt", "");
    let wt = if wt_url.is_empty() { None } else { Some(wt::Wt::start(wt_url, peer_id, a.get("--wt-local", "0") == "1")) };
    Arc::new(peer::Ctx {
        peer_id, utp, utp_mode, allow_local, wt, net_ab: a.num("--net-ab", "0"),
        wt_sample: a.num("--wt-sample", if allow_local { "1" } else { "0.05" }),
        wt_offers: a.num("--wt-offers", "3"),
        pex: a.get("--pex", "0") == "1",
        rescue: a.get("--punch", "0") == "1",
        mse: a.num("--mse", "1"),
        par: a.num("--par", "4"),
        dial_to: Duration::from_millis(a.num("--dial-ms", "2000")),
        job_peers: a.num("--job-peers", "0"),
        good_first: a.get("--good-first", "0") == "1",
        junk: a.get("--junk", "1") == "1",
        hp_sample: a.num("--hp", "0"),
        opts: meta::Opts {
            rescue: None, no_meta: false, long: None,
            early: a.get("--early", "0") == "1", fast: a.get("--fast", "0") == "1",
            idle: Duration::from_millis(a.num("--idle-ms", "6000")),
            pex_wait: Duration::from_millis(a.num("--pex-wait-ms", "1500")),
            hp_targets: a.num("--hp-targets", "4"),
            hp_wait: Duration::from_millis(a.num("--hp-wait-ms", "4000")),
        },
        stats: peer::PeerStats::default(),
        dead: Mutex::new(HashMap::new()),
        good_tr: Mutex::new(HashMap::new()), proven: Mutex::new(HashSet::new()),
        good_tx: Mutex::new(None),
        dial_rate: a.num("--dial-rate", "0"),
        hs_to: Duration::from_millis(a.num("--hs-ms", "6000")),
        dial_tries: a.num("--dial-tries", "2"),
        sim_loss: a.num("--sim-loss", "0"),
        trace: std::env::var_os("BDX_PTRACE").is_some(),
        dial_bucket: Mutex::new((0.0, std::time::Instant::now())),
    })
}

fn init_v6(a: &Args) {
    let v6 = match a.get("--ipv6", "auto").as_str() { "0" => false, "1" => true, _ => have_v6() };
    V6.store(v6, Relaxed);
}

fn trap_opts(_a: &Args) -> meta::Opts {
    // nothing uses PEX from incoming peers: release the slot as soon as a peer has no metadata
    meta::Opts { early: false, fast: false, rescue: None, no_meta: false, long: None, idle: Duration::from_secs(10), pex_wait: Duration::from_millis(0), hp_targets: 0, hp_wait: Duration::from_millis(0) }
}

/// True for an empty or missing file too.
fn ends_with_newline(p: &str) -> bool {
    use std::io::{Read, Seek, SeekFrom};
    let Ok(mut f) = std::fs::File::open(p) else { return true };
    let mut b = [0u8; 1];
    if f.seek(SeekFrom::End(-1)).is_err() { return true; }
    f.read_exact(&mut b).is_err() || b[0] == b'\n'
}

/// Trap test: listen on --trap-port for --ih and wait for one peer to dial in and hand over metadata.
async fn trap_probe(a: Args) {
    init_v6(&a);
    if !a.get("--list", "").is_empty() { return trap_list(a).await; }
    let ih = unhex(&a.get("--ih", "")).expect("--ih HEX");
    let ctx = make_ctx(&a, true).await;
    let t = trap::Trap::new(a.num("--trap-port", "0"), 1000, false);
    t.add(ih);
    let (tx, mut rx) = mpsc::unbounded_channel();
    tokio::spawn(trap::run(t.clone(), ctx.utp.clone(), V6.load(Relaxed), 16, ctx.peer_id, Arc::new(trap_opts(&a)), Arc::new(|_: &[u8; 20]| false), tx));
    println!("{}", json!({"LISTENING": t.port}));
    let got = tokio::time::timeout(Duration::from_secs(a.num("--secs", "20")), rx.recv()).await.ok().flatten();
    let m = got.as_ref().and_then(|(_, info)| meta::parse(info));
    println!("{}", json!({"TRAP": {"ok": m.is_some(), "name": m.as_ref().map(|m| m.name.clone()), "trap": t.stats.json(),
        "utp_inbound": ctx.utp.as_ref().map(|u| u.stats.inbound.load(Relaxed))}}));
    std::process::exit(if m.is_some() { 0 } else { 1 });
}

/// trap --list FILE (hashes, one a line): takes incoming peers for all of them, someone else announces. A line of
/// counters every 10 s; what was fetched goes to --out as "ih name", --info DIR keeps the info dicts. Ends after --secs, or at once when
/// more than --in-stop connections/s come in over half a minute.
async fn trap_list(a: Args) {
    let ctx = make_ctx(&a, true).await;
    let t = trap::Trap::new(a.num("--trap-port", "0"), 100_000, a.get("--trap-v6", "0") == "1");
    for l in std::fs::read_to_string(a.get("--list", "")).expect("--list FILE").lines() { if let Some(h) = unhex(l.trim()) { t.add(h); } }
    let (tx, mut rx) = mpsc::unbounded_channel();
    // hash -> (handshakes, fetched)
    let seen: Arc<Mutex<HashMap<[u8; 20], (u32, bool)>>> = Arc::default();
    let s2 = seen.clone();
    let done = move |h: &[u8; 20]| { let mut g = s2.lock().unwrap(); let e = g.entry(*h).or_default(); e.0 += 1; e.1 };
    tokio::spawn(trap::run(t.clone(), ctx.utp.clone(), V6.load(Relaxed), a.num("--trap-conc", "200"), ctx.peer_id, Arc::new(trap_opts(&a)), Arc::new(done), tx));
    let (out, dir, stop) = (a.get("--out", "trap.txt"), a.get("--info", ""), a.num::<u64>("--in-stop", "50"));
    let end = Instant::now() + Duration::from_secs(a.num("--secs", "900"));
    let mut tick = tokio::time::interval(Duration::from_secs(10));
    let mut last: VecDeque<u64> = VecDeque::new();
    loop {
        tokio::select! {
            Some((ih, info)) = rx.recv() => {
                seen.lock().unwrap().entry(ih).or_default().1 = true;
                let Some(m) = meta::parse(&info) else { continue };
                use std::io::Write;
                let mut f = std::fs::OpenOptions::new().create(true).append(true).open(&out).expect("--out");
                let _ = writeln!(f, "{} {}", hex(&ih), m.name);
                if !dir.is_empty() { let _ = std::fs::write(format!("{dir}/{}", hex(&ih)), &info); }
            }
            _ = tick.tick() => {
                let n = t.stats.in_tcp.load(Relaxed) + ctx.utp.as_ref().map_or(0, |u| u.stats.inbound.load(Relaxed));
                last.push_back(n);
                if last.len() > 4 { last.pop_front(); }
                let rate = (n - last[0]) / (10 * (last.len() as u64 - 1).max(1));
                let g = seen.lock().unwrap();
                println!("{}", json!({"in": n, "in_s": rate, "hashes_with_handshake": g.len(), "got": g.values().filter(|x| x.1).count(), "trap": t.stats.json()}));
                if rate > stop { println!("TOO MANY INCOMING"); break; }
                if Instant::now() > end { break; }
            }
        }
    }
    std::process::exit(0);
}

/// One metadata job against given peers, for local tests against real clients.
async fn probe(a: Args) {
    init_v6(&a);
    let ih = unhex(&a.get("--ih", "")).expect("--ih HEX");
    let peers: Vec<SocketAddr> = a.get("--peers", "").split(',').filter_map(|s| s.parse().ok()).collect();
    let ctx = make_ctx(&a, true).await;
    let t0 = Instant::now();
    let info = peer::job(ctx.clone(), ih, peers, Duration::from_secs(a.num("--fetch-secs", "10"))).await;
    // give holepunch side tasks a moment to report
    tokio::time::sleep(Duration::from_millis(a.num("--settle-ms", "0"))).await;
    let m = info.as_deref().and_then(meta::parse);
    let u = ctx.utp.as_ref().map(|u| json!({"syn": u.stats.syn.load(Relaxed), "connected": u.stats.connected.load(Relaxed), "accepted": u.stats.accepted.load(Relaxed)}));
    println!("{}", json!({"PROBE": {"ok": m.is_some(), "ms": t0.elapsed().as_millis() as u64,
        "name": m.as_ref().map(|m| m.name.clone()), "files": m.as_ref().map(|m| m.files.len()),
        "peer": ctx.stats.json(), "utp": u, "wt": ctx.wt.as_ref().map(|w| w.stats.json())}}));
    std::process::exit(if m.is_some() { 0 } else { 1 });
}

/// Replays recorded jobs (--jobs-out lines "ih\tpeer,peer") with the given feature flags, so
/// configurations can be compared on the same infohashes and peers, below router saturation.
async fn replay(a: Args) {
    init_v6(&a);
    let jobs: Vec<([u8; 20], Vec<SocketAddr>)> = std::fs::read_to_string(a.get("--jobs", "")).expect("--jobs FILE")
        .lines().filter_map(|l| {
            let (h, p) = l.split_once('\t')?;
            Some((unhex(h)?, p.split(',').filter_map(|s| s.parse().ok()).collect()))
        }).collect();
    let ctx = make_ctx(&a, false).await;
    let sem = Arc::new(Semaphore::new(a.num("--conc", "300")));
    let fetch = Duration::from_secs(a.num("--fetch-secs", "6"));
    let ok = Arc::new(AtomicU64::new(0));
    // --fail-out FILE: the jobs that gave nothing, in the same format (to measure what a retry brings)
    let failed = Arc::new(Mutex::new(vec![]));
    let t0 = Instant::now();
    let mut js = tokio::task::JoinSet::new();
    for (ih, peers) in jobs.iter().cloned() {
        let (sem, ctx, ok, failed) = (sem.clone(), ctx.clone(), ok.clone(), failed.clone());
        js.spawn(async move {
            let _p = sem.acquire_owned().await;
            if peer::job(ctx, ih, peers, fetch).await.as_deref().and_then(meta::parse).is_some() { ok.fetch_add(1, Relaxed); } else { failed.lock().unwrap().push(ih); }
        });
    }
    while js.join_next().await.is_some() {}
    let fo = a.get("--fail-out", "");
    if !fo.is_empty() {
        let f: HashSet<[u8; 20]> = failed.lock().unwrap().iter().copied().collect();
        let t: String = jobs.iter().filter(|j| f.contains(&j.0)).map(|(h, p)| format!("{}\t{}\n", hex(h), p.iter().map(|x| x.to_string()).collect::<Vec<_>>().join(","))).collect();
        std::fs::write(&fo, t).expect("write --fail-out");
    }
    println!("{}", json!({"REPLAY": {"jobs": jobs.len(), "ok": ok.load(Relaxed), "secs": t0.elapsed().as_secs_f64().round(),
        "cpu_s": cpu_s(), "peer": ctx.stats.json(), "wt": ctx.wt.as_ref().map(|w| w.stats.json())}}));
}

/// Reads a dump (jsonl or jsonl.gz) into torrents.
fn read_dump(path: &str, c: &segidx::Cfg) -> Vec<segidx::Tor> { dump_lines(path).filter_map(|l| segidx::parse_tor(&l, c)).collect() }

fn dump_lines(path: &str) -> impl Iterator<Item = String> {
    use std::io::BufRead;
    let f = std::fs::File::open(path).expect("open dump");
    let r: Box<dyn std::io::Read> = if path.ends_with(".gz") { Box::new(flate2::read::GzDecoder::new(f)) } else { Box::new(f) };
    // a dump cut short must not become a smaller segment
    std::io::BufReader::new(r).lines().map(|l| l.expect("read dump"))
}

fn seg_cfg(a: &Args) -> segidx::Cfg {
    segidx::Cfg { level: a.num("--zlevel", "6"), max_files: a.num("--max-files", "50"), shard: a.num::<usize>("--shard-mb", "90") << 20, no_del: a.get("--no-del", "0") == "1", ..Default::default() }
}

/// train-dicts --dump X --out DIR: shared compression dictionaries (zdict.bin, del-dict.bin, pre-dict.bin).
/// build-seg --dump X --out DIR --dicts DIR: one index segment, dictionaries copied in (for testing with the client).
fn seg_tools(a: Args, sub: &str) {
    let t = Instant::now();
    let c = seg_cfg(&a);
    let out = a.get("--out", "seg");
    std::fs::create_dir_all(&out).unwrap();
    // --ext MB: sort on disk with buffers of that size, for segments that don't fit in memory; --dump takes several files then
    let ext: usize = a.num("--ext", "0");
    let tors = if ext > 0 { vec![] } else { read_dump(&a.get("--dump", ""), &c) };
    if sub == "train-dicts" {
        let (r, d, p) = segidx::train(&tors, &c);
        for (n, b) in [("zdict.bin", &r), ("del-dict.bin", &d), ("pre-dict.bin", &p)] { std::fs::write(format!("{out}/{n}"), b).unwrap(); }
        eprintln!("dicts from {} torrents: {} / {} / {} bytes, {:.1}s", tors.len(), r.len(), d.len(), p.len(), t.elapsed().as_secs_f64());
        return;
    }
    let dd = a.get("--dicts", "dicts");
    // --dict-ref /live/dicts/d1: root.json points to shared dictionaries by absolute path; else they are copied in
    let dref = a.get("--dict-ref", "");
    let rd = |n: &str| std::fs::read(format!("{dd}/{n}")).expect("read dict");
    let nm = |n: &str| if dref.is_empty() { n.to_string() } else { format!("{}/{n}", dref.trim_end_matches('/')) };
    let d = segidx::Dicts { rec: rd("zdict.bin"), del: rd("del-dict.bin"), pre: rd("pre-dict.bin"),
        rec_name: nm("zdict.bin"), del_name: nm("del-dict.bin"), pre_name: nm("pre-dict.bin") };
    let mut o = segidx::Out { dir: Some(out.clone()), files: vec![], mem: vec![] };
    if ext > 0 {
        let tmp = format!("{}.tmp", out.trim_end_matches('/'));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();
        let dumps = a.get("--dump", "");
        segext::build(dumps.split(',').flat_map(|p| dump_lines(p).filter_map(|l| segidx::parse_tor(&l, &c))), &d, &c, &tmp, ext << 20, &mut o);
        let _ = std::fs::remove_dir_all(&tmp);
    } else { segidx::build(&tors, &d, &c, &mut o); }
    drop(tors);
    let total: usize = o.files.iter().map(|f| f.1).sum();
    if dref.is_empty() { for n in ["zdict.bin", "del-dict.bin", "pre-dict.bin"] { std::fs::write(format!("{out}/{n}"), rd(n)).unwrap(); } }
    eprintln!("segment: {} files, {} MB, {:.2}s", o.files.len(), total >> 20, t.elapsed().as_secs_f64());
}

/// build-words --in DIR|FILE,FILE --list OUT.terms --out words.bin [--min-df 3]: joins the word lists of segments
/// (terms.bin) and makes the dictionary that clients download (words.rs); --zst FILE: packed, as it is uploaded.
fn words_tool(a: Args) {
    let t = Instant::now();
    let inp = a.get("--in", "");
    let files: Vec<String> = if std::path::Path::new(&inp).is_dir() {
        let mut v: Vec<String> = std::fs::read_dir(&inp).expect("read --in").filter_map(|e| Some(e.ok()?.path().to_string_lossy().into_owned())).filter(|p| p.ends_with(".terms")).collect();
        v.sort();
        v
    } else { inp.split(',').filter(|s| !s.is_empty()).map(String::from).collect() };
    let (list, out) = (a.get("--list", "all.terms"), a.get("--out", "words.bin"));
    if !files.is_empty() { println!("{} words in {} lists, {:.1}s", words::merge(&files, &list).expect("join lists"), files.len(), t.elapsed().as_secs_f64()); }
    let n = words::build(&list, &out, a.num("--min-df", "3")).expect("build the dictionary");
    let zst = a.get("--zst", "");
    if !zst.is_empty() {
        let (mut r, w) = (std::fs::File::open(&out).expect("read the dictionary"), std::fs::File::create(&zst).expect("write --zst"));
        zstd::stream::copy_encode(&mut r, w, a.num("--zlevel", "15")).expect("pack the dictionary");
    }
    println!("{n} words in the dictionary, {:.1} MB, {:.1}s", std::fs::metadata(&out).map_or(0, |m| m.len()) as f64 / 1e6, t.elapsed().as_secs_f64());
}

fn pub_cfg(a: &Args, log: String, dir: String) -> pubr::Cfg {
    let sign = Some(a.get("--sign-key", "")).filter(|s| !s.is_empty()).map(|p| dist::read_key(&p).expect("read --sign-key (hex seed)"));
    pubr::Cfg { log, dir, fold_max: a.num("--fold-max", "0"), drop_old: a.num("--drop-old", "0"), words_secs: a.num("--words-secs", "0"), no_del: a.get("--no-del", "0") == "1", raw: a.get("--pub-raw", "0") == "1", bucket: a.get("--pub-bucket", ""), prefix: a.get("--pub-prefix", "live"),
        dicts: a.get("--pub-dicts", "dicts"), dict_key: a.get("--pub-dict-key", "/live/dicts/d1"),
        seg_secs: a.num("--seg-secs", "60"), fanout: a.num("--fanout", "8"), seg_max: a.num("--seg-max", "40000"), seg_bytes: a.num("--seg-bytes", "20000000"),
        build_nice: a.num("--build-nice", "5"), legacy: a.get("--pub-legacy", ""),
        dist: pubr::Dist { sign, mirrors: a.get("--mirrors", "").split(',').filter(|s| !s.is_empty()).map(String::from).collect(),
            content_ids: a.get("--content-ids", "0") == "1", torrents: a.get("--torrents", "0") == "1", snap_secs: a.num("--snap-secs", "0") } }
}

/// collect | mirror | magnets | alive | keygen | dht-get | dht-put | backfill-files (see dist.rs)
fn dist_tools(a: Args, sc: &str) {
    let nodes = a.get("--nodes", "");
    if !nodes.is_empty() { *dhtkv::SEEDS.lock().unwrap() = load_nodes(&nodes).into_iter().filter(|a| a.is_ipv4()).collect(); }
    match sc {
        "collect" => {
            let log = a.get("--meta-out", "data/collect/meta.jsonl");
            let dir = a.get("--pub-dir", &format!("{}/pub", std::path::Path::new(&log).parent().map(|p| p.to_string_lossy().into_owned()).unwrap_or(".".into())));
            let pc = pub_cfg(&a, log, dir);
            let incoming = a.get("--incoming", &format!("incoming/{}/", pc.prefix));
            dist::collect(dist::CollectCfg { pc, incoming, every: a.num("--ingest-secs", "20"), filter_secs: a.num("--filter-secs", "600"),
                known: a.get("--known", "").split(',').filter(|s| !s.is_empty()).map(String::from).collect(), ingest: a.get("--ingest", "1") == "1", check: a.get("--check-alive", "1") == "1" });
        }
        "mirror" => {
            let pk = Some(a.get("--pubkey", "")).filter(|s| !s.is_empty()).map(|s| dist::unhex::<32>(&s).expect("--pubkey: 64 hex"));
            if let Err(e) = dist::mirror(&a.get("--from", ""), &a.get("--out", "mirror"), pk) { eprintln!("mirror: {e}"); std::process::exit(1); }
        }
        "magnets" => {
            let pk = Some(a.get("--pubkey", "")).filter(|s| !s.is_empty()).map(|s| dist::unhex::<32>(&s).expect("--pubkey: 64 hex"));
            match dist::magnets(&a.get("--from", ""), pk) {
                Ok(v) => for m in v { println!("{m}"); },
                Err(e) => { eprintln!("magnets: {e}"); std::process::exit(1); }
            }
        }
        // alive --ih HEX: does the DHT know a peer of it
        "alive" => println!("{:?}", dhtkv::alive(&dist::unhex::<20>(&a.get("--ih", "")).expect("--ih: 40 hex"), a.num("--secs", "10"))),
        "backfill-torrents" => {
            let m: Vec<String> = a.get("--mirrors", "").split(',').filter(|s| !s.is_empty()).map(|s| format!("{}/", s.trim_end_matches('/'))).collect();
            if let Err(e) = dist::backfill_torrents(&a.get("--pub-bucket", ""), &a.get("--pub-prefix", "live"), &m, &a.get("--tmp", "backfill")) { eprintln!("backfill-torrents: {e}"); std::process::exit(1); }
        }
        "keygen" => match dist::keygen(&a.get("--out", "bdx.key")) {
            Ok(pk) => println!("{pk}"),
            Err(e) => { eprintln!("keygen: {e}"); std::process::exit(1); }
        },
        "dht-get" => {
            let pk = dist::unhex::<32>(&a.get("--pubkey", "")).expect("--pubkey: 64 hex");
            match dhtkv::get(&pk, a.get("--salt", "").as_bytes(), a.num("--secs", "15")) {
                Some(it) => {
                    let ih = decode(&it.v).and_then(|v| v.get(b"ih").and_then(|x| x.bytes()).map(|b| dist::hex(b)));
                    println!("{}", json!({"seq": it.seq, "ih": ih}));
                }
                None => { eprintln!("dht-get: no item found"); std::process::exit(1); }
            }
        }
        "dht-put" => {
            let seed = dist::read_key(&a.get("--key", "")).expect("--key: file with hex seed");
            let ih = dist::unhex::<20>(&a.get("--ih", "")).expect("--ih: 40 hex");
            let mut v = b"d2:ih20:".to_vec();
            v.extend_from_slice(&ih);
            v.push(b'e');
            match dhtkv::put(&seed, a.get("--salt", "").as_bytes(), now_s() as i64, &v, a.num("--secs", "15")) {
                Ok((seq, acks)) => println!("{}", json!({"seq": seq, "acks": acks})),
                Err(e) => { eprintln!("dht-put: {e}"); std::process::exit(1); }
            }
        }
        "backfill-files" => if let Err(e) = dist::backfill(&a.get("--pub-bucket", "bdx"), &a.get("--pub-prefix", "live")) { eprintln!("backfill: {e}"); std::process::exit(1); },
        _ => unreachable!(),
    }
}

#[tokio::main]
async fn main() {
    let raw: Vec<String> = std::env::args().collect();
    if let Some(sc) = raw.get(1).filter(|s| *s == "train-dicts" || *s == "build-seg").cloned() { return seg_tools(Args(raw), &sc); }
    if raw.get(1).is_some_and(|s| s == "build-words") { return words_tool(Args(raw)); }
    // raw-terms --dump FILE --out FILE.terms: the word list of an archive, for the dictionary
    if raw.get(1).is_some_and(|s| s == "raw-terms") {
        let a = Args(raw);
        println!("{} words", pubr::terms_of(dump_lines(&a.get("--dump", "")), &seg_cfg(&a), &a.get("--out", "raw.terms")).expect("word list"));
        return;
    }
    if raw.get(1).map(|s| s.as_str()) == Some("publish") {
        // publisher alone (no crawling): tails --meta-out the same way the crawler's publisher thread does
        let a = Args(raw);
        let pc = pub_cfg(&a, a.get("--meta-out", "meta.jsonl"), a.get("--pub-dir", "pub"));
        return tokio::task::spawn_blocking(move || pubr::run(pc)).await.unwrap();
    }
    if let Some(sc) = raw.get(1).filter(|s| ["collect", "mirror", "magnets", "alive", "backfill-torrents", "keygen", "dht-get", "dht-put", "backfill-files"].contains(&s.as_str())).cloned() {
        return tokio::task::spawn_blocking(move || dist_tools(Args(raw), &sc)).await.unwrap();
    }
    if raw.get(1).map(|s| s.as_str()) == Some("log-dump") {
        if let Err(e) = hashlog::dump(raw.get(2).map(|s| s.as_str()).unwrap_or("")) { if e.kind() != std::io::ErrorKind::BrokenPipe { eprintln!("log-dump: {e}"); std::process::exit(1); } }
        return;
    }
    if raw.get(1).map(|s| s.as_str()) == Some("probe") { return probe(Args(raw)).await; }
    if raw.get(1).map(|s| s.as_str()) == Some("replay") { return replay(Args(raw)).await; }
    if raw.get(1).map(|s| s.as_str()) == Some("trap") { return trap_probe(Args(raw)).await; }
    if raw.iter().any(|a| a == "--help" || a == "-h") {
        eprintln!("see the header of crawler/src/main.rs for usage (running without a subcommand starts a crawl)");
        return;
    }
    let args = Args(raw);
    init_v6(&args);
    let trap_port: u16 = args.num("--trap-port", "0");
    let trap_share: f64 = args.num("--trap-share", "0.2");
    let mem_mb: u64 = args.num("--mem-mb", "700");
    // trap inbound budget: incoming connections per second we accept to receive. The hosting
    // provider's DDoS filter null-routes an IP that gets an inbound SYN flood (2026-12-22: flagged
    // "inbound TCP-SYN DDoS over port 51413" at ~3000/s). Inbound lags announces by minutes, so
    // the announce rate starts low, grows slowly and drops fast.
    let in_max: f64 = args.num("--trap-in-max", "300");
    let ann_max: u64 = args.num("--ann-max", "500");
    // announce packets in this run at most (0 = no cap). An announce can't be taken back: peers and crawlers keep
    // dialing the port for days, so the total is what bounds the inbound rate
    let ann_total: u64 = args.num("--ann-total", "0");
    let duration: u64 = args.num("--duration", "120");
    let pps: u64 = args.num("--pps", "2000");
    let port: u16 = args.num("--port", "0");
    // binary logs (hashlog.rs); names ending in .tsv are the text logs of older versions, converted below
    let out_arg = args.get("--out", "ih.bin");
    let out_path = hashlog::bin(&out_arg);
    let stem = out_path.trim_end_matches(".bin").to_string();
    let meta_path = args.get("--meta-out", &format!("{stem}.meta.jsonl"));
    // before the publisher starts: it appends to the .done list
    for (text, to, rec) in [(format!("{stem}.tsv"), out_path.clone(), hashlog::IH), (format!("{meta_path}.done"), hashlog::done_path(&meta_path), hashlog::DONE)] {
        if let Err(e) = hashlog::convert(&text, &to, rec) { eprintln!("log: converting {text}: {e}"); std::process::exit(1); }
    }
    let meta_conc: usize = args.num("--meta-conc", "500");
    let gp_share: f64 = args.num("--gp-share", "0.5");
    // share of get_peers while the lookup queue is over --lk-backlog: below 1.0 so sampling never stops
    // (retries due in bulk can fill the queue with hashes that rarely give metadata)
    let gp_max: f64 = args.num("--gp-max", "0.85");
    // with the hot queue the share moves between the two by itself
    let gp_min: f64 = args.num("--gp-min", "0.5");
    // backpressure: while more than this many lookups wait, all packets go to get_peers (0 = off).
    // Discovery outruns lookups ~50x; extra samples only grow the hash map without ever being processed.
    let lk_backlog: usize = args.num("--lk-backlog", "0");
    // --rotate-secs: every N seconds the meta and live logs are renamed to <path>.<unix time> and reopened,
    // so a publisher can take finished chunks; published infohashes go to <meta>.done.bin.
    let pub_bucket = args.get("--pub-bucket", "");
    // the streaming publisher tails the meta log by byte offset, so the log is never rotated under it
    let pdir = args.get("--pub-dir", &format!("{}/pub", std::path::Path::new(&meta_path).parent().map(|p| p.to_string_lossy().into_owned()).filter(|p| !p.is_empty()).unwrap_or(".".into())));
    let rotate_secs: u64 = if pub_bucket.is_empty() { args.num("--rotate-secs", "0") } else { 0 };
    if !pub_bucket.is_empty() {
        let pc = pub_cfg(&args, meta_path.clone(), pdir.clone());
        std::thread::spawn(move || pubr::run(pc));
    }
    let fetch_secs: u64 = args.num("--fetch-secs", "6");
    let near: usize = args.num("--near", "8");
    let jobs_out = args.get("--jobs-out", "");
    let live_path = hashlog::bin(&args.get("--live-out", &format!("{stem}.live.bin")));
    // the liveness log keeps the last one to two times this much: a full file becomes <file>.prev
    let live_mb: u64 = args.num("--live-mb", "512");
    // the map of known hashes takes this much memory at most, then it forgets (forget_score)
    let track_mb: usize = args.num("--track-mb", "500");
    // --out keeps this much of its end: the head is given back to the disk, the length and the offsets stay
    let out_mb: u64 = args.num("--out-mb", "4000");
    let nodes_path = args.get("--nodes", "data/crawl/nodes.txt");
    let qdir = std::path::PathBuf::from(args.get("--queue-dir", &format!("{}/queue",
        std::path::Path::new(&out_path).parent().map(|p| p.to_string_lossy().to_string()).filter(|p| !p.is_empty()).unwrap_or(".".into()))));
    let _ = std::fs::create_dir_all(&qdir);
    for p in [&out_path, &meta_path, &nodes_path, &live_path] {
        if let Some(d) = std::path::Path::new(p).parent() { let _ = std::fs::create_dir_all(d); }
    }

    let sock_std = udp_socket(port, false);
    let sock6_std = if V6.load(Relaxed) { Some(udp_socket(sock_std.local_addr().map(|a| a.port()).unwrap_or(port), true)) } else { None };
    eprintln!("ipv6: {}", V6.load(Relaxed));
    let id: [u8; 20] = rand::thread_rng().gen();
    let ctx = make_ctx(&args, false).await;
    let (launch_tx, mut launch_rx) = mpsc::unbounded_channel::<([u8; 20], Vec<SocketAddr>)>();
    let st = Arc::new(Mutex::new(State {
        queue: nodes::Areas::new(args.num("--node-queue", NODE_QUEUE)), lkq: store::DiskPq::open(&qdir, "lookup", MEM_LK, ok_lk), gp_out: VecDeque::new(), requery: nodes::Nodes::default(), pending: HashMap::new(),
        lookups: HashMap::new(), timers: BinaryHeap::new(), ids: BTreeMap::new(),
        next_tid: 0, seen: nodes::Seen::new(), fn_tried: HashSet::new(), responded: HashSet::new(), good: vec![],
        bep51: HashSet::new(), tr: store::Track::new(MERGE_AT),
        retry: (0..RETRY_SECS.len()).map(|i| store::DiskFifo::open(&qdir.join(format!("retry{i}")), MEM_RETRY, store::Order::Fifo, ok_retry)).collect(),
        out: hashlog::append(&out_path, hashlog::IH).expect("open out"),
        near, launch: launch_tx,
        ann_hi: VecDeque::new(), ann_out: VecDeque::new(), trap: None, ann_empty: args.get("--ann-empty", "0") == "1",
        alpha: args.num("--alpha", "6"), lk_budget: args.num("--lk-budget", "10"), lk_new: match args.get("--lk-new", "1").as_str() { "ab" => 2, m => (m == "1") as u8 },        refresh: (0..REFRESH_SECS.len()).map(|i| store::DiskFifo::open(&qdir.join(format!("refresh{i}")), MEM_REFRESH, store::Order::Fifo, ok_refresh)).collect(),
        relk: store::DiskFifo::open(&qdir.join("relookup"), MEM_REFRESH, store::Order::Fifo, |b| b.len() == 20),
        live: hashlog::append(&live_path, hashlog::LIVE).expect("open live"),
        rf_turn: false, rf_n: 0, rf_every: args.num::<u64>("--rf-every", "0"), rf_div: args.num::<u64>("--refresh-div", "1").max(1), lk_early: args.get("--lk-early", "1") == "1",
        lk_mode: match args.get("--lk-mode", "2").as_str() { "ab" => LK_AB, m => m.parse::<u8>().ok().filter(|m| *m < 4).expect("--lk-mode 0..3 or ab") }, arms: Default::default(),
        cls: HashMap::new(), yld: Default::default(), again: Default::default(),
        lk_enough: args.num("--lk-enough", "3"), junk: args.get("--junk", "1") == "1", known: None,
        hot: vec![VecDeque::new(); HOT_PRIO], hot_on: args.get("--hot", "1") == "1", cls_next: None, aside: VecDeque::new(), waited: (0, 0), idle: VecDeque::new(), idle_read: false, sift_ms: [0; 5], sifting: false, org: HashMap::new(), recent: nodes::Recent::new(nodes::RECENT_TURN), sifted: nodes::Recent::new(SIFTED_TURN), early: VecDeque::new(),
        fresh_n: 0, starts: 0, fills: 0, filler: Filler::default(), share: gp_max,
    }));
    // --filter URL: the collector's Bloom filter of infohashes it has (refetched every --filter-secs)
    let filter_url = args.get("--filter", "");
    if !filter_url.is_empty() {
        let (s2, secs) = (st.clone(), args.num("--filter-secs", "600"));
        std::thread::spawn(move || dist::filter_fetcher(filter_url, secs, move |b| s2.lock().unwrap().known = Some(Arc::new(b))));
    }
    let meta_out = Arc::new(Mutex::new(BufWriter::new(OpenOptions::new().create(true).append(true).open(&meta_path).expect("open meta"))));
    let stats = Arc::new(Stats::default());
    let ann_stop = std::path::Path::new(&out_path).with_file_name("no-announce");
    stats.ann_rate.store(ann_next(0, 0.0, in_max, ann_max, ann_stop.exists()), Relaxed);
    let sem = Arc::new(Semaphore::new(meta_conc));
    // A clean stop leaves the map in <queue-dir>/state.snap, tagged with the log sizes and the time of the last full pass.
    // It is used once: after a crash, a change of the logs, or a day without a full pass everything is read again.
    let flen = |p: &str| std::fs::metadata(p).map(|m| m.len()).unwrap_or(0);
    let snap_path = qdir.join("state.snap");
    let only = args.get("--dedup-only", "0") == "1";
    let snap = {
        let t = Instant::now();
        let mut s = st.lock().unwrap();
        let tag = if only { None } else { s.tr.load(&snap_path, |t| {
            let ok = t[0] == flen(&out_path) && t[1] == flen(&meta_path) && now_s().saturating_sub(t[2]) < 86400;
            if !ok { eprintln!("dedup: snapshot refused: logs {}+{} bytes, saved with {}+{}, last full pass {} s ago", flen(&out_path), flen(&meta_path), t[0], t[1], now_s().saturating_sub(t[2])); }
            ok
        }) };
        let _ = std::fs::remove_file(&snap_path);
        if tag.is_some() { eprintln!("dedup: {} known infohashes from the snapshot, {} MB, {:.1}s", s.tr.len(), s.tr.bytes() >> 20, t.elapsed().as_secs_f64()); }
        tag
    };
    let full_pass = snap.map_or_else(now_s, |t| t[2]);
    let meta_log = meta_path.clone();
    // dedup across runs: infohashes already logged to --out and already fetched (--meta-out)
    if snap.is_none() {
        let t = Instant::now();
        let mut kv: Vec<(u64, u32)> = vec![];
        // --out is not read: every hash without metadata waits in a queue, the others in it are forgotten ones
        let done = Ent { st: S_DONE, ..Default::default() }.pack();
        // the live meta log, chunks rotated but not yet published (<meta>.<unix>), and published ones (<meta>.done.bin)
        let mut metas = vec![meta_path.clone()];
        let mp = std::path::Path::new(&meta_path);
        let (mdir, mname) = (mp.parent().map(|p| p.to_path_buf()).filter(|p| !p.as_os_str().is_empty()).unwrap_or(".".into()), mp.file_name().unwrap().to_string_lossy().to_string());
        if let Ok(rd) = std::fs::read_dir(&mdir) {
            for e in rd.flatten() {
                let n = e.file_name().to_string_lossy().to_string();
                if n.strip_prefix(&format!("{mname}.")).is_some_and(|x| !x.is_empty() && x.bytes().all(|c| c.is_ascii_digit())) { metas.push(e.path().to_string_lossy().to_string()); }
            }
        }
        // the publisher frees (hole-punches) the head of the live log; its infohashes are in <meta>.done.bin
        let punched: u64 = std::fs::read_to_string(format!("{pdir}/state.json")).ok()
            .and_then(|s| serde_json::from_str::<serde_json::Value>(&s).ok()).and_then(|v| v["punched"].as_u64()).unwrap_or(0);
        for p in &metas {
            let from = if *p == meta_path { punched } else { 0 };
            let ls = std::fs::File::open(p).ok().map(|mut f| {
                use std::io::Seek;
                let _ = f.seek(std::io::SeekFrom::Start(from));
                std::io::BufRead::lines(std::io::BufReader::new(f)).map_while(Result::ok)
            });
            if let Some(ls) = ls {
                for l in ls { if let Some(k) = l.find("\"ih\":\"").and_then(|i| l.get(i + 6..)).and_then(unhex20) { kv.push((store::key(&k), done)); } }
            }
        }
        hashlog::each(&hashlog::done_path(&meta_path), hashlog::DONE, |r| kv.push((store::key(r.try_into().unwrap()), done))).expect("read .done.bin");
        let n_meta = kv.len();
        let mut s = st.lock().unwrap();
        s.tr.bulk(kv);
        eprintln!("dedup: {} known infohashes with metadata ({} log lines), {} MB, {:.1}s; queues: lookup {} retry {}",
            s.tr.len(), n_meta, s.tr.bytes() >> 20, t.elapsed().as_secs_f64(), s.lkq.len(), s.retry.iter().map(|q| q.len()).sum::<usize>());
    }
    let metaq = Arc::new(Mutex::new(store::DiskPq::open(&qdir, "meta", MEM_META, ok_job)));
    restore(&mut st.lock().unwrap(), &mut metaq.lock().unwrap(), snap.is_some());
    // the queues still hold hashes the map had forgotten: a full pass brings them all back
    {
        let mut s = st.lock().unwrap();
        if s.tr.bytes() > track_mb << 20 {
            let n = s.tr.evict((track_mb << 20) / 100 * 97, forget_score);
            eprintln!("map: forgot {n} hashes at the start, {} known, {} with metadata", s.tr.len(), s.tr.done());
        }
    }
    // --dedup-only 1: clean the queues and exit
    if only {
        let mut s = st.lock().unwrap();
        s.lkq.save(); s.relk.save();
        let State { retry, refresh, .. } = &mut *s;
        for q in retry.iter_mut().chain(refresh.iter_mut()) { q.save(); }
        metaq.lock().unwrap().save();
        return;
    }
    // metadata jobs being fetched now: one per infohash; unfinished ones go back to the queue on exit
    let running: Arc<Mutex<HashMap<[u8; 20], Vec<u8>>>> = Arc::new(Mutex::new(HashMap::new()));
    // --push URL: every fetched info dict also goes to <meta>.push and from there to the ingest endpoint
    let push_url = args.get("--push", "");
    let push_w: Option<Arc<Mutex<BufWriter<std::fs::File>>>> = if push_url.is_empty() { None } else {
        let p = format!("{meta_path}.push");
        let mut f = OpenOptions::new().create(true).append(true).open(&p).expect("open push");
        // a killed run can leave half a record at the end: close the line, so it doesn't spoil the next one
        if !ends_with_newline(&p) { let _ = f.write_all(b"\n"); }
        let w = Arc::new(Mutex::new(BufWriter::new(f)));
        let (w2, secs) = (w.clone(), args.num("--push-secs", "60"));
        std::thread::spawn(move || dist::pusher(p, push_url, secs, w2));
        Some(w)
    };
    // --meta-slim 1: only infohashes in the metadata log (for a crawler that pushes: the names and files are in <meta>.push)
    let slim = args.get("--meta-slim", "0") == "1";
    let save = {
        let (stats, meta_out, st, push_w) = (stats.clone(), meta_out.clone(), st.clone(), push_w.clone());
        Arc::new(move |ih: [u8; 20], info: &[u8], via: &str, np: usize, pa: &[SocketAddr]| -> bool {
            let Some(m) = meta::parse(info) else { return false };
            {
                // dedup: metadata of one infohash is written once, across runs too
                let mut s = st.lock().unwrap();
                let mut e = ent(&s, &ih).unwrap_or_default();
                if e.st == S_DONE || STOPPING.load(Relaxed) { return false; }
                e.st = S_DONE;
                put(&mut s, &ih, e);
                s.org.remove(&ih);
                if let Some(c) = s.cls.remove(&ih) { if c >= CLS_AGAIN { s.again[(c - CLS_AGAIN) as usize].1 += 1; } s.yld[c.min(CLS_AGAIN) as usize][Y_META] += 1; if c <= 10 { s.arms[(ih[19] & 3) as usize][4] += 1; } }
            }
            stats.meta_ok.fetch_add(1, Relaxed);
            stats.files.fetch_add(m.files.len() as u64, Relaxed);
            // one that must not be shown is only remembered as done
            let line = if slim || !nets::keep(&m, pa) { json!({"ih": hex(&ih)}) } else { json!({"ih": hex(&ih), "name": m.name, "plen": m.piece_len, "t": now_s(), "via": via, "np": np, "pa": pa.iter().filter(|a| a.port() != 0).take(8).map(|a| a.to_string()).collect::<Vec<_>>(),
                "files": m.files.iter().enumerate().map(|(i, (p, l))| match m.roots.get(i).filter(|r| !r.is_empty()) {
                    Some(r) => json!([p, l, r]), None => json!([p, l]) }).collect::<Vec<_>>()}) };
            let _ = writeln!(meta_out.lock().unwrap(), "{line}");
            if let Some(pw) = &push_w {
                let pa: Vec<String> = pa.iter().filter(|a| a.port() != 0).take(8).map(|a| a.to_string()).collect();
                let _ = writeln!(pw.lock().unwrap(), "{}", dist::push_line(info, via, np, &pa));
            }
            true
        })
    };
    // --ingest PREFIX: this publisher also takes metadata pushed by other crawlers (dist/ingest stores it in the bucket)
    let incoming = args.get("--ingest", "");
    if !incoming.is_empty() && !pub_bucket.is_empty() {
        let ic = dist::IngestCfg { bucket: pub_bucket.clone(), prefix: args.get("--pub-prefix", "live"), incoming, every: args.num("--ingest-secs", "30"),
            filter_secs: args.num("--pub-filter-secs", "3600"), check: args.get("--check-alive", "1") == "1", ingest: true, senders_path: format!("{meta_path}.senders.json"), par: args.num("--ingest-par", "4") };
        let (st1, st2, meta_out, stats, log, state) = (st.clone(), st.clone(), meta_out.clone(), stats.clone(), meta_path.clone(), format!("{pdir}/state.json"));
        std::thread::spawn(move || {
            let Some(r2) = pubr::R2::from_env() else { eprintln!("ingest: R2_* not set"); return };
            dist::ingest_loop(ic, &r2, |ih| is_done(&st1, ih),
                |fresh| {
                    let mut w = meta_out.lock().unwrap();
                    // marked first (the crawler itself may fetch one meanwhile), and given back if the write fails
                    let mut took: Vec<([u8; 20], Ent)> = vec![];
                    let mut text = String::new();
                    // the batch stays in the bucket and is taken by the next run
                    if STOPPING.load(Relaxed) { return false; }
                    for (ih, l) in fresh {
                        let mut s = st2.lock().unwrap();
                        let old = ent(&s, ih).unwrap_or_default();
                        if old.st == S_DONE { continue; }
                        put(&mut s, ih, Ent { st: S_DONE, ..old });
                        took.push((*ih, old));
                        text.push_str(l); text.push('\n');
                    }
                    if !dist::append_all(&mut w, &text) {
                        let mut s = st2.lock().unwrap();
                        for (ih, old) in took { put(&mut s, &ih, old); }
                        return false;
                    }
                    stats.ingested.fetch_add(took.len() as u64, Relaxed);
                    true
                },
                || {
                    let punched = std::fs::read(&state).ok().and_then(|b| serde_json::from_slice::<serde_json::Value>(&b).ok()).and_then(|v| v["punched"].as_u64()).unwrap_or(0);
                    dist::log_bloom(&log, punched)
                });
        });
    }
    let trap = if trap_port > 0 {
        let t = trap::Trap::new(trap_port, args.num("--trap-cap", "300000"), args.get("--trap-v6", "0") == "1");
        st.lock().unwrap().trap = Some(t.clone());
        let (tx, mut rx) = mpsc::unbounded_channel::<([u8; 20], Vec<u8>)>();
        let d = st.clone();
        tokio::spawn(trap::run(t.clone(), ctx.utp.clone(), V6.load(Relaxed), args.num("--trap-conc", "2000"), ctx.peer_id,
            Arc::new(trap_opts(&args)), Arc::new(move |ih: &[u8; 20]| is_done(&d, ih)), tx));
        let save = save.clone();
        tokio::spawn(async move { while let Some((ih, info)) = rx.recv().await { save(ih, &info, "trap", 0, &[]); } });
        eprintln!("trap: listening on tcp/utp port {trap_port}");
        Some(t)
    } else { None };

    // who showed hashes in earlier runs, and when each may be asked again
    let due_path = qdir.join("sample-due.bin").to_string_lossy().to_string();
    let seen_path = qdir.join("seen.bin").to_string_lossy().to_string();
    {
        let mut s = st.lock().unwrap();
        if s.seen.load(&seen_path) { eprintln!("loaded the addresses met before from {seen_path}"); }
        let v = s.requery.load(&due_path);
        eprintln!("loaded {} nodes to ask again from {due_path}", v.len()); // they count as met
        for a in v { s.seen.insert(a); }
    }
    // saved nodes first (they answered last time, most do BEP 51), then the bootstrap routers
    let saved = load_nodes(&nodes_path);
    eprintln!("loaded {} saved nodes from {nodes_path}", saved.len());
    *dhtkv::SEEDS.lock().unwrap() = saved.iter().filter(|a| a.is_ipv4()).copied().collect();
    {
        let mut s = st.lock().unwrap();
        for a in saved { if s.seen.insert(a) { s.queue.push_misc((a, Q::Sample)); } }
    }
    for h in BOOTSTRAP {
        if let Ok(addrs) = tokio::net::lookup_host(h).await {
            let mut s = st.lock().unwrap();
            for a in addrs {
                if (a.is_ipv4() || V6.load(Relaxed)) && s.seen.insert(a) { s.queue.push_misc((a, Q::FindNode)); }
            }
        }
    }

    // metadata launcher: one job per infohash with peers; the queue spills to disk, nothing is dropped
    {
        let (stats, ctx, save, st) = (stats.clone(), ctx.clone(), save.clone(), st.clone());
        let mut jobs_w = if jobs_out.is_empty() { None } else {
            Some(BufWriter::new(OpenOptions::new().create(true).append(true).open(&jobs_out).expect("open jobs-out")))
        };
        // jobs wait in a priority queue: more live (not known-dead) peers first, newer first on ties.
        // Workers take the best one as a slot frees.
        let pq = metaq.clone();
        let wake = Arc::new(tokio::sync::Notify::new());
        // --express 1: peer -> waiting swarms. A peer that accepts a connection is online now; its other
        // swarms in the queue get a job with that peer at the top priority.
        let express = args.get("--express", "0") == "1";
        let waiting: Arc<Mutex<(HashMap<SocketAddr, Vec<[u8; 20]>>, usize)>> = Arc::new(Mutex::new((HashMap::new(), 0)));
        if express {
            let (tx, mut rx) = mpsc::unbounded_channel::<SocketAddr>();
            *ctx.good_tx.lock().unwrap() = Some(tx);
            let (waiting, pq, wake, stats, st) = (waiting.clone(), pq.clone(), wake.clone(), stats.clone(), st.clone());
            tokio::spawn(async move {
                while let Some(a) = rx.recv().await {
                    let ihs = { let mut w = waiting.lock().unwrap(); let mut v = w.0.remove(&a).unwrap_or_default(); w.1 -= v.len().min(w.1); v.sort_unstable(); v.dedup(); v };
                    for ih in ihs {
                        if is_done(&st, &ih) { continue; }
                        pq.lock().unwrap().push(31, enc_job(&ih, &[a]));
                        stats.express.fetch_add(1, Relaxed);
                        wake.notify_one();
                    }
                }
            });
        }
        {
            let waiting = waiting.clone();
            let (pq, wake, stats, ctx, st) = (pq.clone(), wake.clone(), stats.clone(), ctx.clone(), st.clone());
            tokio::spawn(async move {
                while let Some((ih, peers)) = launch_rx.recv().await {
                    if let Some(w) = jobs_w.as_mut() {
                        let ps: Vec<String> = peers.iter().map(|p| p.to_string()).collect();
                        let _ = writeln!(w, "{}\t{}", hex(&ih), ps.join(","));
                        let _ = w.flush();
                    }
                    if is_done(&st, &ih) { continue; }
                    let live = peers.iter().filter(|p| !ctx.is_dead(p)).count();
                    if live == 0 { stats.meta_all_dead.fetch_add(1, Relaxed); fail(&mut st.lock().unwrap(), &stats, ih); continue; }
                    // a peer that connected before is likely online: such jobs go first (express mode)
                    let good = express && peers.iter().any(|p| ctx.is_good(p));
                    pq.lock().unwrap().push(if good { 31 } else { live.min(30) }, enc_job(&ih, &peers));
                    if express && !good {
                        let mut w = waiting.lock().unwrap();
                        if w.1 > WAITING_CAP { w.0 = Default::default(); w.1 = 0; }
                        for p in peers.iter().filter(|p| !ctx.is_dead(p)).take(16) { w.0.entry(*p).or_default().push(ih); w.1 += 1; }
                    }
                    wake.notify_one();
                }
            });
        }
        let push_max: u64 = args.num::<u64>("--push-max-mb", "4000") << 20;
        for _ in 0..meta_conc {
            let (pq, wake, stats, ctx, save, st, running) = (pq.clone(), wake.clone(), stats.clone(), ctx.clone(), save.clone(), st.clone(), running.clone());
            tokio::spawn(async move {
                loop {
                    // the receiver is slower than we are: jobs wait in their queue
                    while dist::PUSH_LAG.load(Relaxed) > push_max { tokio::time::sleep(Duration::from_secs(2)).await; }
                    let next = pq.lock().unwrap().pop();
                    let Some((_, item)) = next else { wake.notified().await; continue };
                    let Some((ih, peers)) = dec_job(&item) else { continue };
                    if is_done(&st, &ih) { continue; }
                    // an express copy of a job that is already being fetched (its peer is among that job's peers)
                    { let mut r = running.lock().unwrap(); if r.contains_key(&ih) { continue; } r.insert(ih, item); }
                    stats.meta_started.fetch_add(1, Relaxed);
                    let np = peers.len();
                    // peers stored with the metadata (the index hands them to clients): the one that answered first,
                    // then the others, peers that accepted a connection before first
                    let cand: Vec<SocketAddr> = peers.iter().filter(|p| p.is_ipv4() && !ctx.is_dead(p)).copied().collect();
                    let ok = match peer::job_ex(ctx.clone(), ih, peers, Duration::from_secs(fetch_secs)).await {
                        Some((info, from)) => {
                            let mut pa = vec![from];
                            { let g = ctx.good_tr.lock().unwrap(); let (a, b): (Vec<SocketAddr>, Vec<SocketAddr>) = cand.into_iter().filter(|p| *p != from).partition(|p| g.contains_key(p)); pa.extend(a); pa.extend(b); }
                            pa.retain(|p| p.is_ipv4());
                            save(ih, &info, "dht", np, &pa)
                        }
                        None => false };
                    running.lock().unwrap().remove(&ih);
                    if !ok && !is_done(&st, &ih) { fail(&mut st.lock().unwrap(), &stats, ih); }
                    stats.meta_done.fetch_add(1, Relaxed);
                }
            });
        }
        let _ = &sem;
    }

    // --trackers HOST:PORT,...: which hashes of the disk queue have seeders. Each tracker gets its own part of the queue
    // and --trk-rate scrapes a second
    let rows = Rows::default();
    let mut trk = vec![];
    let mut trk_by: HashMap<String, Arc<tracker::Tracker>> = HashMap::new();
    for a in args.get("--trackers", "").split(',').filter(|x| !x.is_empty()) {
        let t = tracker::Tracker::start(a.to_string(), ctx.peer_id, false).await.expect("tracker socket");
        trk_by.insert(a.to_string(), t.clone());
        trk.push(t);
    }
    st.lock().unwrap().sifting = !trk.is_empty();
    let all = Arc::new(trk.clone());
    for (a, t) in &trk_by {
        tokio::spawn(sift(judge(&rows, format!("{a} (our queue)")), t.clone(), all.clone(), st.clone(), stats.clone(), args.num::<f64>("--trk-rate", "3").clamp(0.1, 100.0), args.get("--trk-peers", "1")));
    }
    // --rutracker N: N announces a second for the topics of RuTracker we have no metadata of (0: off)
    let rt = match args.num::<f64>("--rutracker", "0") {
        n if n > 0.0 => {
            let t = Arc::new(rutracker::Rt::new(qdir.join("rutracker.done").to_string_lossy().into_owned()).expect("http client"));
            let feed = source::Feed::new(judge(&rows, "rutracker".into()), st.clone(), stats.clone(), 13, Some(n.min(50.0)), 32);
            tokio::spawn(rutracker_run(feed, t.clone(), ctx.peer_id));
            Some(t)
        }
        _ => None,
    };

    // --magnets FILE: a magnet link a line, from anywhere (source.rs)
    match args.get("--magnets", "") {
        p if !p.is_empty() => {
            let feed = source::Feed::new(judge(&rows, "magnets".into()), st.clone(), stats.clone(), 14, None, 128);
            let tried = lists::Tried::open(qdir.join("magnets.tried").to_string_lossy().into_owned(), now_s()).expect("magnets.tried");
            tokio::spawn(source::magnets_run(feed, p, tried, ctx.peer_id, trk.iter().map(|t| Arc::new(source::Announcer::Udp(t.clone()))).collect()));
        }
        _ => {}
    }

    // --lists HOST:PORT[=RATE],...: trackers that give their whole list, always kept (http://HOST:PORT or https://: no UDP
    // announces there); --tracker-sources default|URL,...: find more of them in public lists of trackers (trkreg.rs)
    let (hosts, sources) = (args.get("--lists", ""), args.get("--tracker-sources", ""));
    let lt = if hosts.is_empty() && sources.is_empty() { None } else {
        let c = Arc::new(Lists {
            trk: trk_by, peer_id: ctx.peer_id, tried: lists::Tried::open(qdir.join("lists.tried").to_string_lossy().into_owned(), now_s()).expect("lists.tried"),
            ls: Default::default(), st: st.clone(), stats: stats.clone(), rows: rows.clone(), on: Default::default(),
            reg: trkreg::Reg::open(qdir.join("trackers.tsv").to_string_lossy().into_owned()),
        });
        let mut known: HashMap<String, trkreg::Rec> = c.reg.working().into_iter().collect();
        for a in hosts.split(',').filter(|x| !x.is_empty()) {
            let (a, rate) = a.split_once('=').map_or((a, None), |(a, r)| (a, r.parse::<f64>().ok().map(|r| r.clamp(0.1, 100.0))));
            let (scheme, host) = a.split_once("://").unwrap_or(("", a));
            let from = known.remove(host).map_or(0, |r| r.read + r.pause);
            c.reg.put(host, if scheme.is_empty() { trkreg::Kind::Udp } else { trkreg::Kind::Http }, scheme == "https");
            tokio::spawn(list_run(c.clone(), host.to_string(), scheme == "https", !scheme.is_empty(), true, rate, from));
        }
        if !sources.is_empty() {
            for (a, r) in known { tokio::spawn(list_run(c.clone(), a, r.tls, r.kind == trkreg::Kind::Http, false, None, r.read + r.pause)); }
            tokio::spawn(trackers_run(c.clone(), if sources == "default" { trkreg::SOURCES.into() } else { sources }));
        }
        Some(c)
    };

    // metrics + pending cleanup
    {
        let (trk, rt, lt, rows) = (trk.clone(), rt.clone(), lt.clone(), rows.clone());
        let (st, stats, meta_out, nodes_path, ctx, trap, metaq, due_path) = (st.clone(), stats.clone(), meta_out.clone(), nodes_path.clone(), ctx.clone(), trap.clone(), metaq.clone(), due_path.clone());
        let out_path = out_path.clone();
        tokio::spawn(async move {
            let t0 = Instant::now();
            let (mut ls, mut lr, mut li, mut lg, mut lm) = (0u64, 0u64, 0u64, 0u64, 0u64);
            let mut last_in = 0u64;
            let mut last_rot = Instant::now();
            let mut mem_min = 0;
            let mut forgot = 0;
            let (mut trims, mut trim_ms, mut last_trim) = (0u64, 0u64, Instant::now());
            let (meta_path, live_path) = (meta_path.clone(), live_path.clone());
            loop {
                tokio::time::sleep(Duration::from_secs(10)).await;
                if let Some(t) = trap.as_ref() {
                    let inb = t.stats.in_tcp.load(Relaxed) + t.stats.in_utp.load(Relaxed);
                    let rate = (inb - last_in) as f64 / 10.0;
                    last_in = inb;
                    stats.ann_rate.store(ann_next(stats.ann_rate.load(Relaxed), rate, in_max, ann_max, ann_stop.exists()), Relaxed);
                    stats.in_rate_max.fetch_max(rate as u64, Relaxed);
                }
                let (s, r, i, g, m) = (stats.sent.load(Relaxed), stats.resp.load(Relaxed), stats.new_ih.load(Relaxed),
                    stats.gp_sent.load(Relaxed), stats.meta_ok.load(Relaxed));
                let rfq: usize;
                // the freed memory first: up to 200 MB of it counted as used, and what is shed below only became more of it,
                // so past the limit everything was shed every 10 s
                let rss = rss_mb();
                if rss > mem_mb || rss * 100 > mem_mb * 93 && last_trim.elapsed() > Duration::from_secs(60) {
                    let t = Instant::now();
                    tokio::task::spawn_blocking(trim_heap).await.ok();
                    last_trim = Instant::now();
                    trims += 1;
                    trim_ms = trim_ms.max(t.elapsed().as_millis() as u64);
                }
                let (seen, gq, b51, nids, nlk, nq) = {
                    let mut x = st.lock().unwrap();
                    let cut = Instant::now() - Duration::from_secs(20);
                    x.pending.retain(|_, (_, t)| *t > cut);
                    let _ = x.out.flush();
                    save_nodes(&x, &nodes_path);
                    // node sets only grow: drop them past a cap (nodes get re-queried). Infohash state
                    // and queues are never shed: queues live on disk, the dedup map is 12 bytes a hash.
                    // soft memory limit: past it, shed every rebuildable set at once
                    if rss_mb() > mem_mb {
                        stats.mem_shed.fetch_add(1, Relaxed);
                        x.fn_tried.clear(); x.responded.clear(); x.bep51.clear();
                        x.ann_out.clear(); x.ann_hi.clear();
                        // every second node: lookups need near nodes in the whole ID space
                        let mut odd = false;
                        x.ids.retain(|_, _| { odd = !odd; odd });
                        x.queue.shrink(4 * nodes::AREAS);
                        ctx.dead.lock().unwrap().clear();
                        ctx.good_tr.lock().unwrap().clear();
                        x.fn_tried.shrink_to_fit(); x.responded.shrink_to_fit();
                    }
                    if x.fn_tried.len() > SEEN_CAP { x.fn_tried.clear(); }
                    // only keeps `good` free of repeats
                    if x.good.len() >= GOOD_NODES { x.responded = HashSet::new(); }
                    if t0.elapsed().as_secs() / 60 != mem_min {
                        mem_min = t0.elapsed().as_secs() / 60;
                        // for a crash; a clean stop saves it too
                        if mem_min % 10 == 0 { if let Err(e) = x.requery.save(&due_path) { eprintln!("{due_path}: {e}"); } }
                        let y: Vec<String> = (0..CLASSES).map(|c| { let [l, p, q, j, m] = x.yld[c];
                            format!("{} lk={l} pk={p} peers={q} jobs={j} meta={m} ({:.1}/1000pk)", CLASS_NAMES[c], 1000.0 * m as f64 / p.max(1) as f64) }).collect();
                        eprintln!("yield: {} | sampled={} new={}", y.join(" | "), stats.samples.load(Relaxed), stats.new_ih.load(Relaxed));
                        if !trk.is_empty() {
                            let v: Vec<String> = x.again.chunks(4).map(|c| c.iter().map(|(j, m)| format!("{m}/{j}")).collect::<Vec<_>>().join(" ")).collect();
                            eprintln!("tried: {}", tried::report());
                            eprintln!("leech-again, metadata/jobs by failed tries (1-3 4-7 8-14 15+), leechers 1: {} | 2-3: {} | 4-9: {} | 10+: {}", v[0], v[1], v[2], v[3]);
                        }
                        for t in &trk { eprintln!("tracker {}", t.report()); }
                        if !trk.is_empty() { eprintln!("waiting hashes for the trackers: read={} valid={} aside={} | batches, ms for a slot, to take, to scrape, to announce: {:?}", x.waited.0, x.waited.1, x.aside.len(), x.sift_ms); }
                        if let Some(t) = &rt { eprintln!("rutracker: {}", t.report()); }
                        if let Some(c) = &lt { eprintln!("lists: {}\ntrackers: {}", c.ls.report(), c.reg.report()); }
                        for r in rows.lock().unwrap().iter() { eprintln!("list tracker {}", r.report()); }
                        if x.lk_mode == LK_AB || x.lk_new == 2 {
                            let v: Vec<String> = (0..4).map(|i| { let ([l, p, w, n, m], d) = (x.arms[i], ctx.stats.arm_dials[i].load(Relaxed)); let k = |a: u64, b: u64| a as f64 / b.max(1) as f64;
                                format!("{i} lk={l} pk/lk={:.1} with peers={:.0}% peers/lk={:.1} dials={d} meta={m} ({:.1}/1000pk {:.1}/1000dials {:.1}/1000lk)", k(p, l), 100.0 * k(w, l), k(n, l), 1000.0 * k(m, p), 1000.0 * k(m, d), 1000.0 * k(m, l)) }).collect();
                            eprintln!("ab: {}", v.join(" | "));
                        }
                        if ctx.net_ab > 0 {
                            let mut c: Vec<(String, [u64; 4])> = junk::CLIENTS.lock().unwrap().iter().map(|(k, v)| (k.clone(), *v)).collect();
                            c.sort_by_key(|x| Reverse(x.1.iter().sum::<u64>()));
                            eprintln!("clients (ok/closed/silent/other): {}", c.iter().take(30).map(|(k, v)| format!("{k} {}/{}/{}/{}", v[0], v[1], v[2], v[3])).collect::<Vec<_>>().join(" | "));
                            for (i, way) in peer::NET_WAYS[(ctx.net_ab as usize - 1).min(2)].iter().enumerate() {
                                if ctx.net_ab == 3 { eprintln!("punch: {way}: {}", peer::PUNCH_NAMES.iter().zip(&ctx.stats.punch[i]).map(|(n, x)| format!("{n}={}", x.load(Relaxed))).collect::<Vec<_>>().join(" ")); }
                                let v: Vec<u64> = ctx.stats.net[i].iter().map(|x| x.load(Relaxed)).collect();
                                eprintln!("net: {way}: {} ({:.1} meta/1000 jobs, {:.1} /1000 tried)", peer::NET_NAMES.iter().zip(&v).map(|(n, x)| format!("{n}={x}")).collect::<Vec<_>>().join(" "), 1000.0 * v[1] as f64 / v[0].max(1) as f64, 1000.0 * v[1] as f64 / v[2].max(1) as f64);
                            }
                        }
                        if let Some(t) = trap.as_ref() { eprintln!("trap stats: ann_sent={} {}", stats.ann_sent.load(Relaxed), t.stats.json()); }
                        eprintln!("sampling, untried hashes: {}", x.requery.report());
                        eprintln!("areas: {}", x.queue.report());
                        eprintln!("new hashes by first byte: {}", x.queue.report_new());
                        eprintln!("mix: lookups {:.1}% of packets, disk queue {:.0}% of the fillers, fresh waiting {}", x.share * 100.0, x.filler.disk() * 100.0, x.hot[1..].iter().map(|q| q.len()).sum::<usize>());
                        if x.tr.bytes() > track_mb << 20 {
                            let t = Instant::now();
                            let n = x.tr.evict((track_mb << 20) / 100 * 97, forget_score);
                            forgot += n;
                            eprintln!("map: forgot {n} hashes in {} ms, {forgot} since the start; {} known, {} with metadata", t.elapsed().as_millis(), x.tr.len(), x.tr.done());
                        }
                        let len = flen(&out_path);
                        if mem_min % 10 == 0 && len > out_mb << 20 { store::free_head(std::path::Path::new(&out_path), len - (out_mb << 20)); }
                        let (used, free) = heap_mb();
                        eprintln!("mem: rss={} heap={used} free={free} track={} cut_nets={:?} junk_ports={} | queue={} requery={} seen={} fn={} resp={} ids={} good={} pending={} gp_out={} timers={} dead={} good_tr={} shed={} trims={trims} longest_ms={trim_ms} full_hosts={}",
                            rss_mb(), x.tr.bytes() >> 20, junk::cut_nets(), junk::bad_ports(), x.queue.len(), x.requery.len(), x.seen.len(), x.fn_tried.len(), x.responded.len(), x.ids.len(), x.good.len(),
                            x.pending.len(), x.gp_out.len(), x.timers.len(), ctx.dead.lock().unwrap().len(), ctx.good_tr.lock().unwrap().len(), stats.mem_shed.load(Relaxed), crowd::busy());
                    }
                    if x.bep51.len() > SEEN_CAP { x.bep51.clear(); }
                    x.lkq.sync();
                    for q in x.retry.iter_mut() { q.sync(); }
                    for q in x.refresh.iter_mut() { q.sync(); }
                    x.relk.sync();
                    let _ = x.live.flush();
                    if std::fs::metadata(&live_path).is_ok_and(|m| m.len() > live_mb << 20) && std::fs::rename(&live_path, format!("{live_path}.prev")).is_ok() {
                        if let Ok(f) = hashlog::append(&live_path, hashlog::LIVE) { x.live = f; }
                    }
                    rfq = x.refresh.iter().map(|q| q.len()).sum::<usize>() + x.relk.len();
                    (x.seen.len(), x.lkq.len(), x.bep51.len(), x.ids.len(), x.lookups.len(), x.retry.iter().map(|q| q.len()).sum::<usize>())
                };
                let _ = meta_out.lock().unwrap().flush();
                if rotate_secs > 0 && last_rot.elapsed().as_secs() >= rotate_secs {
                    last_rot = Instant::now();
                    let ts = now_s();
                    {
                        let mut w = meta_out.lock().unwrap();
                        let _ = w.flush();
                        if std::fs::rename(&meta_path, format!("{meta_path}.{ts}")).is_ok() {
                            if let Ok(f) = OpenOptions::new().create(true).append(true).open(&meta_path) { *w = BufWriter::new(f); }
                        }
                    }
                    let mut x = st.lock().unwrap();
                    let _ = x.live.flush();
                    if std::fs::rename(&live_path, format!("{live_path}.{ts}")).is_ok() {
                        if let Ok(f) = hashlog::append(&live_path, hashlog::LIVE) { x.live = f; }
                    }
                }
                let mq = { let mut q = metaq.lock().unwrap(); q.sync(); q.len() };
                let ps = &ctx.stats;
                let inflight = stats.meta_started.load(Relaxed) - stats.meta_done.load(Relaxed);
                eprintln!("{:4}s out={}/s resp={:.0}% nodes={} ids={} bep51={} ih={} (+{}/s) | gp={}/s lkq={} retry={} lk={}/{} peers={} pk/lk={:.1} | rf q={} run={} alive={} empty={} relk={} | meta ok={} (+{:.1}/s) inflight={} metaq={} conn t/u={}/{} fail={} ok t/u/pex={}/{}/{}",
                    t0.elapsed().as_secs(), (s - ls) / 10, 100.0 * (r - lr) as f64 / (s - ls).max(1) as f64, seen, nids, b51, i, (i - li) / 10,
                    (g - lg) / 10, gq, nq, nlk, stats.lk.load(Relaxed), stats.lk_peers.load(Relaxed),
                    stats.lk_pk.load(Relaxed) as f64 / (stats.lk.load(Relaxed) + stats.rf_run.load(Relaxed) + stats.rf_relk.load(Relaxed)).max(1) as f64,
                    rfq, stats.rf_run.load(Relaxed), stats.rf_alive.load(Relaxed), stats.rf_empty.load(Relaxed), stats.rf_relk.load(Relaxed),
                    m, (m - lm) as f64 / 10.0, inflight, mq,
                    ps.conn_tcp.load(Relaxed), ps.conn_utp.load(Relaxed), ps.conn_fail.load(Relaxed),
                    ps.ok_tcp.load(Relaxed), ps.ok_utp.load(Relaxed), ps.ok_pex.load(Relaxed));
                if V6.load(Relaxed) || trap.is_some() {
                    eprintln!("      v6: nodes={} resp={} peers={} dial={} ok={} | trap: ann={} ({}/s) ok={} err={} {}", stats.nodes6.load(Relaxed), stats.resp6.load(Relaxed),
                        stats.peers6.load(Relaxed), ps.dial_v6.load(Relaxed), ps.ok_v6.load(Relaxed), stats.ann_sent.load(Relaxed), stats.ann_rate.load(Relaxed),
                        stats.ann_ok.load(Relaxed), stats.ann_err.load(Relaxed),
                        trap.as_ref().map(|t| t.stats.json().to_string()).unwrap_or_default());
                }
                ls = s; lr = r; li = i; lg = g; lm = m;
            }
        });
    }

    // DHT on its own thread and single-threaded runtime: metadata jobs (thousands of sockets on the
    // main runtime) must not delay the UDP loop, or replies overflow the socket buffer.
    let t0 = Instant::now();
    let dht = {
        let (st, stats) = (st.clone(), stats.clone());
        std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread().enable_all().build().expect("dht runtime");
            rt.block_on(async move {
                let sock = Arc::new(UdpSocket::from_std(sock_std).expect("dht socket"));
                let sock6 = sock6_std.map(|s6| Arc::new(UdpSocket::from_std(s6).expect("dht socket v6")));
                // sender: token bucket, 10 ms ticks; part of the budget goes to get_peers lookups
                {
                    let (sock, sock6, st, stats) = (sock.clone(), sock6.clone(), st.clone(), stats.clone());
                    tokio::spawn(async move {
                        let mut tick = tokio::time::interval(Duration::from_millis(10));
                        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                        let mut credit = 0f64;
                        let mut ann_credit = 0f64;
                        let (mut tuned, mut tunes) = (Instant::now(), 0u32);
                        let mut last = Instant::now();
                        loop {
                            tick.tick().await;
                            // credit by elapsed time, so late ticks under load don't lower the rate
                            let now_t = Instant::now();
                            credit = (credit + pps as f64 * (now_t - last).as_secs_f64()).min(pps as f64 / 10.0);
                            let ar = stats.ann_rate.load(Relaxed) as f64;
                            ann_credit = (ann_credit + ar * (now_t - last).as_secs_f64()).min(ar / 10.0 + 1.0);
                            last = now_t;
                            let n = credit as usize;
                            credit -= n as f64;
                            let batch: Vec<(SocketAddr, Vec<u8>, bool)> = {
                                let mut guard = st.lock().unwrap();
                                let s = &mut *guard;
                                timers(s, &stats);
                                s.idle_read = false;
                                let mut rng = rand::thread_rng();
                                let mut b = Vec::with_capacity(n);
                                // once a second: the share, by how many lookups went without a fresh hash; every ten: the yields
                                if now_t.duration_since(tuned) >= Duration::from_secs(1) {
                                    tuned = now_t;
                                    if s.starts > 0 {
                                        let fresh = s.hot[1..].iter().map(|q| q.len()).sum();
                                        s.share = next_share(s.share, s.fills as f64 / s.starts as f64, fresh, gp_min, gp_max);
                                    }
                                    (s.starts, s.fills) = (0, 0);
                                    tunes += 1;
                                    if tunes % 10 == 0 {
                                        let y = |c: &[usize]| c.iter().fold((0, 0), |a, c| (a.0 + s.yld[*c][Y_PK], a.1 + s.yld[*c][Y_META]));
                                        let tot = [y(&[7, 8]), y(&[0, 1, 2, 9])];
                                        s.filler.update(tot);
                                        s.requery.fade();
                                    }
                                }
                                let share = if lk_backlog == 0 || s.lkq.len() <= lk_backlog { gp_share } else if s.hot_on { s.share } else { gp_max };
                                let gp_n = (n as f64 * share).round() as usize;
                                let now = Instant::now();
                                // trap announces first, within their share of the budget
                                // announces: at most trap_share of the packets and at most ann_rate/s, which the
                                // inbound controller sets (every announce brings peers that dial us later)
                                let ann_n = ((n as f64 * trap_share).round() as usize).min(ann_credit as usize)
                                    .min(if ann_total > 0 { ann_total.saturating_sub(stats.ann_sent.load(Relaxed)) as usize } else { usize::MAX });
                                ann_credit -= ann_n as f64;
                                while b.len() < ann_n {
                                    let Some((ih, a, tok)) = s.ann_hi.pop_front().or_else(|| s.ann_out.pop_front()) else { break };
                                    let r: [u8; 2] = rng.gen();
                                    b.push((a, announce(&id, &ih, trap_port, &tok, &[b'a', r[0], r[1]]), false));
                                    stats.ann_sent.fetch_add(1, Relaxed);
                                }
                                let gp_n = gp_n + b.len();
                                // one get_peers packet: pending follow-ups first, else start a new lookup
                                let gp = |s: &mut State, b: &mut Vec<(SocketAddr, Vec<u8>, bool)>| -> bool {
                                    if s.gp_out.is_empty() {
                                        // just started, no nodes known yet: a lookup would fail at once
                                        if s.ids.is_empty() || s.ids.len() < 200 && !s.queue.is_empty() { return false; }
                                        if s.lookups.len() >= LK_MAX { return false; }
                                        // one start in --rf-every goes to the refresh cycle (due refreshes, then full re-lookups):
                                        // new hashes bring metadata, refreshes only keep peer counts fresh
                                        s.rf_n = s.rf_n.wrapping_add(1);
                                        s.rf_turn = s.rf_every > 0 && s.rf_n % s.rf_every == 0;
                                        let maint = |s: &mut State| -> bool {
                                            if let Some(it) = pop_refresh(s) { start_refresh(s, &stats, &it); return true; }
                                            if let Some(it) = s.relk.pop() {
                                                if let Ok(ih) = <[u8; 20]>::try_from(&it[..]) { if !s.lookups.contains_key(&ih) { start_full(s, &stats, ih, None, &[], true); } }
                                                return true;
                                            }
                                            false
                                        };
                                        if s.rf_turn && maint(s) {
                                        } else if let Some((ih, from, mut e)) = { s.starts += 1; pop_hot(s, 1..HOT_PRIO) }.or_else(|| {
                                            s.fills += 1;
                                            if rand::random::<f64>() < s.filler.disk() && s.lkq.len() > 0 { None } else { pop_hot(s, 0..1).or_else(|| pop_early(s)) }
                                        }) {
                                            let early = e.st == S_RETRY;
                                            e.st = S_LOOKUP;
                                            put(s, &ih, e);
                                            if s.lookups.contains_key(&ih) { return true; }
                                            s.cls_next = Some(if early { 8 } else if e.tries > 0 { 7 } else { match e.mask.count_ones() { 0 | 1 => 4, 2 | 3 => 5, _ => 6 } });
                                            start_full(s, &stats, ih, Some(from), &[], false);
                                        } else {
                                            match s.lkq.pop() {
                                                Some((p, item)) => {
                                                    let Some((ih, origin, _deferred, extra)) = dec_lk(&item) else { return true };
                                                    let Some(mut e) = ent(s, &ih) else { return true };
                                                    // dedup: only the copy in the bucket the map names is valid
                                                    if !e.cp || e.qp as usize != p { stats.lk_stale.fetch_add(1, Relaxed); return true; }
                                                    e.cp = false;
                                                    // fetched, in work or waiting for a retry: the copy is used up
                                                    if !matches!(e.st, S_QUEUED | S_NONE) { put(s, &ih, e); stats.lk_stale.fetch_add(1, Relaxed); return true; }
                                                    e.st = S_LOOKUP;
                                                    put(s, &ih, e);
                                                    if s.sifting && s.aside.len() < ASIDE_CAP && for_trackers(&e, origin) { s.aside.push_back(Aside { ih, origin, shown: false }); return true; }
                                                    // the refresh cycle is looking it up right now: its result counts
                                                    if s.lookups.contains_key(&ih) { return true; }
                                                    if e.tries > 0 && e.dem == 0 && origin.is_some() { s.cls_next = Some(9); }
                                                    start_full(s, &stats, ih, origin, &extra, false);
                                                }
                                                None => { if s.rf_every == 0 || !maint(s) { return false; } }
                                            }
                                        }
                                        if s.gp_out.is_empty() { return true; }
                                    }
                                    let Some((ih, node)) = s.gp_out.pop_front() else { return false };
                                    // the lookup ended before this packet left
                                    if !s.lookups.contains_key(&ih) { return true; }
                                    s.next_tid = s.next_tid.wrapping_add(1);
                                    let t = s.next_tid;
                                    s.pending.insert(t, (ih, now));
                                    b.push((node, query(Q::GetPeers(ih), &id, &ih, &t.to_be_bytes()), true));
                                    true
                                };
                                while b.len() < gp_n && gp(s, &mut b) {}
                                while b.len() < n {
                                    let tid: [u8; 2] = rng.gen();
                                    let mut target: [u8; 20] = s.queue.aim(rng.gen(), || rng.gen::<u32>() as usize);
                                    if let Some(g) = s.requery.pick(now, !s.queue.is_empty(), rng.gen()) {
                                        let ((a, k), area) = if g == nodes::NEW { s.queue.pop().unwrap() } else { ((s.requery.pop(g).unwrap(), Q::Sample), None) };
                                        // half of the questions are about the node's own area: it knows its neighbours best,
                                        // about the rest of the space everybody names the same few nodes
                                        if let (Some(x), true) = (area, rng.gen()) { nodes::put_area(&mut target, x); }
                                        if matches!(k, Q::Sample) { s.requery.sent(a, g); }
                                        b.push((a, query(k, &id, &target, &tid), false));
                                        continue;
                                    }
                                    if gp(s, &mut b) { continue; }
                                    // a quarter still looks for nodes: they are where new hashes come from
                                    if rng.gen_range(0..4) > 0 && start_idle(s, &stats) { continue; }
                                    if s.good.is_empty() { break; }
                                    let a = s.good[rng.gen_range(0..s.good.len())];
                                    b.push((a, query(Q::FindNode, &id, &target, &tid), false));
                                }
                                b
                            };
                            let (v4, v6): (Vec<_>, Vec<_>) = batch.into_iter().partition(|x| x.0.is_ipv4());
                            for (sk, b) in [(Some(&sock), v4), (sock6.as_ref(), v6)] {
                                let Some(sk) = sk else { continue };
                                let ok = mmsg::send(sk, &b.iter().map(|x| (x.0, &x.1[..])).collect::<Vec<_>>());
                                let n = |f: &dyn Fn(bool) -> bool| ok.iter().zip(&b).filter(|(k, x)| **k && f(x.2)).count() as u64;
                                stats.sent.fetch_add(n(&|_| true), Relaxed);
                                stats.gp_sent.fetch_add(n(&|gp| gp), Relaxed);
                            }
                        }
                    });
                }

                // receiver
                // IPv6 receiver: its own task on this runtime, same state
                if let Some(s6) = sock6.clone() {
                    let (st, stats) = (st.clone(), stats.clone());
                    tokio::spawn(async move {
                        let mut rx = mmsg::Rx::new();
                        loop { if s6.readable().await.is_ok() { take_packets(&s6, &mut rx, &st, &stats, &id).await; } }
                    });
                }
                let mut rx = mmsg::Rx::new();
                let deadline = tokio::time::sleep(Duration::from_secs(duration));
                tokio::pin!(deadline);
                // systemctl stop/restart: leave the loop, so the queues are saved below
                let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).expect("SIGTERM handler");
                let mut int = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt()).expect("SIGINT handler");
                loop {
                    tokio::select! {
                        _ = &mut deadline => break,
                        _ = term.recv() => { eprintln!("SIGTERM: saving the queues"); break }
                        _ = int.recv() => { eprintln!("SIGINT: saving the queues"); break }
                        r = sock.readable() => if r.is_ok() { take_packets(&sock, &mut rx, &st, &stats, &id).await; }
                    }
                }
            });
        })
    };
    let _ = tokio::task::spawn_blocking(move || dht.join()).await;
    // no new metadata from here on: the log must stay as it is when the map is saved. Writes already begun finish first.
    { let mut s = st.lock().unwrap(); STOPPING.store(true, Relaxed); let _ = s.out.flush(); }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let _ = meta_out.lock().unwrap().flush();
    if let Some(w) = &push_w { let _ = w.lock().unwrap().flush(); }
    // taken before the map is saved: metadata written after this makes the sizes differ, so the next start reads the logs
    let tag = [flen(&out_path), flen(&meta_log), full_pass];
    {
        // persist the queues (memory part included) for the next run
        let mut s = st.lock().unwrap();
        // lookups and jobs cut short start over in the next run
        let cut: Vec<[u8; 20]> = s.lookups.keys().copied().collect();
        // a refresh cut short: a full lookup in the next run
        for ih in &cut { if s.lookups[ih].kind == Kind::Refresh || s.lookups[ih].relk { s.relk.push(ih.to_vec()); } }
        for ih in cut { if let Some(mut e) = ent(&s, &ih).filter(|e| e.st == S_LOOKUP) { let p = e.qp as usize; enqueue(&mut s, &mut e, &ih, p, None); put(&mut s, &ih, e); } }
        for Aside { ih, origin: o, .. } in std::mem::take(&mut s.aside) { if let Some(mut e) = ent(&s, &ih).filter(|e| e.st == S_LOOKUP) { let p = e.qp as usize; enqueue(&mut s, &mut e, &ih, p, o); put(&mut s, &ih, e); } }
        for (ih, o) in std::mem::take(&mut s.idle) { if let Some(mut e) = ent(&s, &ih).filter(|e| e.st == S_LOOKUP) { let p = e.qp as usize; enqueue(&mut s, &mut e, &ih, p, o); put(&mut s, &ih, e); } }
        { let mut q = metaq.lock().unwrap(); for (_, item) in running.lock().unwrap().drain() { q.push(30, item); } }
        s.lkq.save();
        for q in s.retry.iter_mut() { q.save(); }
        for q in s.refresh.iter_mut() { q.save(); }
        s.relk.save();
        let _ = s.live.flush();
    }
    let mq = { let mut q = metaq.lock().unwrap(); q.save(); q.len() };
    if let Err(e) = st.lock().unwrap().tr.save(&snap_path, &tag) { eprintln!("snapshot: {e}"); let _ = std::fs::remove_file(&snap_path); }
    let _ = meta_out.lock().unwrap().flush();
    let s = st.lock().unwrap();
    save_nodes(&s, &nodes_path);
    if let Err(e) = s.requery.save(&due_path) { eprintln!("{due_path}: {e}"); }
    if let Err(e) = s.seen.save(&seen_path) { eprintln!("{seen_path}: {e}"); }
    let el = t0.elapsed().as_secs_f64();
    let ih = stats.new_ih.load(Relaxed);
    let ok = stats.meta_ok.load(Relaxed);
    let g = |a: &AtomicU64| a.load(Relaxed);
    println!("{}", json!({"SUMMARY": {
        "secs": el.round(), "cpu_s": cpu_s(), "pps": pps, "near": near, "utp": ctx.utp_mode, "pex": ctx.pex, "hp": ctx.hp_sample, "mse": ctx.mse, "lk_queue": s.lkq.len(), "lk_queue_disk": s.lkq.disk_len(), "meta_queue": mq,
        "retry_queue": s.retry.iter().map(|q| q.len()).sum::<usize>(), "known_ih": s.tr.len(), "track_mb": s.tr.bytes() >> 20,
        "lk_bumped": g(&stats.lk_bumped), "lk_stale": g(&stats.lk_stale), "filtered": g(&stats.filtered), "retry_sched": g(&stats.retry_sched), "retry_run": g(&stats.retry_run), "retry_now": g(&stats.retry_now),
        "sent": g(&stats.sent), "resp_ratio": (g(&stats.resp) as f64 / g(&stats.sent).max(1) as f64 * 1000.0).round() / 1000.0,
        "nodes": s.seen.len(), "ids": s.ids.len(), "bep51_nodes": s.bep51.len(), "unique_ih": ih, "ih_per_s": (ih as f64 / el).round(),
        "gp_sent": g(&stats.gp_sent), "gp_resp": g(&stats.gp_resp),
        "lk": g(&stats.lk), "lk_peers": g(&stats.lk_peers), "lk_origin_vals": g(&stats.lk_origin_vals),
        "lk_peer_sum": g(&stats.lk_peer_sum), "lk_pk": g(&stats.lk_pk),
        "refresh_queue": s.refresh.iter().map(|q| q.len()).collect::<Vec<_>>(), "relookup_queue": s.relk.len(),
        "rf_sched": g(&stats.rf_sched), "rf_run": g(&stats.rf_run), "rf_alive": g(&stats.rf_alive), "rf_empty": g(&stats.rf_empty),
        "rf_relk": g(&stats.rf_relk), "rf_relk_dead": g(&stats.rf_relk_dead), "express": g(&stats.express),
        "meta_started": g(&stats.meta_started), "meta_ok": ok, "meta_per_s": (ok as f64 / el * 10.0).round() / 10.0,
        "meta_dropped": g(&stats.meta_dropped), "meta_all_dead": g(&stats.meta_all_dead), "mem_shed": g(&stats.mem_shed), "rss_mb": rss_mb(), "files": g(&stats.files), "peer": ctx.stats.json(),
        "ipv6": V6.load(Relaxed), "nodes6": g(&stats.nodes6), "resp6": g(&stats.resp6), "peers6": g(&stats.peers6),
        "ann_sent": g(&stats.ann_sent), "ann_ok": g(&stats.ann_ok), "ann_err": g(&stats.ann_err), "ann_rate": g(&stats.ann_rate), "in_rate_max": g(&stats.in_rate_max), "trap": trap.as_ref().map(|t| t.stats.json()),
        "utp_inbound": ctx.utp.as_ref().map(|u| u.stats.inbound.load(Relaxed)),
        "wt": ctx.wt.as_ref().map(|w| w.stats.json())}}));
}

#[cfg(test)]
mod mix_tests {
    #[test]
    fn interleaves() { assert_eq!(super::interleave(vec![vec![1, 1, 1, 1], vec![2, 2], vec![]]), [1, 2, 1, 1, 2, 1]); }

    use super::*;
    #[test]
    fn filler_prefers_the_better_yield() {
        let mut f = Filler::default();
        assert_eq!(f.disk(), 0.5);
        let mut t = [(0u64, 0u64); 2];
        let mut run = |f: &mut Filler, retry: u64, disk: u64| for _ in 0..60 { t[0].0 += 5000; t[0].1 += retry; t[1].0 += 5000; t[1].1 += disk; f.update(t); };
        run(&mut f, 25, 50);
        assert_eq!(f.disk(), 0.9);
        // and changes its mind when the disk queue gets to worse parts
        run(&mut f, 25, 5);
        assert_eq!(f.disk(), 0.1);
    }

    #[test]
    fn announces_stop_when_too_many_come() {
        assert_eq!(ann_next(0, 0.0, 20.0, 10, false), 2);
        assert_eq!(ann_next(10, 5.0, 20.0, 10, false), 10);
        assert_eq!(ann_next(10, 16.0, 20.0, 10, false), 10);
        let mut c = 10;
        for _ in 0..4 { c = ann_next(c, 21.0, 20.0, 10, false); }
        assert_eq!(c, 0);
        assert_eq!(ann_next(10, 0.0, 20.0, 10, true), 0);
    }

    #[test]
    fn announces_go_to_the_nearest_ipv6_nodes() {
        let n = |b: u8, s: &str| ([b; 20], s.parse::<SocketAddr>().unwrap());
        let resp = [n(9, "[2a00::1]:1"), n(1, "1.2.3.4:1"), n(3, "[2a00::2]:1"), n(2, "[2a00::3]:1"), n(1, "[2a00::4]:1")];
        // the nearest one gave no token
        let tok: Vec<_> = resp[..4].iter().map(|r| (r.1, vec![r.0[0]])).collect();
        let got: Vec<u8> = v6_nearest(&[0; 20], &tok, &resp).iter().map(|x| x.1[0]).collect();
        assert_eq!(got, [2, 3]);
        assert!(v6_nearest(&[0; 20], &tok[1..2], &resp).is_empty());
    }

    #[test]
    fn share_follows_the_fresh_hashes() {
        assert!(next_share(0.8, 0.4, 0, 0.65, 0.85) < 0.8);
        assert!(next_share(0.8, 0.0, 5000, 0.65, 0.85) > 0.8);
        assert_eq!(next_share(0.8, 0.05, 5000, 0.65, 0.85), 0.8);
        assert_eq!((next_share(0.65, 1.0, 0, 0.65, 0.85), next_share(0.85, 0.0, 9999, 0.65, 0.85)), (0.65, 0.85));
    }
}
