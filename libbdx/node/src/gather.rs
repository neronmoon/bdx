//! New torrents: finds them in the DHT, checks each with a live peer, hands them to those who keep them; counts peers and
//! forgets the dead.
use crate::place;
use crate::store::{pack, part_of, sum, unpack, Ih, Put, Store};
use anyhow::Result;
use bdx_index::bencode::B;
use bdx_index::addr::Nets;
use bdx_index::build::Tor;
use bdx_net::{global, proto, Dht, Id, Net, Peer, Refusal};
use rand::Rng;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

#[derive(Clone, Debug)]
pub struct Work {
    /// DHT packets a second; 0: no walks through the DHT.
    pub packets: f64,
    /// Between two connections to peers.
    pub dial: Duration,
    /// Each torrent is checked once in this time.
    pub week: Duration,
    /// Torrents from one address in an hour, over the whole circle.
    pub hourly: f64,
    /// The share of records from neighbours that is checked with a peer.
    pub doubt: f64,
    /// A DHT node is asked for samples again after this at the earliest.
    pub again: Duration,
    /// Trackers (host:port, UDP) that are asked before a torrent is taken for dead.
    pub trackers: Vec<String>,
    /// Trackers that show all they have (http://host:port): every hour a few nodes, by lot, read each of them.
    pub lists: Vec<String>,
    /// The hour of the lot.
    pub hour: Duration,
    /// Peers at home addresses are peers too; only for tests.
    pub local: bool,
}

impl Default for Work {
    fn default() -> Work {
        Work { packets: 10.0, dial: Duration::from_secs(1), week: Duration::from_secs(7 * 86400), hourly: 10.0, doubt: 0.05, again: Duration::from_secs(600), local: false, lists: vec![], hour: Duration::from_secs(3600),
            trackers: ["tracker.opentrackr.org:1337", "open.stealth.si:80", "tracker.torrent.eu.org:451", "exodus.desync.com:6969"].map(String::from).to_vec() }
    }
}

/// All nodes together send the DHT no more than this.
const TOGETHER: f64 = 20_000.0;
const QUEUE: usize = 5000;
/// Of these, at most so many wait for one neighbour.
const FROM_ONE: usize = 200;
const WORKERS: usize = 8;
const POOL: usize = 20_000;
/// Holders that count the peers of a torrent.
const COUNT: usize = 5;
const DAY: Duration = Duration::from_secs(86400);
/// Checks in vain before a torrent is taken for dead, however long they took.
const VAIN: u8 = 4;

#[derive(Clone, Debug)]
enum Why {
    /// We keep its part.
    Ours,
    /// The same, but someone else brought it.
    Offered(Id),
    /// Others keep it.
    Theirs,
    /// Is our record of it true? Who gave it.
    Doubt(Option<Id>),
    /// We have counted no peers, but someone says that these have it.
    Alive(Id),
}

/// Who named a torrent, and so may know its peers.
#[derive(Clone, Debug)]
enum From { Nobody, Node(SocketAddr), Tracker(Arc<str>) }

struct Job { ih: Ih, why: Why, node: From, peers: Vec<SocketAddr> }
/// Nodes that read one tracker in one hour, and how much of what they find there each takes up.
const READERS: f64 = 3.0;
const TAKE: usize = 1000;

type Short = [u8; 8];
fn short(ih: &Ih) -> Short { ih[..8].try_into().unwrap() }

/// In units of the week, so that a test may have a short one.
#[derive(Default)]
struct Dead {
    /// Since when, how many weeks in vain, the last of them.
    vain: HashMap<Short, (f64, u8, u32)>,
    graves: HashMap<Short, f64>,
}

#[derive(Default)]
struct Count { week: u32, said: Vec<(Id, u32)> }

pub struct Gather {
    net: Arc<Net>, store: Arc<Store>, dht: Arc<Dht>, pub work: Work, file: PathBuf,
    /// DHT nodes by id, and when they may be asked for samples again.
    pool: Mutex<BTreeMap<Ih, (SocketAddr, Instant)>>,
    jobs: Mutex<VecDeque<Job>>,
    /// Waiting or being worked on.
    busy: Mutex<HashMap<Ih, Option<Id>>>,
    ready: tokio::sync::Notify,
    /// Found in vain: when to try again, how many times it was.
    tried: Mutex<HashMap<Short, (Instant, u32)>>,
    /// Torrents whose only source is this address.
    single: Mutex<HashMap<[u8; 9], Vec<Instant>>>,
    /// Who gave torrents that must not be shown.
    nets: Mutex<Nets>,
    /// Looked for on behalf of holders, and when.
    looked: Mutex<HashMap<Short, Instant>>,
    /// Trackers and the hour when we read them last.
    read: Mutex<HashMap<String, u64>>,
    turn: tokio::sync::Mutex<()>,
    dead: Mutex<Dead>,
    counts: Mutex<HashMap<Ih, Count>>,
    done: Mutex<(u32, HashSet<Short>)>,
    /// Found by ourselves, taken from others' words, refused, forged, removed as dead.
    pub found: AtomicU64, pub given: AtomicU64, pub forged: AtomicU64, pub buried: AtomicU64, /// peers that we found for others
    pub helped: AtomicU64, pub seen: AtomicU64,
    /// DHT packets in 1000 seconds: may change while we work.
    pub rate: AtomicU64, rest: Arc<AtomicBool>,
    stop: AtomicBool,
}

fn address(ip: IpAddr) -> [u8; 9] {
    let mut o = [0; 9];
    match ip { IpAddr::V4(i) => o[..4].copy_from_slice(&i.octets()), IpAddr::V6(i) => { o[0..8].copy_from_slice(&i.octets()[..8]); o[8] = 6; } }
    o
}

fn hash(parts: &[&[u8]]) -> u64 { let mut h = Sha256::new(); for p in parts { h.update(p); } u64::from_be_bytes(h.finalize()[..8].try_into().unwrap()) }

impl Gather {
    pub fn start(net: Arc<Net>, store: Arc<Store>, dht: Arc<Dht>, work: Work, file: PathBuf, rest: Arc<AtomicBool>) -> Arc<Gather> {
        let g = Arc::new(Gather { rate: AtomicU64::new((work.packets * 1000.0) as u64), rest, net, store, dht, work, file, pool: Default::default(), jobs: Default::default(), busy: Default::default(), ready: Default::default(), tried: Default::default(), single: Default::default(), nets: Default::default(), turn: Default::default(), read: Default::default(), looked: Default::default(),
            dead: Default::default(), counts: Default::default(), done: Default::default(), found: Default::default(), given: Default::default(), forged: Default::default(), buried: Default::default(), helped: Default::default(), seen: Default::default(), stop: Default::default() });
        g.load();
        macro_rules! forever { ($wait:expr, |$g:ident| $body:expr) => {{
            let (w, wait) = (Arc::downgrade(&g), $wait);
            tokio::spawn(async move { loop {
                { let Some($g) = w.upgrade() else { return }; if $g.stop.load(Relaxed) { return; } $body; }
                tokio::time::sleep(wait).await;
            } });
        }} }
        forever!(Duration::from_millis(20), |g| if g.packets() > 0.0 { g.walk().await } else { tokio::time::sleep(Duration::from_millis(500)).await });
        for _ in 0..WORKERS { forever!(Duration::ZERO, |g| {
            let next = g.jobs.lock().unwrap().pop_front();
            match next {
                Some(j) => { let ih = j.ih; let _ = g.job(j).await; g.busy.lock().unwrap().remove(&ih); }
                None => { let _ = tokio::time::timeout(Duration::from_secs(1), g.ready.notified()).await; }
            }
        }); }
        if !g.work.lists.is_empty() { forever!(g.work.hour / 20, |g| if !g.rest.load(Relaxed) { g.lists().await }); }
        forever!((g.work.week / 5000).min(Duration::from_secs(60)), |g| if g.packets() > 0.0 { g.count().await });
        forever!((g.work.week / 10_000).min(Duration::from_secs(60)), |g| if g.packets() > 0.0 && g.store.seg().len == 0 { g.help().await });
        forever!((g.work.week / 2000).min(Duration::from_secs(300)), |g| { let g = g.clone(); let _ = tokio::task::spawn_blocking(move || g.settle()).await; });
        g
    }

    pub fn stop(&self) { self.stop.store(true, Relaxed); self.save(); }
    pub fn waiting(&self) -> usize { self.jobs.lock().unwrap().len() }

    fn now(&self) -> f64 { SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map_or(0.0, |d| d.as_secs_f64()) / self.work.week.as_secs_f64() }

    fn save(&self) {
        let d = self.dead.lock().unwrap();
        let v: Vec<u8> = d.vain.iter().flat_map(|(k, v)| k.iter().copied().chain(v.0.to_le_bytes()).chain([v.1]).chain(v.2.to_le_bytes())).collect();
        let g: Vec<u8> = d.graves.iter().flat_map(|(k, t)| k.iter().copied().chain(t.to_le_bytes())).collect();
        drop(d);
        let t = self.file.with_extension("new");
        if std::fs::write(&t, B::dict([("graves", B::Bytes(g)), ("vain", B::Bytes(v))]).encode()).is_ok() { let _ = std::fs::rename(t, &self.file); }
    }

    fn load(&self) {
        let Some(b) = std::fs::read(&self.file).ok().and_then(|b| B::decode(&b).ok()) else { return };
        let mut d = self.dead.lock().unwrap();
        let f = |c: &[u8]| f64::from_le_bytes(c.try_into().unwrap());
        for c in b.get("vain").and_then(|v| v.bytes()).unwrap_or(&[]).chunks_exact(21) { d.vain.insert(c[..8].try_into().unwrap(), (f(&c[8..16]), c[16], u32::from_le_bytes(c[17..].try_into().unwrap()))); }
        for c in b.get("graves").and_then(|v| v.bytes()).unwrap_or(&[]).chunks_exact(16) { d.graves.insert(c[..8].try_into().unwrap(), f(&c[8..])); }
    }

    pub fn is_buried(&self, ih: &Ih) -> bool { self.dead.lock().unwrap().graves.contains_key(&short(ih)) }
    fn allowed(&self, a: &SocketAddr) -> bool { a.port() > 0 && (self.work.local || global(a.ip())) }
    fn holders(&self, part: u16) -> Vec<Arc<Peer>> { self.net.peers().into_iter().filter(|p| p.card().seg.has(part)).collect() }

    fn push(&self, j: Job, first: bool) -> bool {
        {
            let mut b = self.busy.lock().unwrap();
            if b.contains_key(&j.ih) { return true; }
            let who = match j.why { Why::Offered(p) | Why::Doubt(Some(p)) | Why::Alive(p) => Some(p), _ => None };
            if b.len() >= QUEUE || who.is_some() && b.values().filter(|x| **x == who).count() >= FROM_ONE { return false; }
            b.insert(j.ih, who);
        }
        let mut q = self.jobs.lock().unwrap();
        if first { q.push_front(j) } else { q.push_back(j) }
        drop(q);
        self.ready.notify_one();
        true
    }

    /// A torrent that the user has met: a magnet link, a file.
    pub fn add(&self, ih: Ih, peers: Vec<SocketAddr>) { let why = if self.store.seg().has(part_of(&ih)) { Why::Ours } else { Why::Theirs }; if self.store.has(&ih).is_none() { self.tried.lock().unwrap().remove(&short(&ih)); self.push(Job { ih, why, node: From::Nobody, peers }, true); } }

    /// Not more often than the user allows, whatever the packets were sent for.
    fn packets(&self) -> f64 { if self.rest.load(Relaxed) { 0.0 } else { self.rate.load(Relaxed) as f64 / 1000.0 } }

    /// Nodes in the network: ten copies of everything, and what a neighbour keeps on average.
    fn nodes(&self) -> f64 {
        let kept: Vec<f64> = self.net.peers().iter().map(|p| p.card().seg.len as f64).filter(|l| *l > 0.0).collect();
        if kept.is_empty() { 1.0 } else { 10.0 * 65536.0 * kept.len() as f64 / kept.iter().sum::<f64>() }
    }

    /// Trackers that fell to us this hour.
    async fn lists(self: &Arc<Self>) {
        let hour = (SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map_or(0.0, |d| d.as_secs_f64()) / self.work.hour.as_secs_f64()) as u64;
        // a small network is not to be known by ten copies: never fewer than the neighbours that we see
        let share = READERS / self.nodes().max(self.net.peers().len() as f64 + 1.0);
        for t in &self.work.lists {
            if self.stop.load(Relaxed) || hash(&[&self.net.id, &hour.to_be_bytes(), t.as_bytes()]) as f64 / u64::MAX as f64 > share { continue; }
            { let mut r = self.read.lock().unwrap(); if r.get(t) == Some(&hour) { continue; } r.insert(t.clone(), hour); }
            // some of the list at random: other readers take others
            let (mut some, mut n): (Vec<Ih>, usize) = (vec![], 0);
            let new = |ih: &Ih| self.store.has(ih).is_none() && self.tried.lock().unwrap().get(&short(ih)).is_none_or(|t| t.0 <= Instant::now());
            let _ = crate::tracker::list(self.net.way(), t, Duration::from_secs(120), |ih| {
                if !new(&ih) { return; }
                n += 1;
                if some.len() < TAKE { some.push(ih); } else { let i = rand::thread_rng().gen_range(0..n); if i < TAKE { some[i] = ih; } }
            }).await;
            self.met(some, From::Tracker(t.as_str().into())).await;
        }
    }

    async fn pace(&self, before: u64) {
        let nodes = self.nodes();
        let rate = self.packets().min(TOGETHER / nodes).max(0.1);
        let sent = self.dht.sent.load(Relaxed).saturating_sub(before);
        tokio::time::sleep(Duration::from_secs_f64((sent as f64 / rate).min(600.0))).await;
    }

    /// Asks one DHT node of our area what torrents it knows of.
    async fn walk(self: &Arc<Self>) {
        let before = self.dht.sent.load(Relaxed);
        let seg = self.store.seg();
        // holders of the same area share it, anew every hour
        let (from, len) = if seg.len == 0 { (0, 65536) } else {
            let c = (self.holders(seg.from.wrapping_add((seg.len / 2) as u16)).len() as u32 + 1).min(seg.len);
            let hour = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map_or(0, |d| d.as_secs() / 3600);
            let i = (hash(&[&self.net.id, &hour.to_be_bytes()]) % c as u64) as u32;
            (seg.from.wrapping_add((seg.len * i / c) as u16), (seg.len / c).max(1))
        };
        let mut target: Ih = rand::random();
        target[..2].copy_from_slice(&from.wrapping_add(rand::thread_rng().gen_range(0..len) as u16).to_be_bytes());
        let now = Instant::now();
        let free = |p: &BTreeMap<Ih, (SocketAddr, Instant)>| p.range(target..).chain(p.range(..target)).take(200).filter(|x| x.1 .1 <= now && (part_of(x.0).wrapping_sub(from) as u32) < len.max(64)).map(|x| (*x.0, x.1 .0)).next();
        let mut next = free(&self.pool.lock().unwrap());
        if next.is_none() {
            let v = self.dht.near(target, Duration::from_secs(5)).await;
            next = { let mut p = self.pool.lock().unwrap(); for (id, a) in v { p.entry(id).or_insert((a, now)); } p.range(target..).chain(p.range(..target)).take(200).find(|x| x.1 .1 <= now).map(|x| (*x.0, x.1 .0)) };
        }
        let Some((id, node)) = next else { return self.pace(before.saturating_sub(5)).await };
        let r = self.dht.samples(node, target).await;
        {
            let mut p = self.pool.lock().unwrap();
            match &r {
                Some(s) => {
                    p.insert(id, (node, Instant::now() + s.interval.max(self.work.again)));
                    for (id, a) in &s.nodes { if self.allowed(a) { p.entry(*id).or_insert((*a, now)); } }
                    // too many: those of other areas go first
                    if p.len() > POOL { let mut far: Vec<Ih> = p.keys().copied().collect(); far.sort_by_key(|k| std::cmp::Reverse(part_of(k).wrapping_sub(from))); for k in &far[..POOL / 4] { p.remove(k); } }
                }
                None => { p.remove(&id); }
            }
        }
        if let Some(s) = r { self.met(s.hashes, From::Node(node)).await; }
        self.pace(before).await;
    }

    /// Hashes that a DHT node has: which are new?
    async fn met(self: &Arc<Self>, hashes: Vec<Ih>, node: From) {
        self.seen.fetch_add(hashes.len() as u64, Relaxed);
        let seg = self.store.seg();
        let mut far: HashMap<Id, (Arc<Peer>, Vec<Ih>)> = HashMap::new();
        for ih in hashes {
            if self.tried.lock().unwrap().get(&short(&ih)).is_some_and(|t| t.0 > Instant::now()) || self.busy.lock().unwrap().contains_key(&ih) { continue; }
            if seg.has(part_of(&ih)) { if self.store.has(&ih).is_none() { self.push(Job { ih, why: Why::Ours, node: node.clone(), peers: vec![] }, false); } continue; }
            let h = self.holders(part_of(&ih));
            if !h.is_empty() { let p = h[rand::thread_rng().gen_range(0..h.len())].clone(); far.entry(p.id).or_insert_with(|| (p, vec![])).1.push(ih); }
        }
        for (p, v) in far.into_values() {
            let Ok(r) = p.ask("have", B::dict([("ih", B::Bytes(v.concat()))]), Duration::from_secs(5)).await else { continue };
            for (ih, has) in v.iter().zip(r.get("have").and_then(|h| h.bytes()).unwrap_or(&[])) { if *has == 0 { self.push(Job { ih: *ih, why: Why::Theirs, node: node.clone(), peers: vec![] }, false); } else { self.later(ih, DAY); } }
        }
    }

    /// Do not touch it for so long, twice longer each time.
    fn later(&self, ih: &Ih, long: Duration) {
        let mut t = self.tried.lock().unwrap();
        if t.len() > 200_000 { let now = Instant::now(); t.retain(|_, x| x.0 > now); if t.len() > 200_000 { t.clear(); } }
        let n = t.get(&short(ih)).map_or(0, |x| x.1);
        t.insert(short(ih), (Instant::now() + long * (1 << n.min(5)), n + 1));
    }

    /// The description from the first peer that gives it.
    async fn fetch(&self, ih: Ih, peers: &[SocketAddr]) -> Option<(SocketAddr, Vec<u8>)> {
        let mut run = tokio::task::JoinSet::new();
        for a in peers.iter().filter(|a| self.allowed(a)).take(8).copied() {
            { let _t = self.turn.lock().await; tokio::time::sleep(self.work.dial).await; }
            let w = self.net.way().clone();
            run.spawn(async move { crate::meta::fetch(&w, ih, a, Duration::from_secs(20)).await.ok().filter(|i| sha1::Sha1::digest(i)[..] == ih || Sha256::digest(i)[..20] == ih).map(|i| (a, i)) });
            while let Some(r) = run.try_join_next() { if let Ok(Some(i)) = r { return Some(i); } }
        }
        while let Some(r) = run.join_next().await { if let Ok(Some(i)) = r { return Some(i); } }
        None
    }

    /// Which text a torrent names as its own, as its peers have it; None: nobody shares it now.
    pub async fn says(&self, ih: Ih) -> Option<Option<[u8; 32]>> {
        let peers = self.dht.find(ih, false, Duration::from_secs(8)).await;
        let (_, info) = self.fetch(ih, &peers).await?;
        Some(B::loose(&info).ok().and_then(|i| i.get("bdx")?.get("d")?.bytes()?.try_into().ok()))
    }

    async fn job(self: &Arc<Self>, j: Job) -> Result<()> {
        let (ih, part) = (j.ih, part_of(&j.ih));
        if let Why::Alive(_) = j.why { self.revive(ih, &j.peers).await; return Ok(()); }
        let doubt = matches!(j.why, Why::Doubt(_));
        if !doubt && self.store.has(&ih).is_some() { return Ok(()); }
        let mut peers = j.peers;
        // the node that named it often knows its peers
        if peers.is_empty() { match &j.node { From::Node(n) => peers = self.dht.peers_at(*n, ih).await, From::Tracker(t) => peers = crate::tracker::peers(self.net.way(), t, ih).await.unwrap_or_default(), From::Nobody => {} } }
        let mut all = false;
        if peers.is_empty() { peers = self.dht.find(ih, false, Duration::from_secs(8)).await; all = true; }
        peers.retain(|a| self.allowed(a));
        if peers.is_empty() { self.later(&ih, Duration::from_secs(3600)); return Ok(()); }
        if matches!(j.why, Why::Theirs) {
            let mut nets = HashSet::new();
            let b = B::dict([("ih", B::str(ih)), ("peers", B::List(peers.iter().take(8).map(|a| proto::put_addr(*a)).collect()))]);
            let mut h = self.holders(part);
            rand::seq::SliceRandom::shuffle(&mut h[..], &mut rand::thread_rng());
            h.sort_by_key(|p| !nets.insert(place::subnet(p.addr().ip())));
            for p in h.into_iter().take(3) { let _ = p.ask("offer", b.clone(), Duration::from_secs(5)).await; }
            self.given.fetch_add(1, Relaxed);
            self.later(&ih, DAY);
            return Ok(());
        }
        let mut info = self.fetch(ih, &peers).await;
        if info.is_none() && !all {
            let had: HashSet<SocketAddr> = peers.drain(..).collect();
            let more: Vec<SocketAddr> = self.dht.find(ih, false, Duration::from_secs(8)).await.into_iter().filter(|a| self.allowed(a)).collect();
            all = true;
            info = self.fetch(ih, &more.iter().filter(|a| !had.contains(a)).copied().collect::<Vec<_>>()).await;
            peers = more;
            peers.extend(had.into_iter().filter(|a| !peers.contains(a)).collect::<Vec<_>>());
        }
        let Some((from, info)) = info else { self.later(&ih, Duration::from_secs(3600)); return Ok(()) };
        let time = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH)?.as_secs();
        let t = match Tor::info(&info, ih, peers.len() as u32, time) {
            Ok(t) if self.keep(from, false) => t,
            // nothing to keep, or it must not be kept
            r => {
                if r.is_err_and(|e| e.is::<bdx_index::build::Refused>()) { self.keep(from, true); }
                if doubt && self.store.has(&ih).is_some() { self.store.remove(&[ih])?; } self.later(&ih, DAY * 7); return Ok(()); }
        };
        if let Why::Doubt(from) = j.why {
            match self.store.has(&ih) {
                Some(s) if s == sum(&t) => {}
                Some(_) => {
                    self.forged.fetch_add(1, Relaxed);
                    if let Some(p) = from { self.net.ban(p, DAY); }
                    self.store.replace(t)?;
                }
                None => {}
            }
            return Ok(());
        }
        if peers.iter().map(|a| address(a.ip())).collect::<HashSet<_>>().len() == 1 {
            if !all { for a in self.dht.find(ih, false, Duration::from_secs(8)).await { if self.allowed(&a) && !peers.contains(&a) { peers.push(a); } } }
            let ips: HashSet<[u8; 9]> = peers.iter().map(|a| address(a.ip())).collect();
            if ips.len() == 1 && !self.quota(ips.into_iter().next().unwrap()) { self.later(&ih, DAY); return Ok(()); }
        }
        // a live peer has just given it
        { let mut d = self.dead.lock().unwrap(); d.graves.remove(&short(&ih)); d.vain.remove(&short(&ih)); }
        let doc = pack(&t);
        if self.store.put(t)? == Put::New {
            self.found.fetch_add(1, Relaxed);
            let b = B::dict([("docs", B::List(vec![doc]))]);
            for p in self.holders(part) { let b = b.clone(); tokio::spawn(async move { let _ = p.ask("record", b, Duration::from_secs(10)).await; }); }
        }
        Ok(())
    }

    /// Counts a torrent that this peer gave us; false: its network mostly has what must not be shown.
    fn keep(&self, from: SocketAddr, refused: bool) -> bool {
        let SocketAddr::V4(a) = from else { return !refused };
        let (a, mut n) = (bdx_index::addr::pack([a]), self.nets.lock().unwrap());
        n.count(&a, refused);
        !n.refuse(&a)
    }

    /// One more torrent that only this address has: our share of what the whole circle allows it.
    fn quota(&self, a: [u8; 9]) -> bool {
        let most = (self.work.hourly * 168.0 * self.store.seg().len as f64 / 65536.0).max(1.0) as usize;
        let mut s = self.single.lock().unwrap();
        if s.len() > 50_000 { s.retain(|_, v| v.last().is_some_and(|t| t.elapsed() < self.work.week)); }
        let v = s.entry(a).or_default();
        v.retain(|t| t.elapsed() < self.work.week);
        let ok = v.len() < most;
        if ok { v.push(Instant::now()); }
        ok
    }

    /// A record from a neighbour is about to be kept. false: not this one.
    pub fn trust(&self, from: Id, ih: &Ih) -> bool {
        if self.net.is_banned(&from) { return false; }
        // it was dead; only a live peer brings it back
        if self.is_buried(ih) { if !self.tried.lock().unwrap().get(&short(ih)).is_some_and(|t| t.0 > Instant::now()) { self.push(Job { ih: *ih, why: Why::Ours, node: From::Nobody, peers: vec![] }, false); } return false; }
        true
    }

    /// The record has been kept: some are looked at closer.
    pub fn doubt(&self, from: Option<Id>, ih: &Ih) { if from.is_none() || rand::thread_rng().gen_bool(self.work.doubt) { self.push(Job { ih: *ih, why: Why::Doubt(from), node: From::Nobody, peers: vec![] }, false); } }

    pub async fn answer(self: &Arc<Self>, p: &Arc<Peer>, q: &str, b: &B) -> Result<B, Refusal> {
        let mine = |ih: &Ih| if self.store.seg().has(part_of(ih)) { Ok(()) } else { Err(Refusal::NotMine) };
        match q {
            "offer" => {
                let ih: Ih = b.get("ih").and_then(|i| i.bytes()).and_then(|i| i.try_into().ok()).ok_or(Refusal::Bad("no ih".into()))?;
                mine(&ih)?;
                let r = |s: &str| Ok(B::dict([("r", B::str(s))]));
                if self.store.has(&ih).is_some() { return r("taken"); }
                let peers: Vec<SocketAddr> = proto::addrs(b.get("peers")).into_iter().filter(|a| self.allowed(a)).collect();
                if peers.is_empty() { return r("refused"); }
                r(if self.push(Job { ih, why: Why::Offered(p.id), node: From::Nobody, peers }, false) { "taken" } else { "later" })
            }
            "record" => {
                let l = b.get("docs").and_then(|d| d.list()).filter(|l| l.len() <= 100).ok_or(Refusal::Bad("no docs".into()))?.to_vec();
                if self.busy.lock().unwrap().len() >= QUEUE { return Err(Refusal::Busy); }
                let (g, from) = (self.clone(), p.id);
                tokio::task::spawn_blocking(move || for d in &l {
                    let Ok(t) = unpack(d) else { return };
                    let ih = t.ih;
                    if !g.store.seg().has(part_of(&ih)) || !g.trust(from, &ih) { continue; }
                    match g.store.put(t) { Ok(Put::New) => g.doubt(Some(from), &ih), Ok(Put::Differs) => g.doubt(None, &ih), _ => {} }
                }).await.map_err(|_| Refusal::Busy)?;
                Ok(B::dict([]))
            }
            // for those who keep nothing and want to be of use
            "check" => Ok(B::dict([("ih", B::Bytes(self.dying(b.get("n").and_then(|n| n.int()).unwrap_or(0).clamp(0, 50) as usize).concat()))])),
            // a peer of one that we take for dying: we ask that peer ourselves
            "checked" if b.get("ih").is_some() => {
                let ih: Ih = b.get("ih").and_then(|i| i.bytes()).and_then(|i| i.try_into().ok()).ok_or(Refusal::Bad("no ih".into()))?;
                mine(&ih)?;
                let peers: Vec<SocketAddr> = proto::addrs(b.get("peers")).into_iter().filter(|a| self.allowed(a)).take(3).collect();
                if !peers.is_empty() && self.store.has(&ih).is_some() && self.dead.lock().unwrap().vain.contains_key(&short(&ih)) { self.push(Job { ih, why: Why::Alive(p.id), node: From::Nobody, peers }, false); }
                Ok(B::dict([]))
            }
            "checked" => {
                let v = b.get("counts").and_then(|c| c.bytes()).filter(|c| c.len() % 24 == 0 && c.len() <= 24 * 1000).ok_or(Refusal::Bad("no counts".into()))?;
                for c in v.chunks_exact(24) {
                    let ih: Ih = c[..20].try_into().unwrap();
                    // the word of one who keeps it as well
                    if self.store.has(&ih).is_some() && p.card().seg.has(part_of(&ih)) { self.said(ih, p.id, u32::from_le_bytes(c[20..].try_into().unwrap())); }
                }
                Ok(B::dict([]))
            }
            _ => Err(Refusal::Bad(format!("no such request: {q}"))),
        }
    }

    /// Torrents that seem to be dying here: someone else may see peers that we do not.
    fn dying(&self, n: usize) -> Vec<Ih> {
        let mut k: Vec<Short> = { let d = self.dead.lock().unwrap(); rand::seq::IteratorRandom::choose_multiple(d.vain.keys().copied(), &mut rand::thread_rng(), n) };
        k.sort_unstable();
        k.iter().filter_map(|k| self.store.list(u16::from_be_bytes([k[0], k[1]])).into_iter().map(|x| x.0).find(|ih| short(ih) == *k)).collect()
    }

    /// Keeps nothing itself, so it looks for peers of what holders are about to remove.
    /// That it found none is of no use to them: anyone could say so.
    async fn help(self: &Arc<Self>) {
        let p = { let h: Vec<Arc<Peer>> = self.net.peers().into_iter().filter(|p| p.card().seg.len > 0).collect(); if h.is_empty() { return; } h[rand::thread_rng().gen_range(0..h.len())].clone() };
        let Ok(r) = p.ask("check", B::dict([("n", B::Int(20))]), Duration::from_secs(5)).await else { return };
        for ih in r.get("ih").and_then(|i| i.bytes()).unwrap_or(&[]).chunks_exact(20).take(20) {
            if self.stop.load(Relaxed) || self.packets() == 0.0 { return; }
            let ih: Ih = ih.try_into().unwrap();
            // once a week is as often as they count
            {
                let mut l = self.looked.lock().unwrap();
                if l.len() > 100_000 { l.retain(|_, t| t.elapsed() < self.work.week / 2); }
                if l.get(&short(&ih)).is_some_and(|t| t.elapsed() < self.work.week / 2) { continue; }
                l.insert(short(&ih), Instant::now());
            }
            let before = self.dht.sent.load(Relaxed);
            let peers = self.dht.find(ih, false, Duration::from_secs(8)).await;
            if let Some((a, _)) = self.fetch(ih, &peers).await {
                let b = B::dict([("ih", B::str(ih)), ("peers", B::List(vec![proto::put_addr(a)]))]);
                let mut h = self.holders(part_of(&ih));
                rand::seq::SliceRandom::shuffle(&mut h[..], &mut rand::thread_rng());
                // one could keep it to itself
                for p in h.into_iter().take(3) { let _ = p.ask("checked", b.clone(), Duration::from_secs(5)).await; }
                self.helped.fetch_add(1, Relaxed);
            }
            self.pace(before).await;
        }
    }

    /// We have to see that peer ourselves; then the other holders hear it from us.
    async fn revive(&self, ih: Ih, peers: &[SocketAddr]) {
        if self.fetch(ih, peers).await.is_none() { return; }
        self.dead.lock().unwrap().vain.remove(&short(&ih));
        self.said(ih, self.net.id, 1);
        let b = B::dict([("counts", B::Bytes([&ih[..], &1u32.to_le_bytes()].concat()))]);
        for p in self.holders(part_of(&ih)) { let _ = p.ask("checked", b.clone(), Duration::from_secs(3)).await; }
    }

    fn said(&self, ih: Ih, who: Id, n: u32) {
        let week = self.now() as u32;
        let mut c = self.counts.lock().unwrap();
        let c = c.entry(ih).or_default();
        // of the last week and not settled yet: settle() is about to take it
        if c.week != week && !c.said.is_empty() { return; }
        c.week = week;
        // it has found a peer after all
        if let Some(s) = c.said.iter_mut().find(|s| s.0 == who) { s.1 = s.1.max(n.min(10_000_000)); return; }
        if c.said.len() < COUNT * 2 && !c.said.iter().any(|s| s.0 == who) { c.said.push((who, n.min(10_000_000))); }
    }

    /// Is it our lot to count the peers of this one?
    fn chosen(&self, ih: &Ih, week: u32, holders: &[Arc<Peer>]) -> bool {
        let lot = |id: &Id| hash(&[id, ih, &week.to_be_bytes()]);
        let me = lot(&self.net.id);
        let mut nets = HashSet::new();
        holders.iter().filter(|p| lot(&p.id) < me && (self.work.local || nets.insert(place::subnet(p.addr().ip())))).count() < COUNT
    }

    /// Counts the peers of those whose time has come.
    async fn count(self: &Arc<Self>) {
        let now = self.now();
        let (week, part_of_week) = (now as u32, now.fract());
        { let mut d = self.done.lock().unwrap(); if d.0 != week { *d = (week, HashSet::new()); } }
        let seg = self.store.seg();
        let mut run = tokio::task::JoinSet::new();
        for i in 0..seg.len {
            let part = seg.from.wrapping_add(i as u16);
            // the whole circle takes long to look through: only parts with something to do
            let v: Vec<Ih> = { let d = self.done.lock().unwrap(); self.store.list(part).into_iter().map(|x| x.0).filter(|ih| !d.1.contains(&short(ih)) && hash(&[ih]) as f64 / u64::MAX as f64 <= part_of_week).collect() };
            if v.is_empty() { if i % 256 == 255 { tokio::task::yield_now().await; } continue; }
            let holders = self.holders(part);
            for ih in v {
                self.done.lock().unwrap().1.insert(short(&ih));
                if !self.chosen(&ih, week, &holders) { continue; }
                while run.len() >= WORKERS { run.join_next().await; }
                if self.stop.load(Relaxed) { return; }
                let (g, holders) = (self.clone(), holders.clone());
                let before = self.dht.sent.load(Relaxed);
                run.spawn(async move {
                    // without the network everything looks dead
                    let Some(n) = g.dht.count(ih, Duration::from_secs(8)).await else { return };
                    let mut n = n as u32;
                    if n == 0 {
                        if !g.work.trackers.is_empty() { n = crate::meta::scrape(g.net.way(), &g.work.trackers, ih).await.unwrap_or(0); }
                    }
                    g.said(ih, g.net.id, n);
                    let b = B::dict([("counts", B::Bytes([&ih[..], &n.to_le_bytes()].concat()))]);
                    for p in holders { let _ = tokio::time::timeout(Duration::from_secs(3), p.ask("checked", b.clone(), Duration::from_secs(3))).await; }
                });
                self.pace(before).await;
            }
        }
        while run.join_next().await.is_some() {}
    }

    /// Makes numbers out of what was said, and buries those that have had no peers for a month.
    fn settle(&self) {
        let now = self.now();
        let mut ready: Vec<(Ih, Vec<u32>, u32)> = vec![];
        self.counts.lock().unwrap().retain(|ih, c| {
            // all said, or the week is over
            if c.said.len() < COUNT && c.week == now as u32 { return true; }
            ready.push((*ih, c.said.iter().map(|s| s.1).collect(), c.week));
            false
        });
        let (mut peers, mut gone) = (vec![], vec![]);
        {
            let mut d = self.dead.lock().unwrap();
            for (ih, mut v, week) in ready {
                v.sort_unstable();
                if v.is_empty() { continue; }
                peers.push((ih, v[v.len() / 2]));
                // one live peer is enough
                if *v.last().unwrap() > 0 { d.vain.remove(&short(&ih)); continue; }
                let e = d.vain.entry(short(&ih)).or_insert((now, 0, u32::MAX));
                if e.2 != week { e.1 = e.1.saturating_add(1); e.2 = week; }
                if e.1 >= VAIN && now - e.0 >= 30.0 / 7.0 { gone.push(ih); }
            }
            for ih in &gone { d.vain.remove(&short(ih)); d.graves.insert(short(ih), now); }
            // three months
            d.graves.retain(|_, t| now - *t < 13.0);
        }
        let _ = self.store.set_peers(&peers);
        if !gone.is_empty() && self.store.remove(&gone).is_ok() { self.buried.fetch_add(gone.len() as u64, Relaxed); }
        self.save();
    }
}
