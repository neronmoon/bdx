//! Which DHT node to ask for hashes next (BEP 51). A node shows ~20 of the hashes it holds and a new selection once its
//! interval is over. Most of what comes back is known already, so nodes are grouped by how many untried hashes they
//! showed last time, and the group (or the queue of nodes never asked) that brings the most per packet goes first.
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap, VecDeque};
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::sync::LazyLock;
use std::time::{Duration, Instant};

/// groups by untried hashes in the last answer: 0, 1-2, 3-5, 6 and more; the last one: never asked
pub const GROUPS: usize = 5;
pub const NEW: usize = GROUPS - 1;
pub const NAMES: [&str; GROUPS] = ["0", "1-2", "3-5", "6+", "new"];
/// nodes kept for another visit in each group, IPv4 (12 bytes each) and IPv6 (24): nearly all ask for 6 hours of rest,
/// and ~1500 nodes answer a second
const CAP4: usize = 1_000_000;
const CAP6: usize = 150_000;
/// this part of the picks goes to a random group, to keep measuring all of them
const EXPLORE: f64 = 0.05;
/// a group's yield counts from this many packets on
const MIN_SENT: f64 = 300.0;

/// bytes of one saved node
const REC: usize = 1 + 8 + 16 + 2;

fn unix() -> u64 { std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs()) }

/// Nodes by the time they may be asked again, in seconds since the first use.
#[derive(Default)]
struct Due { v4: BinaryHeap<Reverse<(u32, [u8; 6])>>, v6: BinaryHeap<Reverse<(u32, [u8; 18])>> }

impl Due {
    fn push(&mut self, t: u32, a: SocketAddr) -> bool {
        let p = a.port().to_be_bytes();
        match a.ip() {
            IpAddr::V4(x) => { let o = x.octets(); let ok = self.v4.len() < CAP4; if ok { self.v4.push(Reverse((t, [o[0], o[1], o[2], o[3], p[0], p[1]]))); } ok }
            IpAddr::V6(x) => { let mut b = [0; 18]; b[..16].copy_from_slice(&x.octets()); b[16..].copy_from_slice(&p); let ok = self.v6.len() < CAP6; if ok { self.v6.push(Reverse((t, b))); } ok }
        }
    }
    fn first(&self) -> Option<u32> { [self.v4.peek().map(|x| x.0.0), self.v6.peek().map(|x| x.0.0)].into_iter().flatten().min() }
    fn pop(&mut self) -> Option<SocketAddr> {
        let t = self.first()?;
        if self.v4.peek().is_some_and(|x| x.0.0 == t) { self.v4.pop().map(|x| addr4(&x.0.1)) } else { self.v6.pop().map(|x| addr6(&x.0.1)) }
    }
    fn len(&self) -> usize { self.v4.len() + self.v6.len() }
    fn iter(&self) -> impl Iterator<Item = (u32, SocketAddr)> + '_ {
        self.v4.iter().map(|x| (x.0.0, addr4(&x.0.1))).chain(self.v6.iter().map(|x| (x.0.0, addr6(&x.0.1))))
    }
}

fn addr4(b: &[u8; 6]) -> SocketAddr { SocketAddr::from(([b[0], b[1], b[2], b[3]], u16::from_be_bytes([b[4], b[5]]))) }
fn addr6(b: &[u8; 18]) -> SocketAddr { SocketAddr::from((<[u8; 16]>::try_from(&b[..16]).unwrap(), u16::from_be_bytes([b[16], b[17]]))) }

/// zero of the clock in Due
static T0: LazyLock<Instant> = LazyLock::new(Instant::now);
fn secs(t: Instant) -> u32 { t.saturating_duration_since(*T0).as_secs() as u32 }

#[derive(Default)]
pub struct Nodes {
    due: [Due; NEW],
    /// asked, no answer yet: the group it was picked from
    asked: HashMap<SocketAddr, u8>,
    /// packets sent and untried hashes received, fading out over ~5 minutes
    avg: [(f64, f64); GROUPS],
    /// answers by the interval the node asked for: up to 5 min, 1 h, 3 h, longer
    iv: [u64; 4],
}

pub fn group(fresh: usize) -> usize { match fresh { 0 => 0, 1..=2 => 1, 3..=5 => 2, _ => 3 } }

impl Nodes {
    /// Group to ask now, None: nobody is due and there is no new node. r: a random number in 0..1
    pub fn pick(&self, now: Instant, has_new: bool, r: f64) -> Option<usize> {
        let ready: Vec<usize> = (0..GROUPS).filter(|g| if *g == NEW { has_new } else { self.due[*g].first().is_some_and(|t| t <= secs(now)) }).collect();
        if r < EXPLORE && !ready.is_empty() { return Some(ready[(r / EXPLORE * ready.len() as f64) as usize % ready.len()]); }
        ready.into_iter().max_by(|a, b| self.rate(*a).total_cmp(&self.rate(*b)))
    }

    /// untried hashes per packet; a group not measured yet comes first
    pub fn rate(&self, g: usize) -> f64 { if self.avg[g].0 < MIN_SENT { f64::MAX } else { self.avg[g].1 / self.avg[g].0 } }

    /// Takes the next node of a group that pick() returned (not of NEW: those wait in the caller's queue).
    pub fn pop(&mut self, g: usize) -> Option<SocketAddr> { self.due[g].pop() }

    pub fn sent(&mut self, a: SocketAddr, g: usize) {
        // the silent ones are never taken out one by one
        if self.asked.len() > 100_000 { self.asked.clear(); }
        self.asked.insert(a, g as u8);
        self.avg[g].0 += 1.0;
    }

    /// An answer with this many untried hashes; again: when the node will have others to show.
    pub fn answered(&mut self, a: SocketAddr, fresh: usize, again: Option<Instant>) {
        if let Some(g) = self.asked.remove(&a) { self.avg[g as usize].1 += fresh as f64; }
        let g = group(fresh);
        if let Some(t) = again { self.due[g].push(secs(t), a); }
    }

    pub fn interval(&mut self, secs: u64) { self.iv[match secs { 0..=300 => 0, 301..=3600 => 1, 3601..=10800 => 2, _ => 3 }] += 1; }

    /// Writes who is due when: a restart must not forget it, those nodes show 10-40 times more untried hashes per packet
    /// than nodes never asked. Record: group, due (unix s), IPv6 (or mapped IPv4) address, port.
    pub fn save(&self, path: &str) -> std::io::Result<usize> {
        let (now, unix) = (secs(Instant::now()), unix());
        let mut v = Vec::with_capacity(self.len() * REC);
        for (g, h) in self.due.iter().enumerate() {
            for (t, a) in h.iter() {
                v.push(g as u8);
                v.extend_from_slice(&(unix + t.saturating_sub(now) as u64).to_le_bytes());
                let ip = match a.ip() { IpAddr::V4(x) => x.to_ipv6_mapped(), IpAddr::V6(x) => x };
                v.extend_from_slice(&ip.octets());
                v.extend_from_slice(&a.port().to_le_bytes());
            }
        }
        let tmp = format!("{path}.tmp");
        std::fs::write(&tmp, &v)?;
        std::fs::rename(&tmp, path)?;
        Ok(v.len() / REC)
    }

    /// Reads the file back; returns the nodes in it. No file: nothing.
    pub fn load(&mut self, path: &str) -> Vec<SocketAddr> {
        let (now, unix) = (Instant::now(), unix());
        let mut out = vec![];
        for r in std::fs::read(path).unwrap_or_default().chunks_exact(REC) {
            let (g, due) = (r[0] as usize, u64::from_le_bytes(r[1..9].try_into().unwrap()));
            let ip = Ipv6Addr::from(<[u8; 16]>::try_from(&r[9..25]).unwrap());
            let a = SocketAddr::new(ip.to_ipv4_mapped().map_or(IpAddr::V6(ip), IpAddr::V4), u16::from_le_bytes([r[25], r[26]]));
            // 6 h is the longest interval there is
            if g < NEW && self.due[g].push(secs(now + Duration::from_secs(due.saturating_sub(unix).min(21_600))), a) { out.push(a); }
        }
        out
    }

    /// Every 10 s: older results count less.
    pub fn fade(&mut self) { for a in &mut self.avg { a.0 *= 0.97; a.1 *= 0.97; } }

    pub fn len(&self) -> usize { self.due.iter().map(|h| h.len()).sum() }

    pub fn report(&self) -> String {
        (0..GROUPS).map(|g| format!("{} {:.2}/pk ({:.0}% of packets, {} wait)", NAMES[g], self.avg[g].1 / self.avg[g].0.max(1.0),
            100.0 * self.avg[g].0 / self.avg.iter().map(|a| a.0).sum::<f64>().max(1.0), if g == NEW { 0 } else { self.due[g].len() })).collect::<Vec<_>>().join(" | ") + &format!(" | intervals to 5m/1h/3h/more: {:?}", self.iv)
    }
}

/// Nodes never asked, by the area of the ID space they are in (the first 12 bits of the ID). Answers to a search for peers
/// are full of nodes near the hash searched for, whose hashes are searched next: one queue in order of arrival made the
/// crawler dig in one area for hours. The areas take turns, and each holds its part of the places.
pub struct Areas<T> {
    q: Vec<VecDeque<T>>,
    /// which areas have somebody waiting
    some: [u64; AREAS / 64],
    /// nodes with an unknown ID: the ones saved, the bootstrap routers, those that answered with an error
    misc: VecDeque<T>,
    cap: usize, next: usize, turn: u32, n: usize,
    /// nodes taken and untried hashes shown since the start, by the first hex digit
    pub asked: [u64; 16], pub fresh: [u64; 16],
    /// hashes never met before, by the first byte: shown by the nodes we asked, and asked for by others. Other crawlers go
    /// through the space area by area, so the second kind says nothing about how evenly we do.
    pub own: Vec<u32>, pub others: Vec<u32>,
}
pub const AREAS: usize = 4096;
const MISC_CAP: usize = 20_000;
pub fn put_area(id: &mut [u8; 20], a: usize) { id[0] = (a >> 4) as u8; id[1] = (a << 4) as u8 | id[1] & 15; }
pub fn area(id: &[u8; 20]) -> usize { (id[0] as usize) << 4 | id[1] as usize >> 4 }

impl<T> Areas<T> {
    /// cap: places in total, 0: no limit
    pub fn new(cap: usize) -> Self {
        Areas { q: (0..AREAS).map(|_| VecDeque::new()).collect(), some: [0; AREAS / 64], misc: VecDeque::new(),
            cap: if cap == 0 { usize::MAX } else { (cap / AREAS).max(1) }, next: 0, turn: 0, n: 0, asked: [0; 16], fresh: [0; 16], own: vec![0; 256], others: vec![0; 256] }
    }
    pub fn has_room(&self, id: &[u8; 20]) -> bool { self.q[area(id)].len() < self.cap }
    pub fn push(&mut self, id: &[u8; 20], x: T) { let a = area(id); self.q[a].push_back(x); self.some[a / 64] |= 1 << (a % 64); self.n += 1; }
    pub fn push_misc(&mut self, x: T) { if self.misc.len() < MISC_CAP { self.misc.push_back(x); } }
    pub fn len(&self) -> usize { self.n + self.misc.len() }
    pub fn is_empty(&self) -> bool { self.len() == 0 }
    /// how many areas have somebody waiting
    pub fn filled(&self) -> usize { self.some.iter().map(|x| x.count_ones() as usize).sum() }

    /// The next node and its area, if known.
    pub fn pop(&mut self) -> Option<(T, Option<usize>)> {
        self.turn = self.turn.wrapping_add(1);
        if self.n == 0 || self.turn % 16 == 0 { if let Some(x) = self.misc.pop_front() { return Some((x, None)); } }
        if self.n == 0 { return None; }
        // the next area in turn with somebody waiting; the word it starts in is looked at twice
        let (w0, b0) = (self.next / 64, self.next % 64);
        let a = (0..=AREAS / 64).find_map(|i| {
            let w = (w0 + i) % (AREAS / 64);
            let m = if i == 0 { self.some[w] & (!0 << b0) } else { self.some[w] };
            (m != 0).then(|| w * 64 + m.trailing_zeros() as usize)
        })?;
        self.next = (a + 1) % AREAS;
        let x = self.q[a].pop_front();
        if self.q[a].is_empty() { self.some[a / 64] &= !(1 << (a % 64)); }
        self.n -= 1;
        self.asked[a >> 8] += 1;
        x.map(|x| (x, Some(a)))
    }

    /// Turns a random ID into one in a poorly filled area: the least filled of 16 areas picked at random.
    pub fn aim(&self, mut id: [u8; 20], mut r: impl FnMut() -> usize) -> [u8; 20] {
        let a = (0..16).map(|_| r() % AREAS).min_by_key(|a| self.q[*a].len()).unwrap();
        put_area(&mut id, a);
        id
    }

    /// Short of memory: keeps up to n nodes, the same number in every area.
    pub fn shrink(&mut self, n: usize) {
        let k = n / AREAS;
        for (a, q) in self.q.iter_mut().enumerate() { q.truncate(k); q.shrink_to_fit(); if q.is_empty() { self.some[a / 64] &= !(1 << (a % 64)); } }
        self.misc.truncate(n); self.misc.shrink_to_fit();
        self.n = self.q.iter().map(|q| q.len()).sum();
    }

    pub fn report_new(&self) -> String { format!("own={:?} others={:?}", self.own, self.others).replace(", ", ",") }
    pub fn report(&self) -> String { format!("{} of {AREAS} filled, {} wait, asked={:?} fresh={:?}", self.filled(), self.n, self.asked, self.fresh) }
}

/// Addresses met in the last 6-12 hours (two Bloom filters taking turns, 64 MB together): a node must not be asked again
/// before its interval is over, and there are far more of them than a hash set can hold. About 1 in 200 is taken for
/// a known one at 20 million addresses. The addresses are split into 8 parts that forget 45 minutes apart: when all were
/// forgotten at once, there was half an hour of plenty and then five hours with hardly a node left to ask.
pub struct Seen { cur: Vec<u64>, old: Vec<u64>, turn_at: [u64; PARTS], n: usize, count: u32 }

const SEEN_BITS: u64 = 1 << 28;
const PARTS: usize = 8;
const PART_BITS: u64 = SEEN_BITS / PARTS as u64;
const PART_WORDS: usize = (PART_BITS / 64) as usize;
/// seconds
const SEEN_TURN: u64 = 6 * 3600;

impl Seen {
    pub fn new() -> Seen {
        let v = vec![0; PARTS * PART_WORDS];
        Seen { cur: v.clone(), old: v, turn_at: std::array::from_fn(|p| unix() + SEEN_TURN / PARTS as u64 * (p as u64 + 1)), n: 0, count: 0 }
    }

    /// Kept across restarts: otherwise the first 45 minutes go to nodes that have nothing new to show yet.
    pub fn save(&self, path: &str) -> std::io::Result<()> {
        use std::io::Write;
        let tmp = format!("{path}.tmp");
        let mut f = std::io::BufWriter::with_capacity(1 << 20, std::fs::File::create(&tmp)?);
        for w in self.turn_at.iter().chain(&self.cur).chain(&self.old) { f.write_all(&w.to_le_bytes())?; }
        f.into_inner().map_err(|e| e.into_error())?;
        std::fs::rename(tmp, path)
    }

    /// true: read back; no file, another size or one too old: nothing changes.
    pub fn load(&mut self, path: &str) -> bool {
        let Ok(b) = std::fs::read(path) else { return false };
        let now = unix();
        if b.len() != 8 * PARTS + 16 * self.cur.len() { return false; }
        let mut w = b.chunks_exact(8).map(|c| u64::from_le_bytes(c.try_into().unwrap()));
        let t: [u64; PARTS] = std::array::from_fn(|_| w.next().unwrap());
        if t.iter().any(|t| t + SEEN_TURN < now || *t > now + SEEN_TURN) { return false; }
        for (x, w) in self.cur.iter_mut().chain(self.old.iter_mut()).zip(w) { *x = w; }
        self.turn_at = t;
        true
    }

    /// false: met before
    pub fn insert(&mut self, a: SocketAddr) -> bool {
        use std::hash::{BuildHasher, BuildHasherDefault, DefaultHasher};
        self.count = self.count.wrapping_add(1);
        if self.count % 1024 == 0 { let now = unix(); for p in 0..PARTS { if now >= self.turn_at[p] { self.turn(p); } } }
        // the same hash in every run: the filter is read back after a restart
        let h = BuildHasherDefault::<DefaultHasher>::default().hash_one(a);
        let part = (h >> 61) * PART_BITS;
        let at = |i: u64| { let b = part + (h & 0xffff_ffff).wrapping_add(i.wrapping_mul(h >> 32 | 1)) % PART_BITS; ((b / 64) as usize, 1u64 << (b % 64)) };
        let has = |v: &Vec<u64>| (0..4).all(|i| { let (w, m) = at(i); v[w] & m != 0 });
        // met in the turn before: not renewed, or a node mentioned often would never be asked again
        if has(&self.cur) || has(&self.old) { return false; }
        for i in 0..4 { let (w, m) = at(i); self.cur[w] |= m; }
        self.n += 1;
        true
    }

    fn turn(&mut self, p: usize) {
        let r = p * PART_WORDS..(p + 1) * PART_WORDS;
        self.old[r.clone()].copy_from_slice(&self.cur[r.clone()]);
        self.cur[r].fill(0);
        self.turn_at[p] = unix() + SEEN_TURN;
    }

    /// addresses met since the start
    pub fn len(&self) -> usize { self.n }
}

/// Hashes that failed in the last 20-40 minutes (two Bloom filters of 4 MB, ~3 M hashes each at 1 % false positives):
/// a node showing one of them again changes nothing yet.
pub struct Recent { cur: Vec<u64>, old: Vec<u64>, turned: Instant, turn: Duration }

const RECENT_BITS: u64 = 1 << 25;
pub const RECENT_TURN: Duration = Duration::from_secs(20 * 60);

impl Recent {
    /// remembers for one to two turns
    pub fn new(turn: Duration) -> Recent { let v = vec![0; (RECENT_BITS / 64) as usize]; Recent { cur: v.clone(), old: v, turned: Instant::now(), turn } }

    /// infohashes are random, their own bytes are the hash functions
    fn bits(ih: &[u8; 20]) -> [u64; 5] { std::array::from_fn(|i| u32::from_le_bytes(ih[4 * i..4 * i + 4].try_into().unwrap()) as u64 % RECENT_BITS) }

    pub fn add(&mut self, ih: &[u8; 20]) {
        if self.turned.elapsed() >= self.turn {
            std::mem::swap(&mut self.cur, &mut self.old);
            self.cur.fill(0);
            self.turned = Instant::now();
        }
        for b in Self::bits(ih) { self.cur[(b / 64) as usize] |= 1 << (b % 64); }
    }

    pub fn has(&self, ih: &[u8; 20]) -> bool {
        [&self.cur, &self.old].iter().any(|v| Self::bits(ih).iter().all(|b| v[(b / 64) as usize] >> (b % 64) & 1 == 1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn a(i: u32) -> SocketAddr { SocketAddr::from((i.to_be_bytes(), 6881)) }

    #[test]
    fn the_best_group_goes_first() {
        let (mut n, t) = (Nodes::default(), Instant::now());
        assert_eq!(n.pick(t, false, 0.5), None);
        for i in 0..400 { n.sent(a(i), NEW); n.answered(a(i), if i % 2 == 0 { 8 } else { 0 }, Some(t)); }
        assert_eq!(n.len(), 400);
        // both groups are unmeasured, so they are tried before new nodes (4 per packet)
        for g in [3, 0] { for _ in 0..150 { let x = n.pop(g).unwrap(); for _ in 0..2 { n.sent(x, g); } n.answered(x, if g == 3 { 9 } else { 0 }, None); } }
        assert_eq!(n.pick(t, true, 0.5), Some(3));
        while n.pop(3).is_some() {}
        assert_eq!(n.pick(t, true, 0.5), Some(NEW));
        // nobody else left: the poor group is still better than nothing
        assert_eq!(n.pick(t, false, 0.5), Some(0));
        // a small part of the picks looks at every group that is ready
        assert_eq!((n.pick(t, true, 0.0), n.pick(t, true, 0.049)), (Some(0), Some(NEW)));
    }

    #[test]
    fn areas_take_turns() {
        let id = |a: usize| { let mut i = [7u8; 20]; i[0] = (a >> 4) as u8; i[1] = (a << 4) as u8; i };
        let mut q: Areas<usize> = Areas::new(4096 * 5);
        assert!(q.pop().is_none());
        // one area is flooded, three others have two nodes each
        for _ in 0..100 { if q.has_room(&id(0x4ef)) { q.push(&id(0x4ef), 0x4ef); } }
        for a in [0, 0x4f0, 4095] { q.push(&id(a), a); q.push(&id(a), a); }
        q.push_misc(9999);
        assert_eq!((q.len(), q.filled()), (12, 4));
        let got: Vec<usize> = std::iter::from_fn(|| q.pop()).map(|(x, a)| { assert_eq!(a, (x < 9999).then_some(x)); x }).collect();
        assert_eq!(got, [0, 0x4ef, 0x4f0, 4095, 0, 0x4ef, 0x4f0, 4095, 0x4ef, 0x4ef, 0x4ef, 9999]);
        assert_eq!((q.len(), q.filled(), q.asked[4], q.asked[15]), (0, 0, 7, 2));
        // targets go where nobody waits
        for a in 0..4095 { q.push(&id(a), a); }
        let mut n = 4080;
        assert_eq!(area(&q.aim([1; 20], || { n += 1; n })), 4095);
        q.shrink(4096); assert_eq!(q.len(), 4095);
        q.shrink(100); assert!(q.is_empty() && q.pop().is_none());
    }

    #[test]
    fn addresses_are_forgotten_in_parts() {
        let mut s = Seen::new();
        for i in 0..80_000 { s.insert(a(i)); }
        s.turn(3); s.turn(3);
        let n = (0..80_000).filter(|i| s.insert(a(*i))).count();
        assert!((9_500..10_500).contains(&n), "{n}");
        // evenly spread over the next 6 hours
        let s = Seen::new();
        assert_eq!((s.turn_at[0] + 45 * 60 * 7, s.turn_at[7] - s.turn_at[6]), (s.turn_at[7], 45 * 60));
    }

    #[test]
    fn the_schedule_survives_a_restart() {
        let p = std::env::temp_dir().join(format!("bdx-nodes-{}", std::process::id()));
        let p = p.to_str().unwrap();
        let (mut n, t) = (Nodes::default(), Instant::now());
        let v6: SocketAddr = "[2a00::1]:7000".parse().unwrap();
        n.answered(a(1), 9, Some(t));
        n.answered(v6, 1, Some(t + Duration::from_secs(1000)));
        assert_eq!(n.save(p).unwrap(), 2);
        assert_eq!(std::mem::size_of::<Reverse<(u32, [u8; 6])>>(), 12);
        let mut m = Nodes::default();
        let mut got = m.load(p);
        std::fs::remove_file(p).unwrap();
        got.sort();
        assert_eq!(got, [a(1), v6]);
        let now = Instant::now();
        assert_eq!((m.pick(now, false, 0.5), m.pop(3)), (Some(3), Some(a(1))));
        assert_eq!((m.pick(now + Duration::from_secs(900), false, 0.5), m.pick(now + Duration::from_secs(1002), false, 0.5)), (None, Some(1)));
        assert!(Nodes::default().load("/nonexistent").is_empty());
    }

    #[test]
    fn seen_addresses_are_not_new() {
        let mut s = Seen::new();
        let n = (0..200_000).filter(|i| s.insert(a(*i))).count();
        assert!(n > 199_900, "{n}");
        assert_eq!((0..200_000).filter(|i| s.insert(a(*i))).count(), 0);
        // one turn later they are still known, after two they are not
        for p in 0..PARTS { s.turn(p); }
        assert!(!s.insert(a(1)));
        let p = std::env::temp_dir().join(format!("bdx-seen-{}", std::process::id()));
        let p = p.to_str().unwrap();
        s.save(p).unwrap();
        let mut b = Seen::new();
        assert!(b.load(p) && !b.insert(a(1)) && b.insert(a(300_000)));
        std::fs::remove_file(p).unwrap();
        assert!(!Seen::new().load(p));
        for p in 0..PARTS { s.turn(p); }
        assert!(s.insert(a(1)) && !s.insert(a(1)));
    }

    #[test]
    fn recent_failures() {
        let h = |i: u32| { let mut x = [0u8; 20]; for (k, c) in x.chunks_mut(4).enumerate() { c.copy_from_slice(&(i * 5 + k as u32).wrapping_mul(0x9E37_79B9).to_le_bytes()); } x };
        let mut r = Recent::new(RECENT_TURN);
        for i in 0..1000 { r.add(&h(i)); }
        assert!((0..1000).all(|i| r.has(&h(i))) && (1000..2000).filter(|i| r.has(&h(*i))).count() < 5);
    }

    #[test]
    fn a_node_waits_for_its_interval() {
        let (mut n, t) = (Nodes::default(), Instant::now());
        n.sent(a(1), NEW);
        n.answered(a(1), 7, Some(t + Duration::from_secs(60)));
        assert_eq!(n.pick(t, false, 0.5), None);
        assert_eq!(n.pick(t + Duration::from_secs(61), false, 0.5), Some(3));
        assert_eq!(n.pop(3), Some(a(1)));
    }
}
