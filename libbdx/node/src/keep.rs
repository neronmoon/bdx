//! The life of a node: finds neighbours, takes a place, fetches its parts, compares them with others, and moves when it should.
use crate::place;
use crate::serve::common;
use crate::store::{unpack, Ih, Put, Store, Sum};
use anyhow::{Context, Result};
use bdx_index::bencode::B;
use bdx_net::proto::{self, PARTS};
use bdx_net::{Card, Id, Net, Peer, Seg};
use rand::seq::SliceRandom;
use rand::Rng;
use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(20);
/// For an answer that is short and made of what is already counted.
const SOON: Duration = Duration::from_secs(6);

#[derive(Clone, Debug)]
pub struct Rules {
    /// Bytes on the disk that the user allows; 0: keep nothing.
    pub limit: u64,
    /// Connections that the node itself keeps up.
    pub links: usize,
    /// Between comparisons with a neighbour.
    pub every: Duration,
    /// Between changes of the size that are not urgent.
    pub day: Duration,
    /// A hole is filled after a wait of up to this: not all rush into it.
    pub calm: Duration,
    /// Our address as the place on the circle sees it, when it is not the one others see.
    pub ip: Option<IpAddr>,
    /// Without neighbours the circle looks empty: no place is taken before this has passed.
    pub alone: Duration,
}

impl Default for Rules {
    fn default() -> Rules { Rules { limit: 1 << 30, links: 400, every: Duration::from_secs(60), day: Duration::from_secs(86400), calm: Duration::from_secs(300), ip: None, alone: Duration::from_secs(120) } }
}

/// Bytes of one part until our own are there to measure.
const PART_BYTES: u64 = 500_000;

/// Records of these parts from a copy on a CDN.
pub type Bulk = Arc<dyn Fn(u16, u32) -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<Vec<bdx_index::build::Tor>>> + Send>> + Send + Sync>;
/// With fewer holders a part is taken from the copy: newcomers must not all wait for one node.
const HOLDERS: usize = 3;
/// Comparisons that failed in a row before a neighbour is no longer taken for a holder.
const STRIKES: u32 = 3;
const DAY: Duration = Duration::from_secs(86400);

struct Known { card: Card, heard: Instant, failed: u32, tried: Option<Instant> }

pub struct Keeper {
    pub net: Arc<Net>,
    pub store: Arc<Store>,
    pub rules: Rules,
    /// Bytes on the disk, as the user wants it now.
    pub limit: AtomicU64,
    /// Nothing is done that nobody waits for: the battery, or traffic that costs money.
    pub rest: Arc<AtomicBool>,
    known: Mutex<HashMap<Id, Known>>,
    first: Mutex<Vec<SocketAddr>>,
    /// Parts of our segment that were never compared with anyone since we took them.
    raw: Mutex<HashSet<u16>>,
    moved: Mutex<Option<Instant>>,
    pub fetched: AtomicU64,
    /// Records that differ from ours: someone has a wrong one.
    pub differ: Mutex<HashSet<Ih>>,
    /// Set once, right after the start.
    pub bulk: std::sync::OnceLock<Bulk>,
    bulk_failed: Mutex<Option<Instant>>,
    /// Those who failed to compare: how many times in a row, and when the last was. A card may promise anything.
    silent: Mutex<HashMap<Id, (u32, Instant)>>,
    /// Comparisons in a row with those who are not complete themselves.
    unsure: AtomicU64,
    pub gather: std::sync::OnceLock<Arc<crate::gather::Gather>>,
    pub social: std::sync::OnceLock<Arc<crate::social::Social>>,
    stop: AtomicBool,
    born: Instant,
}

impl Keeper {
    pub fn start(net: Arc<Net>, store: Arc<Store>, rules: Rules, first: Vec<SocketAddr>) -> Arc<Keeper> {
        let k = Arc::new(Keeper { net, store, limit: AtomicU64::new(rules.limit), rest: Default::default(), rules, known: Default::default(), first: Mutex::new(first), raw: Default::default(), moved: Default::default(), fetched: Default::default(), differ: Default::default(), bulk: Default::default(), bulk_failed: Default::default(), silent: Default::default(), unsure: Default::default(), gather: Default::default(), social: Default::default(), stop: Default::default(), born: Instant::now() });
        k.net.set_seg(k.store.seg());
        // what was not finished in the last run
        { let (s, r) = (k.store.seg(), k.store.ready()); let mut raw = k.raw.lock().unwrap(); for i in 0..s.len { let p = s.from.wrapping_add(i as u16); if !r.has(p) { raw.insert(p); } } }
        let w = Arc::downgrade(&k);
        tokio::spawn(async move { loop {
            let Some(k) = w.upgrade() else { return };
            if k.stop.load(Relaxed) { return; }
            k.meet().await;
            let ready = k.net.peers().len();
            let every = k.rules.every;
            drop(k);
            // in a hurry while there are few neighbours
            tokio::time::sleep(if ready < 8 { every / 10 } else { every / 2 }).await;
        } });
        let w = Arc::downgrade(&k);
        tokio::spawn(async move { loop {
            let Some(k) = w.upgrade() else { return };
            if k.stop.load(Relaxed) { return; }
            let busy = k.tend().await.unwrap_or(false);
            k.mark();
            let every = k.rules.every;
            drop(k);
            // nodes that started together must not go on in step
            let part = rand::thread_rng().gen_range(0.5..1.5);
            tokio::time::sleep(if busy { every / 20 } else { every.mul_f64(part) }).await;
        } });
        k
    }

    pub fn stop(&self) { self.stop.store(true, Relaxed); self.net.close(); }
    pub fn add(&self, a: SocketAddr) { let mut f = self.first.lock().unwrap(); if !f.contains(&a) { f.push(a); if f.len() > 64 { f.remove(0); } } }
    /// Those worth remembering until the next run.
    pub fn worth(&self) -> Vec<Card> { let k = self.known.lock().unwrap(); let mut v: Vec<&Known> = k.values().filter(|k| k.failed == 0).collect(); v.sort_by_key(|k| std::cmp::Reverse(k.heard)); v.iter().take(2000).map(|k| k.card.clone()).collect() }
    pub fn recall(&self, c: Vec<Card>) { for c in c { self.hear(c); } }
    pub fn known(&self) -> usize { self.known.lock().unwrap().len() }
    /// Parts not compared with anyone yet.
    pub fn raw(&self) -> usize { self.raw.lock().unwrap().len() }

    fn hear(&self, c: Card) {
        if c.id == self.net.id || c.addr.is_empty() { return; }
        let mut k = self.known.lock().unwrap();
        k.entry(c.id).and_modify(|x| { x.card = c.clone(); x.heard = Instant::now(); }).or_insert(Known { card: c, heard: Instant::now(), failed: 0, tried: None });
        if k.len() > 4000 { let mut v: Vec<(u32, std::cmp::Reverse<Instant>, Id)> = k.iter().map(|(i, x)| (x.failed, std::cmp::Reverse(x.heard), *i)).collect(); v.sort(); for x in &v[3000..] { k.remove(&x.2); } }
    }

    async fn cards(&self, p: &Peer, part: Option<u16>) -> Vec<Card> {
        let mut b = B::dict([("n", B::Int(50))]);
        if let Some(x) = part { b.set("part", B::Int(x as i64)); }
        let Ok(r) = p.ask("peers", b, Duration::from_secs(5)).await else { return vec![] };
        r.get("cards").and_then(|c| c.list()).unwrap_or(&[]).iter().take(50).filter_map(|c| Card::read(c).ok()).collect()
    }

    /// Learns who is there and connects: first to those who cover what the connected ones do not.
    async fn meet(self: &Arc<Self>) {
        let peers = self.net.peers();
        for p in &peers { self.hear(p.card()); if let Some(k) = self.known.lock().unwrap().get_mut(&p.id) { k.failed = 0; } }
        if peers.len() < 4 {
            let first = self.first.lock().unwrap().clone();
            let mut run = tokio::task::JoinSet::new();
            for a in first { let n = self.net.clone(); run.spawn(async move { let _ = n.connect_to(a).await; }); }
            while run.join_next().await.is_some() {}
        }
        let peers = self.net.peers();
        let seg = self.store.seg();
        let ask: Vec<_> = peers.choose_multiple(&mut rand::thread_rng(), 3).cloned().collect();
        let mut who: HashMap<Id, Arc<Peer>> = HashMap::new();
        for (i, p) in ask.iter().enumerate() {
            // one of the questions is about our own parts: whom to compare with
            let part = if i == 0 && seg.len > 0 { Some(seg.from.wrapping_add((rand::random::<u32>() % seg.len) as u16)) } else if i == 1 { Some(rand::random()) } else { None };
            for c in self.cards(p, part).await { who.insert(c.id, p.clone()); self.hear(c); }
        }
        let have: HashSet<Id> = peers.iter().map(|p| p.id).collect();
        let room = self.rules.links.saturating_sub(peers.len()).min(24);
        let mut cover = place::copies(&peers.iter().map(|p| (p.card().seg, [0, p.id[0], p.id[1], p.id[2], p.id[3], p.id[4], p.id[5]])).collect::<Vec<_>>());
        let mut can: Vec<Card> = self.known.lock().unwrap().values().filter(|k| !have.contains(&k.card.id) && k.failed < 8 && k.tried.is_none_or(|t| t.elapsed() > self.rules.every * (1 << k.failed.min(6)))).map(|k| k.card.clone()).collect();
        can.shuffle(&mut rand::thread_rng());
        let mut run = tokio::task::JoinSet::new();
        for _ in 0..room {
            // the one whose segment we see worst
            let Some(i) = can.iter().enumerate().take(200).min_by_key(|(_, c)| if c.seg.len == 0 { 1_000_000 } else { (place::least(&cover, c.seg) as u32) * 100 + (place::mean(&cover, c.seg) as u32).min(99) }).map(|x| x.0) else { break };
            let c = can.swap_remove(i);
            for j in 0..c.seg.len { cover[c.seg.from.wrapping_add(j as u16) as usize] += 1; }
            if let Some(k) = self.known.lock().unwrap().get_mut(&c.id) { k.tried = Some(Instant::now()); }
            let (me, via) = (self.clone(), who.get(&c.id).cloned());
            run.spawn(async move { let ok = me.net.connect(&c, via).await.is_ok(); if let Some(k) = me.known.lock().unwrap().get_mut(&c.id) { if ok { k.failed = 0 } else { k.failed += 1 } } });
        }
        while run.join_next().await.is_some() {}
    }

    /// How many times in a row each of those failed.
    pub fn strikes(&self) -> Vec<u32> { self.silent.lock().unwrap().values().map(|x| x.0).collect() }

    /// It says that it keeps something, but has not shown it so many times in a row.
    fn is_silent(&self, id: &Id, times: u32) -> bool { self.silent.lock().unwrap().get(id).is_some_and(|s| s.0 >= times) }

    /// Nodes that surely are there: connected now, or heard of lately and not in vain.
    fn alive(&self) -> Vec<(Seg, [u8; 7])> {
        let fresh = self.rules.every * 20;
        let net = |c: &Card| c.addr.first().map_or([0; 7], |a| if self.rules.ip.is_some() { [1, c.id[0], c.id[1], c.id[2], c.id[3], c.id[4], c.id[5]] } else { place::subnet(a.ip()) });
        let on: HashMap<Id, Card> = self.net.peers().iter().map(|p| (p.id, p.card())).collect();
        let k = self.known.lock().unwrap();
        on.values().filter(|c| !self.is_silent(&c.id, STRIKES)).map(|c| (c.seg, net(c))).chain(k.values().filter(|k| !on.contains_key(&k.card.id) && !self.is_silent(&k.card.id, STRIKES) && k.failed == 0 && k.heard.elapsed() < fresh).map(|k| (k.card.seg, net(&k.card)))).collect()
    }

    fn ip(&self) -> Option<IpAddr> { self.rules.ip.or_else(|| self.net.card().addr.first().map(|a| a.ip())) }

    /// Parts that fit into the user's limit.
    fn most(&self) -> u32 {
        let (seg, bytes) = (self.store.seg(), self.store.size());
        let one = if seg.len > 0 && self.store.len() > 5000 { (bytes / seg.len as u64).max(1) } else { PART_BYTES };
        (self.limit.load(Relaxed) / one).min(PARTS as u64) as u32
    }

    /// One round of work; true: there is more to do at once.
    async fn tend(self: &Arc<Self>) -> Result<bool> {
        if self.limit.load(Relaxed) == 0 {
            // it was not so before: what we kept is given up
            if self.store.seg().len > 0 { self.go(Seg::default())?; let s = self.store.clone(); tokio::task::spawn_blocking(move || s.compact(true)).await??; }
            return Ok(false);
        }
        if self.rest.load(Relaxed) { return Ok(false); }
        if self.store.full() { let s = self.store.clone(); tokio::task::spawn_blocking(move || s.compact(false)).await??; }
        self.settle().await?;
        // new parts first, then a comparison with someone at random
        let raw: Option<u16> = { let r = self.raw.lock().unwrap(); let seg = self.store.seg(); let mut v: Vec<u16> = r.iter().copied().filter(|p| seg.has(*p)).collect(); v.sort_unstable_by_key(|p| p.wrapping_sub(seg.from)); v.first().copied() };
        let seg = self.store.seg();
        if seg.len == 0 { return Ok(true); }
        // who did not answer is asked again, but less and less often
        let waits = |id: &Id| self.silent.lock().unwrap().get(id).is_some_and(|s| s.1.elapsed() < self.rules.every * (1 << s.0.min(8)));
        let holders: Vec<Arc<Peer>> = self.net.peers().into_iter().filter(|p| !waits(&p.id)).filter(|p| { let s = p.card().seg; raw.map_or(common(seg, s).len > 0, |x| s.has(x)) }).collect();
        if let (Some(x), Some(b)) = (raw, self.bulk.get()) {
            let mut failed = false;
            if holders.len() < HOLDERS && self.bulk_failed.lock().unwrap().is_none_or(|t| t.elapsed() > self.rules.every * 10) {
                // as many parts as a neighbour is asked for at once, but not all of them in memory
                let mut x = x;
                for turn in 0..16 {
                    let n = { let r = self.raw.lock().unwrap(); (0..64u32).take_while(|i| r.contains(&x.wrapping_add(*i as u16)) && seg.has(x.wrapping_add(*i as u16))).count() as u32 };
                    if n == 0 || self.stop.load(Relaxed) { break; }
                    let v = match b(x, n).await {
                        Ok(v) => v,
                        Err(_) => { *self.bulk_failed.lock().unwrap() = Some(Instant::now()); if turn == 0 { failed = true; } break; }
                    };
                    let s = self.store.clone();
                    let g = self.gather.get().cloned();
                    let new = tokio::task::spawn_blocking(move || { let mut new = 0; for t in v { if g.as_ref().is_some_and(|g| !g.trust([0; 32], &t.ih)) { continue; } if s.has(&t.ih).is_none() && s.put(t)? == Put::New { new += 1; } if s.full() { s.compact(false)?; } } Ok::<_, anyhow::Error>(new) }).await??;
                    self.fetched.fetch_add(new, Relaxed);
                    let mut r = self.raw.lock().unwrap();
                    for i in 0..n { r.remove(&x.wrapping_add(i as u16)); }
                    x = x.wrapping_add(n as u16);
                }
                if !failed { return Ok(!self.raw.lock().unwrap().is_empty()); }
            }
        }
        if let (Some(x), true, None) = (raw, holders.is_empty(), self.bulk.get()) {
            // nobody has this place but us, so what we have is all there is
            if self.net.peers().is_empty() && self.born.elapsed() < self.rules.alone { return Ok(false); }
            // a silent one is believed longer here: it may be our line that is bad, and the place not empty at all
            let theirs: Vec<Seg> = self.net.peers().iter().filter(|p| !self.is_silent(&p.id, 2 * STRIKES)).map(|p| p.card().seg).collect();
            let mut r = self.raw.lock().unwrap();
            for i in 0..seg.len { let p = x.wrapping_add(i as u16); if theirs.iter().any(|s| s.has(p)) || !r.remove(&p) { break; } }
            return Ok(!r.is_empty());
        }
        let Some(p) = holders.choose(&mut rand::thread_rng()).cloned() else { return Ok(false) };
        let theirs = p.card().seg;
        let what = match raw { Some(x) => { let l = theirs.len - x.wrapping_sub(theirs.from) as u32; common(Seg { from: x, len: l.min(1024) }, seg) } None => common(seg, theirs) };
        // both segments may meet at two ends; one end at a time is enough
        let done = match self.compare(&p, what).await {
            Ok(d) => { self.silent.lock().unwrap().remove(&p.id); d }
            Err(e) => {
                // busy, or it has moved: that is an answer too
                let most = if matches!(e.downcast_ref::<proto::Refusal>(), Some(proto::Refusal::Bad(_)) | None) { u32::MAX } else { STRIKES - 1 };
                let mut s = self.silent.lock().unwrap();
                if s.len() > 5000 { s.retain(|_, x| x.1.elapsed() < DAY); }
                let x = s.entry(p.id).or_insert((0, Instant::now()));
                *x = ((x.0 + 1).min(most.max(x.0)), Instant::now());
                return Err(e);
            }
        };
        if let Some(s) = self.social.get() { let _ = s.compare(&p, what).await; }
        let mut r = self.raw.lock().unwrap();
        if done { for i in 0..what.len { r.remove(&what.from.wrapping_add(i as u16)); } }
        Ok(!r.is_empty())
    }

    /// Takes a place if there is none, changes the size, fills holes.
    async fn settle(&self) -> Result<()> {
        let now = self.store.seg();
        let most = self.most();
        let alive = self.alive();
        let mut rng = rand::rngs::OsRng;
        if now.len == 0 {
            // without neighbours the circle looks empty everywhere
            // addresses that nobody answers at may come from a DHT node that names peers for any hash: a longer wait, not an endless one
            if self.net.peers().is_empty() && self.born.elapsed() < self.rules.alone * if self.first.lock().unwrap().is_empty() { 1 } else { 3 } { return Ok(()); }
            let c = place::copies(&alive);
            let ip = self.ip();
            let len = place::LEAST.min(most);
            let from = match ip { Some(a) if place::by_address(a) => place::home(a, &self.net.id), _ => place::rarest(&c, len, rng.gen()) };
            let mean = place::mean(&c, Seg { from, len }) + 1.0;
            let len = place::length(len, mean, (place::least(&c, Seg { from, len })) + 1, most, false);
            return self.go(Seg { from, len });
        }
        // where we stand, the others and we
        let mut with = alive.clone();
        with.push((now, [255; 7]));
        let c = place::copies(&with);
        let day = self.moved.lock().unwrap().is_none_or(|t| t.elapsed() > self.rules.day);
        let len = place::length(now.len, place::mean(&c, now), place::least(&c, now), most, day);
        // the rare half looks for holes; the other half is where it has to be
        let free = !self.ip().is_some_and(place::by_address);
        if free && day {
            let others = place::copies(&alive);
            let to = place::rarest(&others, len, rng.gen());
            let (here, there) = (place::least(&others, now), place::least(&others, Seg { from: to, len }));
            let hole = there == 0 && here > 0;
            if hole || place::mean(&others, Seg { from: to, len }) * 2.0 < place::mean(&others, now) {
                tokio::time::sleep(self.rules.calm.mul_f64(rng.gen())).await;
                // someone may have come there meanwhile
                let others = place::copies(&self.alive());
                if !hole || place::least(&others, Seg { from: to, len }) == 0 { return self.go(Seg { from: to, len }); }
            }
        }
        if len != now.len { return self.go(Seg { from: now.from, len }); }
        Ok(())
    }

    /// Tells the store how far it is complete.
    fn mark(&self) {
        let (raw, seg) = (self.raw.lock().unwrap(), self.store.seg());
        let r = if raw.is_empty() { None } else { Some(Seg { from: seg.from, len: (0..seg.len).take_while(|i| !raw.contains(&seg.from.wrapping_add(*i as u16))).count() as u32 }) };
        let _ = self.store.set_ready(r);
    }

    fn go(&self, to: Seg) -> Result<()> {
        let old = self.store.seg();
        { let mut r = self.raw.lock().unwrap(); for i in 0..to.len { let p = to.from.wrapping_add(i as u16); if !old.has(p) { r.insert(p); } } r.retain(|p| to.has(*p)); }
        *self.moved.lock().unwrap() = Some(Instant::now());
        self.mark();
        self.store.set_seg(to)?;
        self.mark();
        self.net.set_seg(to);
        Ok(())
    }

    /// Finds what differs in a range and takes what we lack. true: everything was fetched.
    pub async fn compare(&self, p: &Arc<Peer>, what: Seg) -> Result<bool> {
        if what.len == 0 { return Ok(true); }
        let s = self.store.clone();
        let (_, root) = tokio::task::spawn_blocking(move || s.root(what)).await?;
        let r = p.ask("sync", B::dict([("parts", what.encode()), ("root", B::str(root))]), SOON).await?;
        let theirs = Seg::read(r.get("parts").context("no parts")?)?;
        // when nobody seems to be complete, the network is new and all have the same
        let sure = r.get("raw").is_none() || self.unsure.fetch_add(1, Relaxed) >= 5;
        if sure { self.unsure.store(0, Relaxed); }
        let Some(sums) = r.get("sums").and_then(|s| s.bytes()) else { return Ok(sure && theirs == what) };
        anyhow::ensure!(sums.len() == theirs.len as usize * 8 && common(what, theirs) == theirs, "a broken answer");
        let s = self.store.clone();
        let ours = tokio::task::spawn_blocking(move || s.sums(theirs)).await?;
        let differ: Vec<u16> = (0..theirs.len).filter(|&i| ours[i as usize].1[..8] != sums[i as usize * 8..][..8]).map(|i| theirs.from.wrapping_add(i as u16)).collect();
        let mut lists = tokio::task::JoinSet::new();
        let mut all = sure && theirs == what;
        let mut want: Vec<Ih> = vec![];
        for some in differ.chunks(32) {
            for x in some { let (p, x) = (p.clone(), *x); lists.spawn(async move { (x, p.ask("list", B::dict([("part", B::Int(x as i64))]), WAIT).await) }); }
            while let Some(r) = lists.join_next().await {
                let (part, r) = r?;
                let Ok(r) = r else { all = false; continue };
                for k in r.get("keys").and_then(|k| k.bytes()).unwrap_or(&[]).chunks_exact(28) {
                    let (ih, sum): (Ih, Sum) = (k[..20].try_into()?, k[20..].try_into()?);
                    if crate::store::part_of(&ih) != part { continue; }
                    match self.store.has(&ih) { None => if self.gather.get().is_none_or(|g| g.trust(p.id, &ih)) { want.push(ih) }, Some(s) if s != sum => { self.differ.lock().unwrap().insert(ih); if let Some(g) = self.gather.get() { g.doubt(None, &ih); } } _ => {} }
                }
            }
        }
        let mut left = &want[..];
        while !left.is_empty() {
            let some = &left[..left.len().min(500)];
            let r = p.ask("get", B::dict([("keys", B::Bytes(some.concat()))]), WAIT * 2).await?;
            let docs = r.get("docs").and_then(|d| d.list()).unwrap_or(&[]);
            if docs.is_empty() { return Ok(false); }
            let asked: HashSet<Ih> = some.iter().copied().collect();
            let mut last = None;
            for d in docs {
                let Ok(t) = unpack(d) else { all = false; continue };
                if !asked.contains(&t.ih) { continue; }
                last = Some(t.ih);
                let ih = t.ih;
                if self.store.put(t)? == Put::New { self.fetched.fetch_add(1, Relaxed); if let Some(g) = self.gather.get() { g.doubt(Some(p.id), &ih); } }
            }
            // an answer has as many as fit, in the order they were asked for
            let n = last.and_then(|l| left.iter().position(|x| *x == l)).map_or(some.len(), |i| i + 1);
            left = &left[n..];
            if self.store.full() { let s = self.store.clone(); tokio::task::spawn_blocking(move || s.compact(false)).await??; }
        }
        Ok(all)
    }
}
