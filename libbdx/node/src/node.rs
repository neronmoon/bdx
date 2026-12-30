//! All parts together: a node that finds the network by itself, keeps its share and searches.
use crate::mirrors::Mirrors;
use crate::publish::{Publish, Publisher};
use crate::ask::{AddrWhole, Answer, Asker, NearWhole, Whole};
use crate::gather::{Gather, Work};
use crate::keep::{Bulk, Keeper, Rules};
use crate::serve::Served;
use crate::social::Social;
use crate::store::Store;
use anyhow::{Context, Result};
use bdx_index::bencode::B;
use bdx_index::search::Query;
use bdx_net::way::Way;
use bdx_net::{Card, Config, Dht, Net, Seg};
use sha1::{Digest, Sha1};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct Options {
    /// Key, records and neighbours live here.
    pub dir: PathBuf,
    /// 0: any.
    pub port: u16,
    /// Connections, those that others opened included.
    pub most: usize,
    /// Bytes a second for others; 0: as many as it can. The home network is not counted.
    pub upload: u64,
    pub rules: Rules,
    /// How it looks for new torrents; needs the DHT.
    pub work: Work,
    /// Copies of the whole index: address and the key that must have signed it.
    pub mirrors: Vec<(String, Option<[u8; 32]>)>,
    /// Lay the whole index out for others: only a node that keeps all of it can.
    pub publish: Option<Publish>,
    /// Nodes known beforehand.
    pub join: Vec<SocketAddr>,
    /// Finds others through the BitTorrent DHT, and is found there.
    pub dht: bool,
    /// Whom the DHT begins with; empty: the usual ones.
    pub routers: Vec<String>,
    /// Asks the home router to open the port.
    pub open: bool,
    /// How packets may leave this computer. Behind a proxy only copies are read: UDP, and so the network of nodes, does not pass through it.
    pub way: Way,
}

impl Options {
    pub fn new(dir: &Path) -> Options { Options { dir: dir.into(), port: 0, most: 800, upload: 100_000, rules: Rules::default(), work: Work::default(), mirrors: vec![], publish: None, join: vec![], dht: true, routers: vec![], open: true, way: Way::default() } }
}

pub struct Node { pub net: Arc<Net>, pub store: Arc<Store>, pub keep: Arc<Keeper>, pub ask: Asker, pub dht: Option<Arc<Dht>>, pub gather: Option<Arc<Gather>>, pub social: Arc<Social>, pub mirrors: Vec<(String, Option<[u8; 32]>)>, /// copies that we heard of
    pub others: Arc<Mirrors>, /// why the last attempt to publish failed
    pub published: Mutex<Option<String>>, dir: PathBuf, stop: AtomicBool, pub served: Arc<Served> }

/// The invented torrent of one area of the circle: 256 parts.
pub fn area(m: u8) -> [u8; 20] { Sha1::digest(format!("bdx1/area/{m}")).into() }

/// Where all meet while the network is small: then most areas have nobody.
pub fn meeting() -> [u8; 20] { Sha1::digest("bdx1/all").into() }
/// With so many nodes known, the areas are enough.
const SMALL: usize = 500;

/// Areas under which a node is announced: the one with its middle, or up to eight of its own if it is large.
pub fn areas(s: Seg) -> Vec<u8> {
    if s.len == 0 { return vec![]; }
    let n = s.len / 256;
    if n < 2 { return vec![(s.from.wrapping_add((s.len / 2) as u16) >> 8) as u8]; }
    let k = n.min(8);
    (0..k).map(|i| (s.from.wrapping_add(((s.len as u64 * (2 * i as u64 + 1)) / (2 * k as u64)) as u16) >> 8) as u8).collect()
}

fn key(dir: &Path, name: &str) -> Result<ed25519_dalek::SigningKey> {
    let p = dir.join(name);
    if let Ok(b) = std::fs::read(&p) { return Ok(ed25519_dalek::SigningKey::from_bytes(&b[..].try_into().with_context(|| format!("{name} is broken"))?)); }
    let k: [u8; 32] = rand::random();
    let mut o = std::fs::OpenOptions::new();
    o.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut o, 0o600);
    std::io::Write::write_all(&mut o.open(&p)?, &k)?;
    Ok(ed25519_dalek::SigningKey::from_bytes(&k))
}

/// The copies as one: the first that opens. It is looked at anew every hour, and after a failure.
/// Those that the application gave come first, then those that others told of.
fn whole(mirrors: Vec<(String, Option<[u8; 32]>)>, others: Arc<Mirrors>, last: PathBuf, way: Way) -> (Whole, NearWhole, Bulk, AddrWhole) {
    // the copy has a runtime of its own, which must not be dropped inside another
    struct Held(Option<bdx_cdn::Cdn>);
    impl Drop for Held { fn drop(&mut self) { let c = self.0.take(); std::thread::spawn(move || drop(c)); } }
    type Now = Arc<Mutex<Option<(Arc<Held>, std::time::Instant)>>>;
    let now: Now = Default::default();
    let mirrors = Arc::new(mirrors);
    let failed = Mutex::new(None);
    let given = mirrors.clone();
    let tell = others.clone();
    let get = move |now: &Now| -> Result<Arc<Held>> {
        // others wait here for the one who opens it
        let mut n = now.lock().unwrap();
        if let Some((c, t)) = &*n { if t.elapsed() < Duration::from_secs(3600) { return Ok(c.clone()); } }
        let mut err = anyhow::anyhow!("no copy");
        for (u, k) in mirrors.iter() { match bdx_cdn::Cdn::open_by(u, *k, &way) { Ok(c) => {
            // the infohashes in it are the way to the same files when no copy is left
            let new = last.with_extension("new");
            let _ = std::fs::write(&new, &c.raw).and_then(|_| std::fs::rename(&new, &last));
            let c = Arc::new(Held(Some(c))); *n = Some((c.clone(), std::time::Instant::now())); return Ok(c);
        } Err(e) => err = e } }
        // an old one is better than none
        if let Some((c, _)) = &*n { return Ok(c.clone()); }
        let mut f = failed.lock().unwrap();
        if f.is_none_or(|t: std::time::Instant| t.elapsed() > Duration::from_secs(60)) {
            for m in others.list().into_iter().take(8) { match bdx_cdn::Cdn::open_by(&m.url, Some(m.key), &way) { Ok(c) => { let c = Arc::new(Held(Some(c))); *n = Some((c.clone(), std::time::Instant::now())); return Ok(c); } Err(e) => err = e } }
            *f = Some(std::time::Instant::now());
        }
        Err(err)
    };
    let get = Arc::new(get);
    if !given.is_empty() { let (g, n) = (get.clone(), now.clone()); std::thread::spawn(move || if let Ok(c) = g(&n) { if let Some(B::List(l)) = c.0.as_ref().unwrap().file("mirrors.bin").ok().and_then(|b| B::decode(&b).ok()) { tell.learn(&l); } }); }
    let (g, n) = (get.clone(), now.clone());
    let near: NearWhole = Arc::new(move |w: Vec<String>| { let (g, n) = (g.clone(), n.clone()); Box::pin(async move { tokio::task::spawn_blocking(move || g(&n)?.0.as_ref().unwrap().near(&w.iter().map(|w| w.as_str()).collect::<Vec<_>>())).await? }) });
    let (g, n) = (get.clone(), now.clone());
    let bulk: Bulk = Arc::new(move |from, len| { let (g, n) = (g.clone(), n.clone()); Box::pin(async move { tokio::task::spawn_blocking(move || g(&n)?.0.as_ref().unwrap().records(from, len)).await? }) });
    let (g, n) = (get.clone(), now.clone());
    let addr: AddrWhole = Arc::new(move |ih| { let (g, n) = (g.clone(), n.clone()); Box::pin(async move { tokio::task::spawn_blocking(move || g(&n)?.0.as_ref().unwrap().addresses(&ih)).await? }) });
    let find: Whole = Arc::new(move |q: Query, k: usize| {
        let (g, n) = (get.clone(), now.clone());
        Box::pin(async move { tokio::task::spawn_blocking(move || {
            let c = g(&n)?;
            match c.0.as_ref().unwrap().find(&q, k) { Ok(f) => Ok((f.hits, f.more)), Err(e) => { *n.lock().unwrap() = None; Err(e) } }
        }).await? })
    });
    (find, near, bulk, addr)
}

impl Node {
    /// Must be called inside a tokio runtime.
    pub fn start(mut o: Options) -> Result<Arc<Node>> {
        o.way.check().map_err(anyhow::Error::msg)?;
        if o.way.proxy.is_some() {
            anyhow::ensure!(o.rules.limit == 0 && o.publish.is_none(), "behind a proxy a node can only ask copies");
            (o.dht, o.open) = (false, false);
            o.join.clear();
        }
        std::fs::create_dir_all(&o.dir)?;
        let store = Arc::new(Store::open(&o.dir.join("index"))?);
        let net = Net::start(Config { key: key(&o.dir, "node.key")?, port: o.port, seg: store.seg(), most: o.most, addr: vec![], way: o.way.clone() })?;
        let (every, local) = ((o.rules.every / 4).max(Duration::from_millis(200)), o.work.local);
        let served = Served::start(&net, store.clone(), o.upload);
        let keep = Keeper::start(net.clone(), store.clone(), o.rules, o.join);
        if let Some(B::List(l)) = std::fs::read(o.dir.join("nodes")).ok().and_then(|b| B::decode(&b).ok()) { keep.recall(l.iter().filter_map(|c| Card::read(c).ok()).collect()); }
        let dht = o.dht.then(|| Dht::start(&net, Some(o.dir.join("dht")), o.routers));
        let gather = dht.clone().map(|d| Gather::start(net.clone(), store.clone(), d, o.work, o.dir.join("dead"), keep.rest.clone()));
        if let Some(g) = &gather { let _ = served.gather.set(g.clone()); let _ = keep.gather.set(g.clone()); }
        let social = Social::start(net.clone(), store.clone(), dht.clone(), o.dir.clone(), every, local)?;
        if let Some(g) = &gather { let _ = social.gather.set(g.clone()); }
        let _ = (served.social.set(social.clone()), keep.social.set(social.clone()));
        let mirrors = o.mirrors.clone();
        let others = Mirrors::start(&net, dht.clone(), o.dir.join("mirrors"), !mirrors.is_empty(), every * 40, local);
        let _ = served.mirrors.set(others.clone());
        let publisher = o.publish.map(|p| Publisher::new(store.clone(), others.clone(), p, key(&o.dir, "copy.key")?, o.dir.join("published"), local, &o.way)).transpose()?.map(Arc::new);
        let (w, near, b, addr) = whole(o.mirrors, others.clone(), o.dir.join("circle.bin"), o.way.clone());
        // records are taken only from a copy that the application gave: a stranger's must not keep a new node waiting
        if !mirrors.is_empty() { let _ = keep.bulk.set(b); }
        let mut ask = Asker::new(net.clone(), Some(w));
        ask.near_whole = Some(near);
        ask.addr_whole = Some(addr);
        ask.whole_on = others.on.clone();
        ask.own = Some(store.clone());
        let n = Arc::new(Node { ask, net, store, keep, dht, gather, social, mirrors, others, published: Default::default(), dir: o.dir, stop: Default::default(), served });
        if let Some(p) = publisher {
            let w = Arc::downgrade(&n);
            tokio::spawn(async move { let mut told = None::<std::time::Instant>; let mut last = None::<std::time::Instant>; loop {
                let Some(n) = w.upgrade() else { return };
                if n.stop.load(Relaxed) { return; }
                if last.is_none_or(|t| t.elapsed() >= p.every()) {
                    match p.once().await { Ok(true) => { last = Some(std::time::Instant::now()); *n.published.lock().unwrap() = None; } Ok(false) => {} Err(e) => *n.published.lock().unwrap() = Some(format!("{e:#}")) }
                }
                // the DHT forgets in half an hour
                if let (Some(_), Some(d)) = (last, &n.dht) { if told.is_none_or(|t| t.elapsed() > Duration::from_secs(1500)) { d.offer(n.others.docs()); d.find(crate::mirrors::place(), true, Duration::from_secs(8)).await; told = Some(std::time::Instant::now()); } }
                drop(n);
                tokio::time::sleep((p.every() / 20).clamp(Duration::from_millis(200), Duration::from_secs(60))).await;
            } });
        }
        if n.dht.is_some() {
            let w = Arc::downgrade(&n);
            tokio::spawn(async move { let mut wait = 5; loop {
                let Some(n) = w.upgrade() else { return };
                if n.stop.load(Relaxed) { return; }
                // needed only for the entry: everything else is learnt from neighbours
                if n.net.peers().len() < 4 { n.enter().await; } else { wait = 60; }
                drop(n);
                tokio::time::sleep(Duration::from_secs(wait)).await;
                wait = (wait * 2).min(300);
            } });
            let w = Arc::downgrade(&n);
            tokio::spawn(async move { let mut last = (vec![], std::time::Instant::now()); loop {
                let Some(n) = w.upgrade() else { return };
                if n.stop.load(Relaxed) { return; }
                let a = areas(n.store.seg());
                // DHT nodes forget in half an hour
                if !a.is_empty() && (a != last.0 || last.1.elapsed() > Duration::from_secs(1500)) {
                    let mut keys: Vec<[u8; 20]> = a.iter().map(|m| area(*m)).collect();
                    if n.keep.known() < SMALL { keys.insert(0, meeting()); }
                    for k in keys { let found = n.dht.as_ref().unwrap().find(k, true, Duration::from_secs(8)).await; if n.net.peers().len() < 4 { for x in found { n.keep.add(x); } } }
                    last = (a, std::time::Instant::now());
                }
                drop(n);
                tokio::time::sleep(Duration::from_secs(if last.0.is_empty() { 1 } else { 10 })).await;
            } });
        }
        let w = Arc::downgrade(&n);
        tokio::spawn(async move { loop {
            tokio::time::sleep(Duration::from_secs(300)).await;
            let Some(n) = w.upgrade() else { return };
            if n.stop.load(Relaxed) { return; }
            n.save();
        } });
        let w = Arc::downgrade(&n);
        // searches leave holes in memory that nobody returns
        tokio::spawn(async move { while w.upgrade().is_some_and(|n| !n.stop.load(Relaxed)) { tokio::time::sleep(Duration::from_secs(30)).await; let _ = tokio::task::spawn_blocking(crate::store::trim).await; } });
        if o.open {
            let (w, way) = (Arc::downgrade(&n), o.way);
            tokio::spawn(async move { loop {
                let Some(port) = w.upgrade().filter(|n| !n.stop.load(Relaxed)).map(|n| n.net.port()) else { return };
                if let Ok((a, _)) = bdx_net::router::open(&way, port).await { if let Some(n) = w.upgrade() { n.net.add_addr(a); } }
                tokio::time::sleep(Duration::from_secs(bdx_net::router::LEASE as u64 / 2)).await;
            } });
        }
        Ok(n)
    }

    /// Looks for anyone at all: a few areas at random.
    async fn enter(&self) {
        let d = self.dht.as_ref().unwrap();
        let mut run = tokio::task::JoinSet::new();
        for i in 0..9 { let d = d.clone(); let k = if i == 0 { meeting() } else { area(rand::random()) }; run.spawn(async move { d.find(k, false, Duration::from_secs(6)).await }); }
        while let Some(r) = run.join_next().await { for a in r.unwrap_or_default().into_iter().take(16) { self.keep.add(a); } }
    }

    fn save(&self) {
        let c = self.keep.worth();
        if c.is_empty() { return; }
        let (p, t) = (self.dir.join("nodes"), self.dir.join("nodes.new"));
        if std::fs::write(&t, B::List(c.iter().map(|c| c.encode()).collect()).encode()).is_ok() { let _ = std::fs::rename(t, p); }
    }

    pub async fn find(&self, text: &str, limit: usize) -> Answer { self.ask.search(text, limit, None).await.0 }

    pub fn stop(&self) {
        self.stop.store(true, Relaxed);
        self.save();
        if let Some(d) = &self.dht { d.save(); }
        if let Some(g) = &self.gather { g.stop(); }
        self.social.stop();
        self.others.stop();
        self.keep.stop();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn where_announced() {
        assert_eq!(areas(Seg { from: 65400, len: 400 }), vec![0]);
        assert_eq!(areas(Seg { from: 0, len: 65536 }), vec![16, 48, 80, 112, 144, 176, 208, 240]);
        assert_eq!(areas(Seg { from: 256, len: 768 }), vec![1, 2, 3]);
        assert!(areas(Seg::default()).is_empty());
    }
}
