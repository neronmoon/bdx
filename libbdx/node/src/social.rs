//! Releases, chats and subscriptions between nodes: who keeps them, how they spread, how the news gets to those who asked for it.
use crate::ask::cover;
use crate::docs::{put_keys, put_lines, read_keys, read_lines, Doc, Docs, Kind, Put};
use crate::release::{Msg, Release, Want};
use crate::serve::common;
use crate::store::{part_of, Ih, Store};
use crate::wire;
use anyhow::{bail, ensure, Context, Result};
use bdx_index::bencode::B;
use bdx_index::build::Tor;
use bdx_index::search::{Hit, Query};
use bdx_net::{Dht, Id, Net, Peer, Refusal, Seg};
use rand::seq::SliceRandom;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime};
use tokio::sync::broadcast;

const WAIT: Duration = Duration::from_secs(5);
/// A chat that nobody opens, a release without torrents.
const MONTH: u64 = 30 * 86400;
/// Subscriptions of one neighbour, and how long one lives without being renewed.
const EACH: usize = 50;
const HOUR: u64 = 3600;
/// When torrents came is remembered for so many of them.
const RECENT: usize = 200_000;
const EVENTS: usize = 1000;

pub fn now() -> u64 { SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).map_or(0, |d| d.as_secs()) }

/// What one may be told about.
#[derive(Clone, Debug)]
pub enum Topic { Torrents(Query), Releases(Want), Chat(Ih) }

impl Topic {
    pub fn encode(&self) -> B { match self { Topic::Torrents(q) => wire::query(q), Topic::Releases(w) => w.encode(), Topic::Chat(to) => B::dict([("in", B::str("message")), ("to", B::str(to))]) } }
    pub fn read(b: &B) -> Result<Topic> {
        Ok(match b.get("in").and_then(|i| i.text()) {
            Some("torrent") => Topic::Torrents(wire::read_query(b)?),
            Some("release") => Topic::Releases(Want::read(b)?),
            Some("message") => Topic::Chat(b.get("to").and_then(|t| t.bytes()).context("no to")?.try_into()?),
            _ => bail!("no such documents"),
        })
    }
    /// Whose word is needed: everyone's, or that of those who keep one place.
    fn parts(&self) -> Seg { match self { Topic::Releases(Want { key: Some(k), .. }) | Topic::Chat(k) => Seg { from: part_of(k), len: 1 }, _ => Seg { from: 0, len: 65536 } } }
}

#[derive(Clone, Debug)]
pub enum News { Torrent(Hit), Release(Release), Msg(Msg), /// a message was hidden or taken back
    Mark(Kind, Ih) }

#[derive(Clone, Debug)]
pub struct Event { pub no: u64, pub sid: u64, pub news: News }

/// Someone else's subscription.
struct Theirs { topic: Topic, parts: Seg, until: u64 }

/// Ours; from whom each part of the circle is awaited and until when.
struct Ours { topic: Topic, from: Vec<(Id, Seg, u64)>, /// when everything was covered the last time
    good: u64 }

#[derive(Default)]
struct Told { had: HashSet<[u8; 8]>, order: VecDeque<[u8; 8]>, events: VecDeque<Event>, no: u64 }

pub struct Social {
    net: Arc<Net>, store: Arc<Store>, pub docs: Arc<Docs>, dht: Option<Arc<Dht>>, dir: PathBuf,
    /// Asks the torrents themselves.
    pub gather: std::sync::OnceLock<Arc<crate::gather::Gather>>,
    /// Between looks at our own subscriptions.
    pub every: Duration,
    /// Peers at home addresses count; only for tests.
    pub local: bool,
    theirs: Mutex<HashMap<(Id, u64), Theirs>>,
    ours: Mutex<HashMap<u64, Ours>>,
    told: Mutex<Told>,
    pub events: broadcast::Sender<Event>,
    recent: Mutex<VecDeque<(u64, Ih)>>,
    /// Releases without a single torrent left: since when.
    empty: Mutex<HashMap<Ih, u64>>,
    rt: tokio::runtime::Handle,
    stop: AtomicBool,
}

fn hash8(b: &[u8]) -> [u8; 8] { use sha2::Digest; sha2::Sha256::digest(b)[..8].try_into().unwrap() }

fn hit_of(t: &Tor, q: &Query) -> Option<Hit> {
    let g = t.group();
    let m = q.matches(&g);
    if m.is_empty() { return None; }
    Some(Hit { ih: g.ih, tid: 0, name: g.name, plen: g.plen, size: g.size, time: g.time, total: g.total, peers: g.peers, files: m.into_iter().take(64).map(|i| g.files[i].clone()).collect() })
}

impl Social {
    pub fn start(net: Arc<Net>, store: Arc<Store>, dht: Option<Arc<Dht>>, dir: PathBuf, every: Duration, local: bool) -> Result<Arc<Social>> {
        let docs = Arc::new(Docs::open(&dir.join("docs"))?);
        let recent = std::fs::read(dir.join("recent")).unwrap_or_default().chunks_exact(28).map(|c| (u64::from_le_bytes(c[..8].try_into().unwrap()), c[8..].try_into().unwrap())).collect();
        let mut ours = HashMap::new();
        if let Some(B::List(l)) = std::fs::read(dir.join("subs")).ok().and_then(|b| B::decode(&b).ok()) {
            for x in &l { if let (Some(sid), Some(good), Some(Ok(topic))) = (x.get("sid").and_then(|n| n.int()), x.get("good").and_then(|n| n.int()), x.get("q").map(Topic::read)) { ours.insert(sid as u64, Ours { topic, from: vec![], good: good as u64 }); } }
        }
        let s = Arc::new(Social { net, store, docs, dht, dir, gather: Default::default(), every, local, theirs: Default::default(), ours: Mutex::new(ours), told: Default::default(), events: broadcast::channel(EVENTS).0, recent: Mutex::new(recent), empty: Default::default(), rt: tokio::runtime::Handle::current(), stop: Default::default() });
        let w = Arc::downgrade(&s);
        let _ = s.store.tell.set(Box::new(move |t| if let Some(s) = w.upgrade() { s.came(t); }));
        let w = Arc::downgrade(&s);
        tokio::spawn(async move { loop {
            { let Some(s) = w.upgrade() else { return }; if s.stop.load(Relaxed) { return; } s.renew().await; }
            tokio::time::sleep(every).await;
        } });
        let w = Arc::downgrade(&s);
        tokio::spawn(async move { loop {
            tokio::time::sleep(Duration::from_secs(1800)).await;
            let Some(s) = w.upgrade() else { return };
            if s.stop.load(Relaxed) { return; }
            let _ = s.tidy().await;
        } });
        Ok(s)
    }

    pub fn stop(&self) { self.stop.store(true, Relaxed); self.save(); }

    fn save(&self) {
        let put = |n: &str, b: Vec<u8>| { let (p, t) = (self.dir.join(n), self.dir.join(format!("{n}.new"))); if std::fs::write(&t, b).is_ok() { let _ = std::fs::rename(t, p); } };
        put("recent", self.recent.lock().unwrap().iter().flat_map(|r| r.0.to_le_bytes().into_iter().chain(r.1)).collect());
        put("subs", B::List(self.ours.lock().unwrap().iter().map(|(sid, o)| B::dict([("good", B::Int(o.good as i64)), ("q", o.topic.encode()), ("sid", B::Int(*sid as i64))])).collect()).encode());
    }

    fn holders(&self, part: u16) -> Vec<Arc<Peer>> { let mut v: Vec<Arc<Peer>> = self.net.peers().into_iter().filter(|p| p.card().seg.has(part)).collect(); v.shuffle(&mut rand::thread_rng()); v }

    // ---- what others ask for

    pub async fn answer(self: &Arc<Self>, p: &Arc<Peer>, q: &str, b: &B) -> Result<B, Refusal> {
        let bytes = |k: &str| b.get(k).and_then(|x| x.bytes()).ok_or_else(|| Refusal::Bad(format!("no {k}")));
        let n = |k: &str| b.get(k).and_then(|x| x.int()).unwrap_or(0).max(0) as u64;
        let id = |k: &str| -> Result<Ih, Refusal> { bytes(k)?.try_into().map_err(Refusal::bad) };
        let seg = |k: &str| -> Result<Seg, Refusal> { Seg::read(b.get(k).ok_or(Refusal::Bad("no parts".into()))?).map_err(Refusal::bad) };
        let docs = |v: Vec<(Kind, B)>| { let mut size = 0; B::dict([("docs", B::List(v.into_iter().take_while(|d| { let first = size == 0; size += d.1.encode().len(); first || size < 8 << 20 }).map(|(k, d)| B::List(vec![B::str(k.name()), d])).collect()))]) };
        let own = |e: anyhow::Error| { let _ = e; Refusal::Busy };
        match q {
            "releases" => {
                let w = Want::read(b.get("what").ok_or(Refusal::Bad("no what".into()))?).map_err(Refusal::bad)?;
                let parts = common(seg("parts")?, self.store.seg());
                if parts.len == 0 { return Err(Refusal::NotMine); }
                let (d, k) = (self.docs.clone(), n("k").clamp(1, 100) as usize);
                let v = tokio::task::spawn_blocking(move || d.find(&w, parts, k, 0)).await.map_err(|_| Refusal::Busy)?.map_err(own)?;
                let mut r = docs(v.into_iter().map(|r| (Kind::Release, r.doc)).collect());
                r.set("parts", parts.encode());
                Ok(r)
            }
            "put" => {
                let kind = b.get("kind").and_then(|k| k.text()).and_then(Kind::read).ok_or(Refusal::Bad("an unknown kind".into()))?;
                let raw = b.get("doc").ok_or(Refusal::Bad("no doc".into()))?.clone();
                let d = tokio::task::spawn_blocking(move || Doc::read(kind, raw)).await.map_err(|_| Refusal::Busy)?.map_err(Refusal::bad)?;
                if !self.store.seg().has(d.part()) { return Err(Refusal::NotMine); }
                // from its author, not from another holder
                let first = b.get("fwd").is_none();
                self.may(p, &d, first).await?;
                // one word against another: the torrent decides
                let r = if matches!(d, Doc::About { .. }) && first { self.docs.settle(&d, true, now()).map_err(own)? } else { self.keep(&d).map_err(own)? };
                if r == Put::Old && !first && matches!(d, Doc::About { .. }) { self.judge(d.clone()); }
                if first && matches!(r, Put::New | Put::Updated) { self.spread(&d, Some(p.id)); }
                Ok(B::dict([("r", B::str(match r { Put::Old => "old", _ => "ok" }))]))
            }
            "msgs" => {
                let to = id("to")?;
                if !self.store.seg().has(part_of(&to)) { return Err(Refusal::NotMine); }
                let t = now();
                let since = if b.get("ago").is_some() { t.saturating_sub(n("ago")) } else { 0 };
                Ok(docs(self.docs.chat(&to, since, t).map_err(own)?))
            }
            "read" => Ok(B::dict([("t", B::Int(now().saturating_sub(self.docs.last_read(&id("to")?)) as i64))])),
            "dsync" => {
                let parts = common(seg("parts")?, self.store.seg());
                let s = self.docs.sums(parts);
                Ok(if bytes("root")? == hash8(&s.concat()) { B::dict([("parts", parts.encode())]) } else { B::dict([("parts", parts.encode()), ("sums", B::Bytes(s.concat()))]) })
            }
            "dlist" => Ok(B::dict([("lines", put_lines(&self.docs.lines(n("part") as u16)))])),
            "dget" => { let k = read_keys(bytes("keys")?).map_err(Refusal::bad)?; if k.len() > 1000 { return Err(Refusal::Bad("too many keys".into())); } Ok(docs(self.docs.get(n("part") as u16, &k).map_err(own)?)) }
            "sub" => {
                let topic = Topic::read(b.get("what").ok_or(Refusal::Bad("no what".into()))?).map_err(Refusal::bad)?;
                let (sid, parts) = (n("sid"), common(seg("parts")?, self.store.seg()));
                if parts.len == 0 { return Err(Refusal::NotMine); }
                let t = now();
                {
                    let mut m = self.theirs.lock().unwrap();
                    m.retain(|_, x| x.until > t);
                    if !m.contains_key(&(p.id, sid)) && m.keys().filter(|k| k.0 == p.id).count() >= EACH { return Err(Refusal::Busy); }
                    m.insert((p.id, sid), Theirs { topic: topic.clone(), parts, until: t + HOUR });
                }
                let since = t.saturating_sub(n("ago"));
                let (s, p) = (self.clone(), p.clone());
                tokio::task::spawn_blocking(move || for d in s.missed(&topic, parts, since).unwrap_or_default() { s.send(p.clone(), sid, d); });
                Ok(B::dict([("parts", parts.encode())]))
            }
            "unsub" => { self.theirs.lock().unwrap().remove(&(p.id, n("sid"))); Ok(B::dict([])) }
            "event" => { let l = b.get("doc").and_then(|d| d.list()).filter(|l| l.len() == 2).ok_or(Refusal::Bad("no doc".into()))?; self.heard(n("sid"), &l[0], &l[1]).map_err(Refusal::bad)?; Ok(B::dict([])) }
            _ => Err(Refusal::Bad(format!("no such request: {q}"))),
        }
    }

    /// Is this neighbour allowed to put it here?
    async fn may(&self, p: &Peer, d: &Doc, first: bool) -> Result<(), Refusal> {
        let no = |t: &str| Err(Refusal::Bad(t.into()));
        match d {
            Doc::Msg(m) => {
                let card = self.docs.author(&m.to);
                if card.is_none() && self.store.has(&m.to).is_none() { return no("nothing to talk about"); }
                if card.as_ref().is_some_and(|c| c.0 == m.k) || !first { return Ok(()); }
                let ih = match &card { Some(c) => match m.via { Some(v) if c.1.contains(&v) => v, _ => return no("not of this release") }, None => m.to };
                // whoever writes must be among the peers
                let Some(dht) = &self.dht else { return Err(Refusal::NotMine) };
                let ip = p.addr().ip();
                if dht.find(ih, false, Duration::from_secs(8)).await.iter().any(|a| a.ip() == ip || self.local) { Ok(()) } else { no("only those who download it may write") }
            }
            Doc::About { ih, d, .. } => {
                if self.store.has(ih).is_none() { return no("no such torrent here"); }
                if !first { return Ok(()); }
                let Some(g) = self.gather.get() else { return Err(Refusal::NotMine) };
                match g.says(*ih).await { Some(s) if s == Some(*d) => Ok(()), Some(_) => no("the torrent does not name this text"), None => Err(Refusal::Busy) }
            }
            Doc::Hide { to, k, .. } => match self.docs.author(to) { Some(c) if c.0 == *k => Ok(()), Some(_) => no("not the author of the release"), None => Err(Refusal::NotMine) },
            _ => Ok(()),
        }
    }

    /// Keeps a document and tells those who wait for it.
    fn keep(self: &Arc<Self>, d: &Doc) -> Result<Put> {
        let r = self.docs.put(d, now())?;
        if matches!(r, Put::New | Put::Updated) {
            let part = d.part();
            let words = if let Doc::Release(r) = d { r.words() } else { Default::default() };
            self.tell(part, |t| match (t, d) {
                (Topic::Releases(w), Doc::Release(r)) => w.matches(r, |x| words.contains(x)),
                (Topic::Chat(c), Doc::Msg(m)) => *c == m.to,
                (Topic::Chat(c), Doc::Del { to, .. } | Doc::Hide { to, .. }) => c == to,
                _ => false,
            }, |_| Some((d.kind().name().to_string(), d.b().clone())));
        }
        Ok(r)
    }

    /// Two texts of one torrent: finds out in the background which is true.
    fn judge(self: &Arc<Self>, d: Doc) {
        let (Some(g), Doc::About { ih, d: h, .. }) = (self.gather.get().cloned(), &d) else { return };
        let (me, ih, h) = (self.clone(), *ih, *h);
        self.rt.spawn(async move { if let Some(s) = g.says(ih).await { let _ = me.docs.settle(&d, s == Some(h), now()); } });
    }

    fn spread(&self, d: &Doc, but: Option<Id>) {
        for p in self.holders(d.part()).into_iter().filter(|p| Some(p.id) != but) {
            let b = B::dict([("doc", d.b().clone()), ("fwd", B::Int(1)), ("kind", B::str(d.kind().name()))]);
            tokio::spawn(async move { let _ = p.ask("put", b, Duration::from_secs(20)).await; });
        }
    }

    fn tell(self: &Arc<Self>, part: u16, fits: impl Fn(&Topic) -> bool, doc: impl Fn(&Topic) -> Option<(String, B)>) {
        let t = now();
        let to: Vec<(Id, u64, Topic)> = self.theirs.lock().unwrap().iter().filter(|(_, x)| x.until > t && x.parts.has(part) && fits(&x.topic)).map(|(k, x)| (k.0, k.1, x.topic.clone())).collect();
        for (id, sid, topic) in to { if let (Some(p), Some(d)) = (self.net.peer(&id), doc(&topic)) { self.send(p, sid, d); } }
        let mine: Vec<(u64, Topic)> = self.ours.lock().unwrap().iter().filter(|x| fits(&x.1.topic)).map(|x| (*x.0, x.1.topic.clone())).collect();
        for (sid, topic) in mine { if let Some((k, d)) = doc(&topic) { let _ = self.heard(sid, &B::str(k), &d); } }
    }

    fn send(&self, p: Arc<Peer>, sid: u64, d: (String, B)) {
        let b = B::dict([("doc", B::List(vec![B::str(d.0), d.1])), ("sid", B::Int(sid as i64))]);
        // may be called from a thread of the store
        self.rt.spawn(async move { for i in 0..3 { if p.ask("event", b.clone(), WAIT).await.is_ok() || !p.alive() { return; } tokio::time::sleep(Duration::from_secs(1 << i)).await; } });
    }

    /// A new torrent has got into the store.
    fn came(self: &Arc<Self>, t: &Tor) {
        // a place that we are only filling: these are not news
        if !self.store.ready().has(part_of(&t.ih)) { return; }
        { let mut r = self.recent.lock().unwrap(); r.push_back((now(), t.ih)); if r.len() > RECENT { r.pop_front(); } }
        self.tell(part_of(&t.ih), |x| matches!(x, Topic::Torrents(q) if hit_of(t, q).is_some()), |x| if let Topic::Torrents(q) = x { Some(("torrent".into(), wire::hit(&hit_of(t, q)?))) } else { None });
    }

    /// What came since then and fits.
    fn missed(&self, topic: &Topic, parts: Seg, since: u64) -> Result<Vec<(String, B)>> {
        Ok(match topic {
            Topic::Torrents(q) => {
                let r: Vec<Ih> = self.recent.lock().unwrap().iter().rev().take_while(|r| r.0 >= since).filter(|r| parts.has(part_of(&r.1))).map(|r| r.1).collect();
                let mut v = vec![];
                for ih in r { if v.len() >= EVENTS { break; } if let Some(h) = self.store.get(&ih)?.and_then(|t| hit_of(&t, q)) { v.push(("torrent".into(), wire::hit(&h))); } }
                v
            }
            Topic::Releases(w) => self.docs.find(w, parts, EVENTS, since)?.into_iter().map(|r| ("release".into(), r.doc)).collect(),
            Topic::Chat(to) => self.docs.chat(to, since, now())?.into_iter().map(|(k, b)| (k.name().into(), b)).collect(),
        })
    }

    // ---- what we want ourselves

    /// Finds out about everything new that fits; lives through restarts.
    pub fn subscribe(self: &Arc<Self>, topic: Topic) -> u64 {
        let sid = rand::random::<u32>() as u64;
        self.ours.lock().unwrap().insert(sid, Ours { topic, from: vec![], good: now() });
        self.save();
        let s = self.clone();
        tokio::spawn(async move { s.renew().await });
        sid
    }

    pub fn unsubscribe(&self, sid: u64) {
        let Some(o) = self.ours.lock().unwrap().remove(&sid) else { return };
        self.save();
        for (id, ..) in o.from { if let Some(p) = self.net.peer(&id) { tokio::spawn(async move { let _ = p.ask("unsub", B::dict([("sid", B::Int(sid as i64))]), WAIT).await; }); } }
    }

    pub fn subscriptions(&self) -> Vec<(u64, Topic)> { self.ours.lock().unwrap().iter().map(|x| (*x.0, x.1.topic.clone())).collect() }
    /// Events after this number, of those that are still remembered.
    pub fn since(&self, no: u64) -> Vec<Event> { self.told.lock().unwrap().events.iter().filter(|e| e.no > no).cloned().collect() }

    /// Asks someone for every part of the circle that nobody watches for us now.
    async fn renew(self: &Arc<Self>) {
        let t = now();
        let peers: Vec<(Arc<Peer>, Seg, Duration)> = self.net.peers().into_iter().map(|p| { let (s, r) = (p.card().seg, p.rtt()); (p, s, r) }).filter(|x| x.1.len > 0).collect();
        let own = self.store.ready();
        let list: Vec<(u64, Topic, Vec<Seg>, u64)> = {
            let mut m = self.ours.lock().unwrap();
            m.iter_mut().map(|(sid, o)| {
                o.from.retain(|f| f.2 > t + HOUR / 6 && self.net.peer(&f.0).is_some());
                let all = o.topic.parts();
                let mut open = vec![];
                let mut run: Option<Seg> = None;
                for i in 0..all.len {
                    let p = all.from.wrapping_add(i as u16);
                    if own.has(p) || o.from.iter().any(|f| f.1.has(p)) { open.extend(run.take()); } else if let Some(r) = &mut run { r.len += 1; } else { run = Some(Seg { from: p, len: 1 }); }
                }
                open.extend(run);
                if open.is_empty() { o.good = t; }
                (*sid, o.topic.clone(), open, o.good)
            }).collect()
        };
        for (sid, topic, open, good) in list {
            let mut run = tokio::task::JoinSet::new();
            for (p, s) in open.into_iter().flat_map(|s| cover(&peers, s, &HashSet::new()).0) {
                // an hour more than needed: news does not come to all at once
                let b = B::dict([("ago", B::Int((t.saturating_sub(good) + HOUR) as i64)), ("parts", s.encode()), ("sid", B::Int(sid as i64)), ("what", topic.encode())]);
                run.spawn(async move { let r = p.ask("sub", b, WAIT).await.ok()?; Some((p.id, Seg::read(r.get("parts")?).ok()?)) });
            }
            // one neighbour watches one stretch: a second request to it would replace the first
            let mut got: HashMap<Id, Seg> = HashMap::new();
            while let Some(r) = run.join_next().await { if let Ok(Some((id, s))) = r { got.insert(id, s); } }
            if let Some(o) = self.ours.lock().unwrap().get_mut(&sid) { for (id, s) in got { o.from.retain(|f| f.0 != id); o.from.push((id, s, t + HOUR)); } }
        }
    }

    /// Something came for one of our subscriptions. It is checked like anything from a stranger.
    fn heard(&self, sid: u64, kind: &B, doc: &B) -> Result<()> {
        let topic = self.ours.lock().unwrap().get(&sid).map(|o| o.topic.clone()).context("no such subscription")?;
        let news = match (kind.text(), &topic) {
            (Some("torrent"), Topic::Torrents(_)) => News::Torrent(wire::read_hit(doc)?),
            (Some("release"), Topic::Releases(w)) => { let r = Release::read(doc.clone())?; let words = r.words(); ensure!(w.matches(&r, |x| words.contains(x)), "not what was asked for"); News::Release(r) }
            (Some("msg"), Topic::Chat(to)) => { let m = Msg::read(doc.clone())?; ensure!(m.to == *to, "another chat"); News::Msg(m) }
            (Some(k @ ("del" | "hide")), Topic::Chat(c)) => { let k = Kind::read(k).unwrap(); match Doc::read(k, doc.clone())? { Doc::Del { to, id, .. } | Doc::Hide { to, id, .. } if to == *c => News::Mark(k, id), _ => bail!("another chat") } }
            _ => bail!("not what was asked for"),
        };
        // the number of peers may differ from one neighbour to another
        let key = hash8(&match &news { News::Torrent(h) => [&sid.to_be_bytes()[..], &h.ih].concat(), _ => [&sid.to_be_bytes()[..], &doc.encode()].concat() });
        let mut t = self.told.lock().unwrap();
        if !t.had.insert(key) { return Ok(()); }
        t.order.push_back(key);
        if t.order.len() > 20_000 { let k = t.order.pop_front().unwrap(); t.had.remove(&k); }
        t.no += 1;
        let e = Event { no: t.no, sid, news };
        t.events.push_back(e.clone());
        if t.events.len() > EVENTS { t.events.pop_front(); }
        drop(t);
        let _ = self.events.send(e);
        Ok(())
    }

    /// Gives a document to those who keep its part; true: someone has taken it.
    async fn give(self: &Arc<Self>, d: Doc) -> Result<()> {
        let part = d.part();
        let mine = self.store.seg().has(part);
        let b = B::dict([("doc", d.b().clone()), ("kind", B::str(d.kind().name()))]);
        let (mut took, mut err) = (0, None);
        // the others decide first: our own node must not be kinder to us than they are
        for p in self.holders(part) {
            match p.ask("put", b.clone(), Duration::from_secs(20)).await {
                Ok(r) if r.get("r").and_then(|r| r.text()) == Some("old") => bail!("there is a newer one"),
                Ok(_) => { took += 1; if took == 3 { break; } }
                Err(e) => if e.downcast_ref::<Refusal>().is_some_and(|r| matches!(r, Refusal::Bad(_))) { if took == 0 { return Err(e); } } else { err = Some(e) },
            }
        }
        if mine {
            if let Doc::About { ih, d: h, .. } = &d {
                if took == 0 { match self.gather.get() { Some(g) => ensure!(g.says(*ih).await.context("nobody shares this torrent now")? == Some(*h), "the torrent does not name this text"), None => bail!("the DHT is off: the torrent cannot be asked") } }
                self.docs.settle(&d, true, now())?;
                return Ok(());
            }
            // the marks of a chat are the business of the author of the release, here too
            if let Doc::Hide { to, k, .. } = &d { ensure!(self.docs.author(to).is_none_or(|a| a.0 == *k), "not the author of the release"); }
            ensure!(self.keep(&d)? != Put::Old, "there is a newer one");
            return Ok(());
        }
        if took > 0 { Ok(()) } else { Err(err.unwrap_or_else(|| anyhow::anyhow!("nobody keeps this place"))) }
    }

    pub async fn publish(self: &Arc<Self>, r: Release) -> Result<()> { self.give(Doc::Release(r)).await }
    /// The text of one torrent, which must name it in info.bdx.d and be shared by someone.
    pub async fn describe(self: &Arc<Self>, ih: Ih, text: &str) -> Result<()> { self.give(Doc::read(Kind::About, B::dict([("ih", B::str(ih)), ("text", B::str(text))]))?).await }
    /// Texts that holders have for a torrent. Whoever has the torrent takes the one whose SHA-256 it names.
    pub async fn about(self: &Arc<Self>, ih: Ih) -> Vec<String> {
        let part = part_of(&ih);
        let mut v: Vec<B> = self.docs.about(&ih).ok().flatten().into_iter().collect();
        let b = B::dict([("keys", put_keys(&[(Kind::About, ih)])), ("part", B::Int(part as i64))]);
        for p in self.holders(part).into_iter().take(3) { if let Ok(r) = p.ask("dget", b.clone(), WAIT).await { v.extend(r.get("docs").and_then(|d| d.list()).unwrap_or(&[]).iter().filter_map(|d| Some(d.list()?.get(1)?.clone()))); } }
        let mut out: Vec<String> = vec![];
        for d in v { if let Ok(Doc::About { ih: i, doc, .. }) = Doc::read(Kind::About, d) { let t = doc.get("text").and_then(|t| t.text()).unwrap_or("").to_string(); if i == ih && !out.contains(&t) { out.push(t); } } }
        out
    }
    pub async fn say(self: &Arc<Self>, m: Msg) -> Result<()> { self.give(Doc::Msg(m)).await }
    pub async fn mark(self: &Arc<Self>, kind: Kind, b: B) -> Result<()> { self.give(Doc::read(kind, b)?).await }

    /// Releases that answer, from the whole circle; and how much of it was asked.
    pub async fn find(self: &Arc<Self>, w: &Want, limit: usize) -> (Vec<Release>, u32) {
        let all = w.key.map_or(Seg { from: 0, len: 65536 }, |k| Seg { from: part_of(&k), len: 1 });
        let mut best: HashMap<Ih, Release> = HashMap::new();
        let mut done = vec![false; 65536];
        let add = |best: &mut HashMap<Ih, Release>, r: Release| { if best.get(&r.id).is_none_or(|b| b.v < r.v) { best.insert(r.id, r); } };
        let own = common(all, self.store.ready());
        for i in 0..own.len { done[own.from.wrapping_add(i as u16) as usize] = true; }
        if own.len > 0 { let (d, w) = (self.docs.clone(), w.clone()); for r in tokio::task::spawn_blocking(move || d.find(&w, own, limit, 0)).await.ok().and_then(|r| r.ok()).unwrap_or_default() { add(&mut best, r); } }
        let mut avoid = HashSet::new();
        for _ in 0..3 {
            let peers: Vec<(Arc<Peer>, Seg, Duration)> = self.net.peers().into_iter().map(|p| { let (s, r) = (p.card().seg, p.rtt()); (p, s, r) }).filter(|x| x.1.len > 0).collect();
            let mut run = tokio::task::JoinSet::new();
            let mut i = 0;
            while i < all.len {
                let p = all.from.wrapping_add(i as u16);
                if done[p as usize] { i += 1; continue; }
                let n = (i..all.len).take_while(|j| !done[all.from.wrapping_add(*j as u16) as usize]).count() as u32;
                for (p, s) in cover(&peers, Seg { from: p, len: n }, &avoid).0 {
                    let b = B::dict([("k", B::Int(limit.min(100) as i64)), ("parts", s.encode()), ("what", w.encode())]);
                    run.spawn(async move { let r = p.ask("releases", b, Duration::from_millis(1500)).await; (p.id, s, r) });
                }
                i += n;
            }
            if run.is_empty() { break; }
            while let Some(r) = run.join_next().await {
                let Ok((id, asked, r)) = r else { continue };
                avoid.insert(id);
                let Some((parts, l)) = r.ok().and_then(|r| Some((common(asked, Seg::read(r.get("parts")?).ok()?), r.get("docs")?.list()?.to_vec()))) else { continue };
                for i in 0..parts.len { done[parts.from.wrapping_add(i as u16) as usize] = true; }
                for d in l { if let Some(r) = d.list().and_then(|d| d.get(1)).and_then(|d| Release::read(d.clone()).ok()) { let words = r.words(); if w.matches(&r, |x| words.contains(x)) { add(&mut best, r); } } }
            }
        }
        let mut v: Vec<Release> = best.into_values().collect();
        v.sort_by_key(|r| (std::cmp::Reverse(r.t), r.id));
        v.truncate(limit);
        (v, (0..all.len).filter(|i| done[all.from.wrapping_add(*i as u16) as usize]).count() as u32)
    }

    pub async fn release(self: &Arc<Self>, id: Ih) -> Option<Release> { self.find(&Want { key: Some(id), ..Default::default() }, 1).await.0.pop() }

    /// Messages of one chat, the oldest first, each with whether the author of the release has hidden it.
    async fn read(self: &Arc<Self>, to: Ih, author: Option<[u8; 32]>) -> Vec<(Msg, bool)> {
        let mut docs: Vec<(Kind, B)> = if self.store.seg().has(part_of(&to)) { self.docs.chat(&to, 0, now()).unwrap_or_default() } else { vec![] };
        let mut run = tokio::task::JoinSet::new();
        for p in self.holders(part_of(&to)).into_iter().take(3) { run.spawn(async move { p.ask("msgs", B::dict([("to", B::str(to))]), WAIT).await }); }
        while let Some(r) = run.join_next().await { if let Ok(Ok(r)) = r { for d in r.get("docs").and_then(|d| d.list()).unwrap_or(&[]) { if let Some([k, d]) = d.list() { if let Some(k) = k.text().and_then(Kind::read) { docs.push((k, d.clone())); } } } } }
        let (mut msgs, mut hidden): (HashMap<Ih, Msg>, HashMap<Ih, (i64, bool)>) = Default::default();
        for (k, d) in docs {
            match Doc::read(k, d) {
                Ok(Doc::Msg(m)) if m.to == to => { msgs.insert(m.id, m); }
                Ok(Doc::Hide { to: t, id, k, on, v, .. }) if t == to && Some(k) == author => { let h = hidden.entry(id).or_insert((v, on)); if v > h.0 { *h = (v, on); } }
                _ => {}
            }
        }
        msgs.into_values().map(|m| { let h = hidden.get(&m.id).is_some_and(|h| h.1); (m, h) }).collect()
    }

    /// The one chat that a person sees: of the release, together with what was said about its torrents.
    pub async fn chat(self: &Arc<Self>, to: Ih) -> Vec<(Msg, bool)> {
        let r = if self.store.has(&to).is_some() { None } else { self.release(to).await };
        let author = r.as_ref().map(|r| r.k);
        let mut all = self.read(to, author).await;
        if let Some(r) = r {
            let mut run = tokio::task::JoinSet::new();
            for ih in r.items.iter().copied().take(50) { let s = self.clone(); run.spawn(async move { s.read(ih, None).await }); }
            while let Some(r) = run.join_next().await { all.extend(r.unwrap_or_default()); }
        }
        all.sort_by_key(|m| (m.0.t, m.0.id));
        all
    }

    // ---- keeping the same as the others

    /// Takes from a neighbour the releases and messages that we lack.
    pub async fn compare(self: &Arc<Self>, p: &Arc<Peer>, what: Seg) -> Result<()> {
        if what.len == 0 { return Ok(()); }
        let r = p.ask("dsync", B::dict([("parts", what.encode()), ("root", B::str(hash8(&self.docs.sums(what).concat())))]), WAIT * 2).await?;
        let Some(sums) = r.get("sums").and_then(|s| s.bytes()) else { return Ok(()) };
        let theirs = Seg::read(r.get("parts").context("no parts")?)?;
        ensure!(common(what, theirs) == theirs && sums.len() == theirs.len as usize * 8, "a broken answer");
        let ours = self.docs.sums(theirs);
        for i in (0..theirs.len).filter(|i| ours[*i as usize] != sums[*i as usize * 8..][..8]) {
            let part = theirs.from.wrapping_add(i as u16);
            let at = |k: B| B::dict([("keys", k), ("part", B::Int(part as i64))]);
            let l = p.ask("dlist", at(B::Int(0)), WAIT * 2).await?;
            let mut want = self.docs.lack(part, &read_lines(l.get("lines").and_then(|l| l.bytes()).context("no lines")?)?);
            // a card before what is said about it
            want.sort_unstable();
            while !want.is_empty() {
                let n = want.len().min(200);
                let r = p.ask("dget", at(put_keys(&want[..n])), WAIT * 4).await?;
                let docs = r.get("docs").and_then(|d| d.list()).unwrap_or(&[]).to_vec();
                if docs.is_empty() { break; }
                let me = self.clone();
                let took = docs.len().min(n);
                tokio::task::spawn_blocking(move || for d in docs {
                    let Some([k, d]) = d.list() else { continue };
                    let Some(Ok(d)) = k.text().and_then(Kind::read).map(|k| Doc::read(k, d.clone())) else { continue };
                    if d.part() != part { continue; }
                    // marks of the author of a release are signed by the author of the release
                    if let Doc::Hide { to, k, .. } = &d { if me.docs.author(to).is_none_or(|a| a.0 != *k) { continue; } }
                    if let (Ok(Put::Old), Doc::About { .. }) = (me.keep(&d), &d) { me.judge(d); }
                }).await?;
                want.drain(..took);
            }
        }
        Ok(())
    }

    /// Chats that nobody reads and releases without torrents leave.
    async fn tidy(self: &Arc<Self>) -> Result<()> {
        let t = now();
        for to in self.docs.unread(t.saturating_sub(MONTH)) {
            // someone may have read it at another holder
            let mut alive = false;
            for p in self.holders(part_of(&to)) { alive |= p.ask("read", B::dict([("to", B::str(to))]), WAIT).await.ok().and_then(|r| r.get("t")?.int()).is_some_and(|a| (a as u64) < MONTH); }
            if alive { self.docs.chat(&to, u64::MAX, t)?; } else { self.docs.remove(&to, t)?; }
        }
        for (ih, seen) in self.docs.abouts() { if seen + 24 * HOUR < t && self.store.ready().has(part_of(&ih)) && self.store.has(&ih).is_none() { self.docs.forget(&ih); } }
        let mut empty = std::mem::take(&mut *self.empty.lock().unwrap());
        let mut still = HashMap::new();
        for (id, items) in self.docs.cards() {
            let mut gone = true;
            for ih in items {
                if self.store.has(&ih).is_some() { gone = false; break; }
                if self.store.ready().has(part_of(&ih)) { continue; }
                let mut sure = false;
                for p in self.holders(part_of(&ih)).into_iter().take(2) { if let Ok(r) = p.ask("have", B::dict([("ih", B::str(ih))]), WAIT).await { sure = r.get("have").and_then(|h| h.bytes()) == Some(&[0]); if !sure { break; } } }
                // it is there, or nobody could tell
                if !sure { gone = false; break; }
            }
            if !gone { continue; }
            let since = empty.remove(&id).unwrap_or(t);
            if t - since > MONTH { self.docs.remove(&id, t)?; } else { still.insert(id, since); }
        }
        *self.empty.lock().unwrap() = still;
        self.docs.tidy(self.store.seg(), t)?;
        self.save();
        Ok(())
    }
}
