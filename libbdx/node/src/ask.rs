//! A search through the network: neighbours whose segments together make the whole circle are asked at once, a copy on a CDN
//! at the same time; for every piece of the circle the first answer counts. Who is silent is asked past.
use crate::store::{part_of, Store};
use crate::wire;
use anyhow::Result;
use bdx_index::bencode::B;
use bdx_index::search::{Hit, Query};
use bdx_net::{Id, Net, Peer, Seg};
use rand::Rng;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::Instant;

/// One node is asked about no more than this, or all queries would go to a few large ones.
const SHARE: u32 = 65536 / 64;
/// Rows of the first answer: most of them do not get to the top anyway.
const ROWS: usize = 3;
const PATIENCE: Duration = Duration::from_secs(4);
const ALONE: Duration = Duration::from_secs(15);
/// A copy that takes longer (ms) is spared for so long.
const SLOW: u32 = 1200;
const SPARE: Duration = Duration::from_millis(400);

/// The whole index elsewhere: a copy on a CDN. Answers with rows and whether there are more.
pub type Whole = Arc<dyn Fn(Query, usize) -> Pin<Box<dyn Future<Output = Result<(Vec<Hit>, bool)>> + Send>> + Send + Sync>;

/// The same copy about words.
pub type NearWhole = Arc<dyn Fn(Vec<String>) -> Pin<Box<dyn Future<Output = Result<Vec<Vec<bdx_index::vary::Near>>>> + Send>> + Send + Sync>;

/// And about the peers of a torrent, for those who want to download it.
pub type AddrWhole = Arc<dyn Fn(crate::store::Ih) -> Pin<Box<dyn Future<Output = Result<Vec<std::net::SocketAddrV4>>> + Send>> + Send + Sync>;

pub struct Asker {
    pub near_whole: Option<NearWhole>,
    pub addr_whole: Option<AddrWhole>,
    pub net: Arc<Net>,
    pub whole: Option<Whole>,
    /// There is a copy to ask: none may be known at first.
    pub whole_on: Arc<AtomicBool>,
    /// Ends the search even if someone is still silent.
    pub limit: Duration,
    /// Of a hundred ranges so many are asked twice, to see whether a node hides something.
    pub doubt: u32,
    /// What this node keeps itself.
    pub own: Option<Arc<Store>>,
    /// How long the copy took lately, in ms; on a slow line it is asked only for what nodes have not answered.
    pace: AtomicU32,
    /// Who was silent lately, and how many times in a row: others are asked first.
    silent: Mutex<HashMap<Id, u32>>,
    count: AtomicU32,
}

#[derive(Clone, Debug, Default)]
pub struct Answer {
    /// By popularity.
    pub hits: Vec<Hit>,
    pub more: bool,
    /// Parts that someone has answered for, of 65536.
    pub checked: u32,
    pub asked: usize, pub again: usize, pub refused: usize,
    /// The whole index answered too.
    pub whole: bool,
}

struct Job { peer: Arc<Peer>, parts: Seg, since: Instant, wait: Duration, late: bool }

/// What a node has shown of its range so far.
struct Seen { peer: Arc<Peer>, parts: Seg, rows: usize, more: bool, last: Option<(u32, [u8; 20])>, busy: bool }

enum Got { Node(usize, Result<B>), Whole(Option<Duration>, Result<(Vec<Hit>, bool)>), Own(Seg, Result<bdx_index::search::Found>), More(usize, usize, Result<B>) }

/// How a row stands in the list: many peers first.
fn rank(peers: u32, ih: &[u8; 20]) -> (std::cmp::Reverse<u32>, [u8; 20]) { (std::cmp::Reverse(peers), *ih) }

struct Circle { done: Vec<bool>, left: u32 }

impl Circle {
    fn mark(&mut self, s: Seg) { for i in 0..s.len { let p = s.from.wrapping_add(i as u16) as usize; if !self.done[p] { self.done[p] = true; self.left -= 1; } } }
    /// Stretches of a range that nobody has answered for.
    fn open(&self, s: Seg) -> Vec<Seg> {
        let mut v: Vec<Seg> = vec![];
        let mut run = false;
        for i in 0..s.len {
            let p = s.from.wrapping_add(i as u16);
            if self.done[p as usize] { run = false; continue; }
            if run { v.last_mut().unwrap().len += 1; } else { v.push(Seg { from: p, len: 1 }); run = true; }
        }
        v
    }
}

/// Neighbours for a range: each next one among those that have the place where the last one ends. The rest: nobody has it.
pub fn cover(peers: &[(Arc<Peer>, Seg, Duration)], s: Seg, avoid: &HashSet<Id>) -> (Vec<(Arc<Peer>, Seg)>, u32) {
    let mut out = vec![];
    let (mut at, mut hole) = (0u32, 0);
    let mut rng = rand::thread_rng();
    while at < s.len {
        let p = s.from.wrapping_add(at as u16);
        // how far each goes from here; near ones and those that go far are likelier
        let can: Vec<(&Arc<Peer>, u32, f64)> = peers.iter().filter(|x| x.1.has(p) && !avoid.contains(&x.0.id)).map(|(x, g, rtt)| {
            let far = (g.len - p.wrapping_sub(g.from) as u32).min(SHARE).min(s.len - at);
            (x, far, far as f64 * far as f64 / (rtt.as_secs_f64() + 0.02))
        }).collect();
        if can.is_empty() {
            // to the next one that begins further on
            let next = peers.iter().filter(|x| x.1.len > 0 && !avoid.contains(&x.0.id)).map(|x| x.1.from.wrapping_sub(p) as u32).filter(|d| *d > 0).min().unwrap_or(65536).min(s.len - at);
            hole += next;
            at += next;
            continue;
        }
        let all: f64 = can.iter().map(|c| c.2).sum();
        let mut r = rng.gen::<f64>() * all;
        let c = can.iter().find(|c| { r -= c.2; r <= 0.0 }).unwrap_or(&can[can.len() - 1]);
        out.push((c.0.clone(), Seg { from: p, len: c.1 }));
        at += c.1;
    }
    (out, hole)
}

impl Asker {
    pub fn new(net: Arc<Net>, whole: Option<Whole>) -> Asker { Asker { near_whole: None, addr_whole: None, net, whole, whole_on: Arc::new(AtomicBool::new(true)), limit: Duration::from_secs(1), doubt: 5, own: None, silent: Default::default(), pace: Default::default(), count: Default::default() } }

    pub async fn find(&self, q: &Query, limit: usize) -> Answer { match caught(self.watch(q, limit, None, false)).await { Some(a) => a, None => self.watch(q, limit, None, true).await } }

    /// The same, and the list as it grows goes to the channel. bare: only the copy is asked, nothing of the node is touched.
    async fn watch(&self, q: &Query, limit: usize, tell: Option<mpsc::UnboundedSender<Vec<Hit>>>, bare: bool) -> Answer {
        let start = Instant::now();
        let mut a = Answer::default();
        if q.terms.is_empty() { return a; }
        let body = wire::query(q);
        let silent = if bare { HashMap::new() } else { self.silent.lock().unwrap().clone() };
        let peers: Vec<(Arc<Peer>, Seg, Duration)> = if bare { vec![] } else { self.net.peers() }.into_iter().map(|p| { let (s, r) = (p.card().seg, p.rtt() + Duration::from_millis(500) * silent.get(&p.id).map_or(0, |n| (*n).min(10))); (p, s, r) }).filter(|x| x.1.len > 0).collect();
        // with nobody but the copy to answer, a late answer is better than none: it may only be opening
        let alone = peers.is_empty() && self.whole.is_some() && self.whole_on.load(Relaxed);
        let end = start + if alone { self.limit.max(ALONE) } else { self.limit };
        let mut run: JoinSet<Got> = JoinSet::new();
        let mut jobs: Vec<Option<Job>> = vec![];
        let mut seen: Vec<Seen> = vec![];
        let mut circle = Circle { done: vec![false; 65536], left: 65536 };
        let mut rows: HashMap<[u8; 20], Hit> = HashMap::new();
        // who was asked about which place: the same question does not go to the same node while there are others
        let mut tried: HashSet<Id> = HashSet::new();
        let ask = |run: &mut JoinSet<Got>, jobs: &mut Vec<Option<Job>>, peer: Arc<Peer>, parts: Seg| {
            let mut b = B::dict([("k", B::Int(ROWS.min(limit) as i64)), ("parts", parts.encode())]);
            b.set("what", body.clone());
            let i = jobs.len();
            let wait = (peer.rtt() * 3 / 2).max(Duration::from_millis(60));
            jobs.push(Some(Job { peer: peer.clone(), parts, since: Instant::now(), wait, late: false }));
            run.spawn(async move { Got::Node(i, peer.ask("find", b, PATIENCE).await) });
        };
        let mut begin = Seg { from: rand::random(), len: 65536 };
        // our own records are the nearest
        if let Some(s) = self.own.as_ref().filter(|s| !bare && s.ready().len > 0) {
            let (s, q, seg) = (s.clone(), q.clone(), s.ready());
            begin = Seg { from: seg.from.wrapping_add(seg.len as u16), len: 65536 - seg.len };
            run.spawn(async move { Got::Own(seg, tokio::task::spawn_blocking(move || s.find(&q, seg, limit)).await.unwrap_or_else(|e| Err(e.into()))) });
        }
        let (first, _) = cover(&peers, begin, &tried);
        for (p, s) in first {
            if rand::thread_rng().gen_range(0..100) < self.doubt {
                for (o, s) in cover(&peers, s, &HashSet::from([p.id])).0 { ask(&mut run, &mut jobs, o, s); a.asked += 1; }
            }
            tried.insert(p.id);
            ask(&mut run, &mut jobs, p, s);
            a.asked += 1;
        }
        let enough = Arc::new(AtomicBool::new(false));
        if let Some(w) = self.whole.as_ref().filter(|_| self.whole_on.load(Relaxed)) {
            // now and then it is tried at once: the line may be better now
            let spare = !peers.is_empty() && self.pace.load(Relaxed) > SLOW && self.count.fetch_add(1, Relaxed) % 20 != 19;
            let (w, q, enough) = (w.clone(), q.clone(), enough.clone());
            run.spawn(async move {
                if spare { tokio::time::sleep(self::SPARE).await; if enough.load(Relaxed) { return Got::Whole(None, Err(anyhow::anyhow!("not needed"))); } }
                let t = Instant::now();
                let r = w(q, limit).await;
                Got::Whole(Some(t.elapsed()), r)
            });
        }
        loop {
            // the first rows of a node may all be at the top: then it has to show more
            if rows.len() >= limit || circle.left == 0 {
                let mut top: Vec<_> = rows.values().map(|h| rank(h.peers, &h.ih)).collect();
                top.sort_unstable();
                let edge = top.get(limit - 1).copied();
                for (i, s) in seen.iter_mut().enumerate() {
                    if s.busy || !s.more || a.whole || s.rows >= limit || edge.is_some_and(|e| s.last.is_some_and(|l| rank(l.0, &l.1) > e)) { continue; }
                    s.busy = true;
                    let (peer, skip) = (s.peer.clone(), s.rows);
                    let mut b = B::dict([("k", B::Int((limit - skip) as i64)), ("parts", s.parts.encode()), ("skip", B::Int(skip as i64))]);
                    b.set("what", body.clone());
                    run.spawn(async move { Got::More(i, skip, peer.ask("find", b, PATIENCE).await) });
                }
            }
            let now = Instant::now();
            enough.store(circle.left == 0, Relaxed);
            // done: every place is answered for and nobody owes us rows for the top
            if a.whole && circle.left == 0 || circle.left == 0 && !seen.iter().any(|s| s.busy) || run.is_empty() || now >= end { break; }
            let wake = jobs.iter().flatten().filter(|j| !j.late).map(|j| j.since + j.wait).min().unwrap_or(end).min(end);
            let got = tokio::select! { g = run.join_next() => g, _ = tokio::time::sleep_until(wake) => None };
            let mut redo: Vec<Seg> = vec![];
            match got {
                Some(Ok(Got::Node(i, r))) => {
                    let Some(j) = jobs[i].take() else { continue };
                    if r.is_ok() { self.silent.lock().unwrap().remove(&j.peer.id); }
                    match r.ok().and_then(|r| Some((Seg::read(r.get("parts")?).ok()?, self.rows(&r, j.parts, &mut rows), r))) {
                        Some((parts, Some((n, last)), r)) => {
                            circle.mark(crate::serve::common(j.parts, parts));
                            seen.push(Seen { peer: j.peer, parts, rows: n, more: r.get("more").and_then(|m| m.int()) == Some(1), last, busy: false });
                            // it keeps less than its card said
                            if parts != j.parts { redo.push(j.parts); }
                        }
                        _ => { a.refused += 1; redo.push(j.parts); }
                    }
                    if let Some(t) = &tell { let _ = t.send(top(&rows, limit)); }
                }
                Some(Ok(Got::More(i, skip, r))) => {
                    seen[i].busy = false;
                    match r.ok().and_then(|r| Some((self.rows(&r, seen[i].parts, &mut rows)?, r.get("more").and_then(|m| m.int()) == Some(1)))) {
                        Some(((n, last), more)) => { let s = &mut seen[i]; s.rows = skip + n; s.more = more && n > 0; if last.is_some() { s.last = last; } }
                        // others may still have it, but the first rows are here already
                        None => { seen[i].more = false; a.more = true; }
                    }
                    if let Some(t) = &tell { let _ = t.send(top(&rows, limit)); }
                }
                Some(Ok(Got::Own(seg, r))) => match r {
                    Ok(f) => {
                        circle.mark(seg);
                        a.more |= f.more;
                        for h in f.hits { rows.entry(h.ih).and_modify(|x| x.peers = x.peers.max(h.peers)).or_insert(h); }
                        if let Some(t) = &tell { let _ = t.send(top(&rows, limit)); }
                    }
                    Err(_) => redo.push(seg),
                },
                Some(Ok(Got::Whole(took, Ok((v, more))))) => {
                    if let Some(t) = took { let p = self.pace.load(Relaxed); let t = t.as_millis() as u32; self.pace.store(if p == 0 { t } else { (p * 3 + t) / 4 }, Relaxed); }
                    a.whole = true;
                    a.more |= more;
                    for h in v { rows.entry(h.ih).and_modify(|x| x.peers = x.peers.max(h.peers)).or_insert(h); }
                    if let Some(t) = &tell { let _ = t.send(top(&rows, limit)); }
                    // fresh rows may still come from nodes, but nobody is waited for longer than usual
                    if jobs.iter().flatten().all(|j| j.late) { break; }
                }
                _ => {}
            }
            let now = Instant::now();
            for j in jobs.iter_mut().flatten() { if !j.late && now >= j.since + j.wait { j.late = true; redo.push(j.parts); let mut s = self.silent.lock().unwrap(); if s.len() > 5000 { s.clear(); } *s.entry(j.peer.id).or_default() += 1; } }
            if a.whole { if jobs.iter().flatten().all(|j| j.late) { break; } continue; }
            for s in redo {
                for s in circle.open(s) {
                    let (mut v, hole) = cover(&peers, s, &tried);
                    // nobody new: those who were asked before may have lost the packet
                    if hole > 0 { let late: HashSet<Id> = HashSet::new(); v = cover(&peers, s, &late).0; }
                    for (p, s) in v {
                        if a.again >= a.asked * 2 + 50 { break; }
                        tried.insert(p.id);
                        ask(&mut run, &mut jobs, p, s);
                        a.again += 1;
                    }
                }
            }
        }
        a.more |= seen.iter().any(|s| s.more) || rows.len() > limit;
        a.checked = if a.whole { 65536 } else { 65536 - circle.left };
        a.hits = top(&rows, limit);
        // it has not come in time: that says something about the line too
        if self.whole.is_some() && self.whole_on.load(Relaxed) && !a.whole && start.elapsed() >= self.limit { let p = self.pace.load(Relaxed); self.pace.store((p * 3 + 2 * self.limit.as_millis() as u32) / 4, Relaxed); }
        // answers on their way are of no use to anyone
        run.abort_all();
        a
    }

    /// The query as a person typed it: when little is found, also in another layout, transliterated, with typos corrected.
    pub async fn search(&self, text: &str, limit: usize, tell: Option<mpsc::UnboundedSender<Vec<Hit>>>) -> (Answer, Option<String>) {
        self.search_where(text, &[], limit, tell).await
    }

    /// The same among torrents whose names say what the conditions ask for.
    pub async fn search_where(&self, text: &str, conds: &[bdx_index::fields::Cond], limit: usize, tell: Option<mpsc::UnboundedSender<Vec<Hit>>>) -> (Answer, Option<String>) {
        // a mistake of ours in the node must not take away the search over a copy
        match caught(self.look(text, conds, limit, tell.clone(), false)).await { Some(r) => r, None => self.look(text, conds, limit, tell, true).await }
    }

    async fn look(&self, text: &str, conds: &[bdx_index::fields::Cond], limit: usize, tell: Option<mpsc::UnboundedSender<Vec<Hit>>>, bare: bool) -> (Answer, Option<String>) {
        use bdx_index::vary;
        let wide = vary::wider(text, limit);
        let plain = vary::written(text).with(conds);
        let mut a = match vary::numbered(text) {
            None => self.watch(&plain, wide, tell, bare).await,
            // both at once: one after the other could take twice as long
            Some(q) => {
                let q = q.with(conds);
                let (mut a, b) = tokio::join!(self.watch(&q, wide, tell, bare), self.watch(&plain, wide, None, bare));
                if a.hits.len() < vary::FEW.min(limit) {
                    for h in b.hits { if a.hits.iter().all(|x| x.ih != h.ih) { a.hits.push(h); } }
                    a.more |= b.more;
                    a.checked = a.checked.min(b.checked);
                }
                a
            }
        };
        vary::order(text, &mut a.hits);
        let d = vary::doubts(text);
        let mut said = None;
        if a.hits.len() < vary::FEW.min(limit) && !d.is_empty() {
            if let Some((q, s)) = vary::second(text, &d, &self.near(&d, bare).await) {
                let b = self.watch(&q.with(conds), wide, None, bare).await;
                let n = a.hits.len();
                for h in b.hits { if a.hits.iter().all(|x| x.ih != h.ih) { a.hits.push(h); } }
                if a.hits.len() > n { said = Some(s); }
                a.more |= b.more;
            }
        }
        a.more |= a.hits.len() > limit;
        a.hits.truncate(limit);
        (a, said)
    }

    /// What several nodes know about words: counts add up, they keep different torrents.
    async fn near(&self, words: &[String], bare: bool) -> Vec<Vec<bdx_index::vary::Near>> {
        let mut sum: Vec<HashMap<String, (u32, usize)>> = vec![HashMap::new(); words.len()];
        let mut run: JoinSet<Option<Vec<Vec<bdx_index::vary::Near>>>> = JoinSet::new();
        let mut peers = if bare { vec![] } else { self.net.peers() };
        peers.sort_by_key(|p| (std::cmp::Reverse(p.card().seg.len / 1000), p.rtt()));
        for p in peers.into_iter().filter(|p| p.card().seg.len > 0).take(8) {
            let b = B::dict([("words", B::List(words.iter().map(B::str).collect()))]);
            run.spawn(async move {
                let r = p.ask("near", b, Duration::from_millis(700)).await.ok()?;
                r.get("near")?.list()?.iter().map(|v| v.list()?.iter().take(12).map(|n| { let n = n.list()?; Some((n.first()?.text()?.to_string(), n.get(1)?.int()?.clamp(0, 1 << 24) as u32, n.get(2)?.int()?.clamp(0, 9) as usize)) }).collect()).collect()
            });
        }
        if let Some(s) = self.own.clone().filter(|_| !bare) { let w = words.to_vec(); run.spawn(async move { tokio::task::spawn_blocking(move || s.near(&w.iter().map(|w| w.as_str()).collect::<Vec<_>>()).ok()).await.ok()? }); }
        if let Some(f) = self.near_whole.as_ref().filter(|_| self.whole_on.load(Relaxed)) { let f = f(words.to_vec()); run.spawn(async move { tokio::time::timeout(Duration::from_millis(1500), f).await.ok()?.ok() }); }
        while let Some(r) = run.join_next().await {
            for (i, v) in r.ok().flatten().unwrap_or_default().into_iter().enumerate().take(words.len()) { for (w, n, k) in v { let e = sum[i].entry(w).or_insert((0, k)); e.0 += n; } }
        }
        sum.into_iter().map(|m| { let mut v: Vec<_> = m.into_iter().map(|(w, (n, k))| (w, n, k)).collect(); v.sort_by(|a, b| (a.2, std::cmp::Reverse(a.1), &a.0).cmp(&(b.2, std::cmp::Reverse(b.1), &b.0))); v }).collect()
    }

    /// Rows of an answer; None when the node breaks the rules. How many there were and the last of them.
    #[allow(clippy::type_complexity)]
    fn rows(&self, r: &B, parts: Seg, rows: &mut HashMap<[u8; 20], Hit>) -> Option<(usize, Option<(u32, [u8; 20])>)> {
        let l = r.get("hits")?.list()?;
        let mut last = None;
        for b in l {
            let Ok(h) = wire::read_hit(b) else { continue };
            // a row from a place that the node was not asked about
            if !parts.has(part_of(&h.ih)) { return None; }
            last = Some((h.peers, h.ih));
            rows.entry(h.ih).and_modify(|x| x.peers = x.peers.max(h.peers)).or_insert(h);
        }
        Some((l.len(), last))
    }
}

/// None: it panicked. Whoever embeds the library sees an answer, not the end of the program.
async fn caught<T>(f: impl Future<Output = T>) -> Option<T> {
    let mut f = std::pin::pin!(f);
    std::future::poll_fn(|cx| match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f.as_mut().poll(cx))) { Ok(p) => p.map(Some), Err(_) => std::task::Poll::Ready(None) }).await
}

fn top(rows: &HashMap<[u8; 20], Hit>, limit: usize) -> Vec<Hit> {
    let mut v: Vec<&Hit> = rows.values().collect();
    v.sort_by_key(|h| rank(h.peers, &h.ih));
    v.truncate(limit);
    v.into_iter().cloned().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A lock that a panic has spoilt stops everything in the node that needs it, but not the search over a copy.
    #[tokio::test(flavor = "multi_thread")]
    async fn copy_after_a_panic() {
        let net = Net::start(bdx_net::Config { key: ed25519_dalek::SigningKey::from_bytes(&[7; 32]), port: 0, seg: Seg { from: 0, len: 0 }, most: 10, addr: vec![], way: Default::default() }).unwrap();
        let hit = Hit { ih: [5; 20], name: "Film".into(), tid: 0, plen: 0, size: 1, time: 0, total: 1, peers: 3, files: vec![] };
        let whole: Whole = Arc::new(move |_, _| { let h = hit.clone(); Box::pin(async move { Ok((vec![h], false)) }) });
        let a = Arc::new(Asker::new(net, Some(whole)));
        assert_eq!(a.search("film", 10, None).await.0.hits.len(), 1);
        let b = a.clone();
        assert!(std::thread::spawn(move || { let _l = b.silent.lock().unwrap(); panic!("on purpose"); }).join().is_err() && a.silent.is_poisoned());
        let (r, _) = a.search("film", 10, None).await;
        assert!(r.whole && r.hits.len() == 1 && a.find(&bdx_index::vary::written("film"), 10).await.hits.len() == 1);
    }
}
