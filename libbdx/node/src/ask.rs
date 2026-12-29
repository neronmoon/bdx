//! A search through the network: neighbours whose segments together make the whole circle are asked at once, a copy on a CDN
//! at the same time; for every piece of the circle the first answer counts. Who is silent is asked past.
use crate::store::part_of;
use crate::wire;
use anyhow::Result;
use bdx_index::bencode::B;
use bdx_index::search::{Hit, Query};
use bdx_net::{Id, Net, Peer, Seg};
use rand::Rng;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::Instant;

/// One node is asked about no more than this, or all queries would go to a few large ones.
const SHARE: u32 = 65536 / 64;
/// Rows of the first answer: most of them do not get to the top anyway.
const ROWS: usize = 3;
const PATIENCE: Duration = Duration::from_secs(4);

/// The whole index elsewhere: a copy on a CDN. Answers with rows and whether there are more.
pub type Whole = Arc<dyn Fn(Query, usize) -> Pin<Box<dyn Future<Output = Result<(Vec<Hit>, bool)>> + Send>> + Send + Sync>;

pub struct Asker {
    pub net: Arc<Net>,
    pub whole: Option<Whole>,
    /// Ends the search even if someone is still silent.
    pub limit: Duration,
    /// Of a hundred ranges so many are asked twice, to see whether a node hides something.
    pub doubt: u32,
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

enum Got { Node(usize, Result<B>), Whole(Result<(Vec<Hit>, bool)>), More(usize, usize, Result<B>) }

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
    pub fn new(net: Arc<Net>, whole: Option<Whole>) -> Asker { Asker { net, whole, limit: Duration::from_secs(1), doubt: 5 } }

    pub async fn find(&self, q: &Query, limit: usize) -> Answer { self.watch(q, limit, None).await }

    /// The same, and the list as it grows goes to the channel.
    pub async fn watch(&self, q: &Query, limit: usize, tell: Option<mpsc::UnboundedSender<Vec<Hit>>>) -> Answer {
        let start = Instant::now();
        let end = start + self.limit;
        let mut a = Answer::default();
        if q.terms.is_empty() { return a; }
        let body = wire::query(q);
        let peers: Vec<(Arc<Peer>, Seg, Duration)> = self.net.peers().into_iter().map(|p| { let (s, r) = (p.card().seg, p.rtt()); (p, s, r) }).filter(|x| x.1.len > 0).collect();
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
        let begin = Seg { from: rand::random(), len: 65536 };
        let (first, _) = cover(&peers, begin, &tried);
        for (p, s) in first {
            if rand::thread_rng().gen_range(0..100) < self.doubt {
                for (o, s) in cover(&peers, s, &HashSet::from([p.id])).0 { ask(&mut run, &mut jobs, o, s); a.asked += 1; }
            }
            tried.insert(p.id);
            ask(&mut run, &mut jobs, p, s);
            a.asked += 1;
        }
        if let Some(w) = &self.whole { let f = w(q.clone(), limit); run.spawn(async move { Got::Whole(f.await) }); }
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
            // done: every place is answered for and nobody owes us rows for the top
            if a.whole && circle.left == 0 || circle.left == 0 && !seen.iter().any(|s| s.busy) || run.is_empty() || now >= end { break; }
            let wake = jobs.iter().flatten().filter(|j| !j.late).map(|j| j.since + j.wait).min().unwrap_or(end).min(end);
            let got = tokio::select! { g = run.join_next() => g, _ = tokio::time::sleep_until(wake) => None };
            let mut redo: Vec<Seg> = vec![];
            match got {
                Some(Ok(Got::Node(i, r))) => {
                    let Some(j) = jobs[i].take() else { continue };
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
                Some(Ok(Got::Whole(Ok((v, more))))) => {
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
            for j in jobs.iter_mut().flatten() { if !j.late && now >= j.since + j.wait { j.late = true; redo.push(j.parts); } }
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
        // answers on their way are of no use to anyone
        run.abort_all();
        a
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

fn top(rows: &HashMap<[u8; 20], Hit>, limit: usize) -> Vec<Hit> {
    let mut v: Vec<&Hit> = rows.values().collect();
    v.sort_by_key(|h| rank(h.peers, &h.ih));
    v.truncate(limit);
    v.into_iter().cloned().collect()
}
