//! How many peers the files on the screen have right now. Trackers are asked about many torrents at once (fast), the DHT about
//! each one (slower, finds those the trackers do not know). What left the screen is not searched for; answers live for TTL.

use bdx_search::Hit;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

type Ih = [u8; 20];

/// How long an answer is good.
const TTL: Duration = Duration::from_secs(600);
/// A torrent nobody answered about is asked for again after this.
const RETRY: Duration = Duration::from_secs(60);
const LOOKUP: Duration = Duration::from_secs(8);
/// Copies of one file that are counted.
const COPIES: usize = 30;
/// The public trackers that know most torrents.
const ASK: usize = 8;

/// One source's answer about a torrent.
#[derive(Clone, Copy, Default)]
struct Answer { n: Option<u32>, asked: Option<Instant> }

impl Answer {
    fn fresh(&self) -> Option<u32> { self.n.filter(|_| self.asked.is_some_and(|t| t.elapsed() < TTL)) }
    fn due(&self) -> bool { self.asked.is_none_or(|t| t.elapsed() >= if self.n.is_some() { TTL } else { RETRY }) }
}

#[derive(Default)]
struct State { dht: HashMap<Ih, Answer>, trk: HashMap<Ih, Answer>, part: HashMap<Ih, u32>, seeds: HashMap<Ih, u32>, run: HashMap<Ih, tokio::task::AbortHandle> }

#[derive(Default)]
pub struct Peers { st: Mutex<State>, news: AtomicBool }

pub fn hashes(h: &Hit) -> impl Iterator<Item = Ih> + '_ { h.torrents.iter().take(COPIES).filter_map(|t| bt::unhex(&t.0)) }

impl Peers {
    /// Peers of a file in all its torrents as far as they are counted, and whether the count is over (the DHT was asked about
    /// each); None until somebody is found. The two sources see mostly the same peers, so the larger number counts, not the sum.
    pub fn of(&self, h: &Hit) -> Option<(u32, bool)> {
        let st = self.st.lock().unwrap();
        let mut sum = None;
        let mut over = true;
        for ih in hashes(h) {
            let get = |m: &HashMap<Ih, Answer>| m.get(&ih).and_then(Answer::fresh);
            let dht = get(&st.dht);
            over &= dht.is_some();
            if let Some(n) = dht.max(get(&st.trk)).max(st.part.get(&ih).copied()) { sum = Some(sum.unwrap_or(0) + n); }
        }
        // the first peers found say less than the index does
        sum.map(|n| (if over { n } else { n.max(h.peers) }, over))
    }

    /// The same for one torrent.
    pub fn one(&self, ih: &str) -> Option<(u32, bool)> {
        let ih = bt::unhex(ih)?;
        let st = self.st.lock().unwrap();
        let dht = st.dht.get(&ih).and_then(Answer::fresh);
        dht.max(st.trk.get(&ih).and_then(Answer::fresh)).max(st.part.get(&ih).copied()).map(|n| (n, dht.is_some()))
    }

    /// Peers that have all of it, in all torrents of the file, as the trackers say.
    pub fn seeds(&self, h: &Hit) -> u32 {
        let st = self.st.lock().unwrap();
        hashes(h).filter_map(|ih| st.seeds.get(&ih)).sum()
    }

    /// Something new to show since the last call?
    pub fn news(&self) -> bool { self.news.swap(false, Ordering::Relaxed) }

    /// Stops the searches for torrents that are not in the list.
    pub fn only(&self, want: &[Ih]) {
        let want: HashSet<&Ih> = want.iter().collect();
        let mut st = self.st.lock().unwrap();
        st.run.retain(|h, t| { let on = want.contains(h); if !on { t.abort(); } on });
        st.part.retain(|h, _| want.contains(h));
    }

    /// Asks about the torrents nothing fresh is known of: the DHT about those in `want`, in their order, at most `jobs`
    /// searches at a time, the trackers about `all` (cheap: many in one packet).
    pub fn find(self: &Arc<Self>, rt: &tokio::runtime::Handle, dht: &Arc<bt::dht::Dht>, want: &[Ih], all: &[Ih], jobs: usize) {
        let mut st = self.st.lock().unwrap();
        let st = &mut *st;
        if st.seeds.len() > 20_000 { st.seeds.clear(); }
        for m in [&mut st.dht, &mut st.trk] {
            if m.len() > 20_000 { m.retain(|_, a| a.asked.is_some_and(|t| t.elapsed() < TTL)); }
        }
        let ask: Vec<Ih> = all.iter().filter(|h| st.trk.get(*h).is_none_or(Answer::due)).copied().collect();
        for h in &ask { st.trk.insert(*h, Answer { n: None, asked: Some(Instant::now()) }); }
        for part in ask.chunks(bt::tracker::SCRAPE_MAX) {
            for url in &bt::tracker::TRACKERS[..ASK] {
                let (me, part) = (self.clone(), part.to_vec());
                rt.spawn(async move {
                    let Some(r) = bt::tracker::scrape(url, &part).await else { return };
                    let mut st = me.st.lock().unwrap();
                    for (h, (s, l)) in part.iter().zip(r) {
                        // a tracker that does not know a torrent says 0 as well: only the DHT can say there is nobody
                        let n = s.saturating_add(l);
                        if n == 0 { continue; }
                        let all = st.seeds.entry(*h).or_default();
                        *all = s.max(*all);
                        if let Some(a) = st.trk.get_mut(h) { a.n = a.n.max(Some(n)); }
                    }
                    me.news.store(true, Ordering::Relaxed);
                });
            }
        }
        for h in want {
            if st.run.len() >= jobs { break; }
            if st.run.contains_key(h) || !st.dht.get(h).is_none_or(Answer::due) { continue; }
            let (me, dht, h) = (self.clone(), dht.clone(), *h);
            let t = rt.spawn(async move {
                let n = dht.count_peers(h, LOOKUP, |n| {
                    me.st.lock().unwrap().part.insert(h, n as u32);
                    me.news.store(true, Ordering::Relaxed);
                }).await;
                let mut st = me.st.lock().unwrap();
                st.run.remove(&h);
                st.part.remove(&h);
                st.dht.insert(h, Answer { n: n.map(|n| n as u32), asked: Some(Instant::now()) });
                me.news.store(true, Ordering::Relaxed);
            });
            st.run.insert(h, t.abort_handle());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn a_count_grows_and_is_over_when_all_torrents_are_counted() {
        let h = Hit { name: "a".into(), size: 1, peers: 3, torrent: "t".into(), fuzzy: false, torrents: vec![("ab".repeat(20), 0), ("cd".repeat(20), 0)] };
        let (p, now) = (Peers::default(), Instant::now());
        let put = |trk: bool, b: u8, n: Option<u32>, asked: Option<Instant>| { let mut s = p.st.lock().unwrap(); if trk { &mut s.trk } else { &mut s.dht }.insert([b; 20], Answer { n, asked }); };
        put(true, 0xab, Some(7), Some(now));
        assert_eq!(p.of(&h), Some((7, false)));
        put(false, 0xab, Some(5), Some(now));
        p.st.lock().unwrap().part.insert([0xcd; 20], 2);
        assert_eq!(p.of(&h), Some((9, false)));
        p.st.lock().unwrap().part.clear();
        put(false, 0xcd, Some(0), Some(now));
        assert_eq!(p.of(&h), Some((7, true)));
        // too old
        if let Some(old) = now.checked_sub(TTL) { put(false, 0xcd, Some(4), Some(old)); assert_eq!(p.of(&h), Some((7, false))); }
    }
}
