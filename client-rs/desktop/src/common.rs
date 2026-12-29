//! Small helpers shared by the views (the terminal client has its own copies in main.rs).

use crate::kind::Kind;
use bdx_search::Hit;

pub fn human(n: u64) -> String {
    let mut x = n as f64;
    for u in ["B", "KB", "MB", "GB"] {
        if x < 1024.0 { return if u == "B" || x >= 100.0 { format!("{x:.0} {u}") } else { format!("{x:.1} {u}") }; }
        x /= 1024.0;
    }
    format!("{x:.1} TB")
}

/// Names come from strangers: no control characters, no tricks with the text direction.
pub fn clean(s: &str) -> String {
    s.chars().map(|c| if c.is_control() || ('\u{202a}'..='\u{202e}').contains(&c) || ('\u{2066}'..='\u{2069}').contains(&c) { ' ' } else { c }).collect()
}

pub fn left(secs: f64) -> String {
    if !secs.is_finite() || secs > 99.0 * 3600.0 { return String::new(); }
    if secs < 60.0 { format!("{:.0} s left", secs.max(1.0)) } else if secs < 3600.0 { format!("{:.0} min left", secs / 60.0) } else { format!("{:.1} h left", secs / 3600.0) }
}

pub fn many(n: usize, w: &str) -> String { format!("{n} {w}{}", if n == 1 { "" } else { "s" }) }

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Sort { Best, Name, Torrent, Size, Peers }

/// What a list is sorted by; `up`: from small to large, from A to Z.
#[derive(Clone, Copy, PartialEq, Debug)]
pub struct Order { pub by: Sort, pub up: bool }

impl Order {
    pub const BEST: Order = Order { by: Sort::Best, up: true };

    /// A click on a column: names from A, numbers from the largest; again: the other way round; a third time: the best match first.
    pub fn click(self, by: Sort) -> Order {
        let first = matches!(by, Sort::Name | Sort::Torrent);
        if self.by != by { Order { by, up: first } } else if self.up == first { Order { by, up: !first } } else { Order::BEST }
    }

    /// Sorts hits that are in their first order; `peers` counts those of one.
    pub fn apply(self, v: &mut Vec<Hit>, peers: impl Fn(&Hit) -> u32) {
        let up = self.up;
        // equal ones stay in the order of the best match, both ways
        fn by<K: Ord>(v: &mut Vec<Hit>, up: bool, k: impl Fn(&Hit) -> K) { if up { v.sort_by_cached_key(k) } else { v.sort_by_cached_key(|h| std::cmp::Reverse(k(h))) } }
        match self.by {
            Sort::Best => {}
            Sort::Name => by(v, up, |h| h.name.to_lowercase()),
            Sort::Torrent => {
                by(v, up, |h| h.torrent.to_lowercase());
                // the column is empty for these
                v.sort_by_key(|h| h.torrent == h.name);
            }
            Sort::Size => by(v, up, |h| h.size),
            Sort::Peers => by(v, up, peers),
        }
    }
}

/// Results a search shows first, and how many more come at a time after them.
pub const K: usize = 200;
pub const PAGE: usize = 2000;
/// No list grows beyond this.
pub const K_MAX: usize = 20_000;
/// A list of one type shorter than this grows by itself, up to K_SHORT results of all types.
pub const FEW: usize = 50;
pub const K_SHORT: usize = 6000;

/// How many results to ask for next, if any: `k` were asked for, `shown` rows are left by the filter, those up to `end` were
/// seen, `moved`: the list was scrolled.
pub fn next_k(k: usize, shown: usize, end: usize, moved: bool) -> Option<usize> {
    let more = k < PAGE || moved && end + 100 >= shown && k < K_MAX || shown < FEW && k < K_SHORT;
    more.then_some(if k < PAGE { PAGE } else { k + PAGE })
}

/// Hits of one type.
pub fn select(hits: &[Hit], kind: Kind) -> Vec<Hit> { hits.iter().filter(|h| kind == Kind::All || Kind::of(&h.name) == kind).cloned().collect() }

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn the_list_grows_when_it_is_read() {
        assert_eq!(next_k(K, 200, 20, false), Some(PAGE));
        assert_eq!((next_k(PAGE, 2000, 20, false), next_k(PAGE, 2000, 1000, true), next_k(PAGE, 2000, 1950, true)), (None, None, Some(2 * PAGE)));
        assert_eq!((next_k(PAGE, 8, 8, false), next_k(K_SHORT, 8, 8, false), next_k(K_MAX, 9000, 9000, true)), (Some(2 * PAGE), None, None));
    }

    #[test]
    fn a_column_sorts_both_ways_and_back() {
        let hit = |n: &str, t: &str, size| Hit { name: n.into(), size, peers: 0, torrent: t.into(), fuzzy: false, torrents: vec![] };
        let all = vec![hit("b", "x", 2), hit("C", "C", 3), hit("a", "y", 1)];
        let names = |o: Order| { let mut v = all.clone(); o.apply(&mut v, |h| h.peers); v.iter().map(|h| h.name.clone()).collect::<String>() };
        let o = Order::BEST.click(Sort::Size);
        assert_eq!((names(o), names(o.click(Sort::Size)), names(o.click(Sort::Size).click(Sort::Size))), ("Cba".into(), "abC".into(), "bCa".into()));
        let o = o.click(Sort::Name);
        assert_eq!((names(o), names(o.click(Sort::Name))), ("abC".into(), "Cba".into()));
        let o = o.click(Sort::Torrent);
        assert_eq!((names(o), names(o.click(Sort::Torrent))), ("baC".into(), "abC".into()));
    }
}
