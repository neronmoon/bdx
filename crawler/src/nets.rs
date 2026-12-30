//! Networks (/24) whose torrents are mostly refused for their names (banned.rs). What else they have is refused too, however it is
//! called. Only addresses that gave the metadata themselves count, so nobody can be slandered. The same rule as in
//! libbdx/index/src/addr.rs.

use std::collections::{BTreeSet, HashMap};
use std::net::{IpAddr, SocketAddr};
use std::sync::{LazyLock, Mutex};

#[derive(Default)]
struct Nets(HashMap<[u8; 3], (u32, u32)>);

impl Nets {
    /// banned: by its names. Says whether the torrent may be kept.
    fn keep(&mut self, banned: bool, from: &[SocketAddr]) -> bool {
        let nets: BTreeSet<[u8; 3]> = from.iter().filter_map(|a| match a.ip() { IpAddr::V4(i) => Some(i.octets()[..3].try_into().unwrap()), _ => None }).collect();
        // a network seen once is most of the map and says nothing: start over rather than grow
        if self.0.len() > 400_000 { self.0.retain(|_, c| c.1 > 0); }
        for n in &nets { let e = self.0.entry(*n).or_default(); e.0 += 1; e.1 += banned as u32; }
        let bad = |n: &[u8; 3]| self.0.get(n).is_some_and(|c| c.1 >= 10 && c.1 * 2 >= c.0);
        !banned && (nets.is_empty() || !nets.iter().all(bad))
    }
}

pub fn keep(m: &crate::meta::Meta, from: &[SocketAddr]) -> bool {
    static NETS: LazyLock<Mutex<Nets>> = LazyLock::new(Default::default);
    let banned = crate::banned::name(&m.name) || m.files.iter().any(|f| crate::banned::name(&f.0));
    NETS.lock().unwrap().keep(banned, from)
}

#[cfg(test)]
mod tests {
    #[test]
    fn bad_neighbours() {
        let a = |s: &str| s.parse().unwrap();
        let mut n = super::Nets::default();
        for i in 0..30 { n.keep(i % 3 > 0, &[a("9.9.9.1:5")]); n.keep(i < 12, &[a("8.8.8.8:5")]); n.keep(i < 9, &[a("7.7.7.7:5")]); }
        assert!(!n.keep(false, &[a("9.9.9.77:1")]));
        for ok in [&[a("8.8.8.8:5")][..], &[a("7.7.7.7:5")], &[a("9.9.9.1:5"), a("8.8.8.8:5")], &[a("[::1]:5")], &[]] { assert!(n.keep(false, ok), "{ok:?}"); }
        assert!(!n.keep(true, &[]));
    }
}
