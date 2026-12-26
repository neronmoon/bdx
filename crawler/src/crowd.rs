//! How many jobs are at one host at a time. Some hosts seed tens of thousands of torrents: asked for hundreds at once they
//! drop most connections, and hashes that would have come are given up for a day. Measured 2026-12-26 on one that holds a
//! whole tracker: 600 hashes, 40 at a time gave 597, 80 gave 458, 300 gave 89.

use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

/// (others are at the same host too, so not the 40 it can take)
pub const MAX: u32 = 24;
/// a job waits this long for a place, then goes ahead anyway
pub const WAIT: Duration = Duration::from_secs(60);
pub const POLL: Duration = Duration::from_millis(100);

static AT: LazyLock<Mutex<HashMap<IpAddr, u32>>> = LazyLock::new(Default::default);

/// Peers that gave metadata before and don't answer now, until when they are left alone. Jobs wait for them as for a full
/// host: given up at once, thousands of hashes were lost in the 45 s that a big seeder took to recover.
static RESTS: LazyLock<Mutex<HashMap<SocketAddr, Instant>>> = LazyLock::new(Default::default);
const RESTS_MAX: usize = 20_000;

pub fn rest(a: SocketAddr, d: Duration) {
    let (mut m, now) = (RESTS.lock().unwrap(), Instant::now());
    if m.len() >= RESTS_MAX { m.retain(|_, t| *t > now); if m.len() >= RESTS_MAX { m.clear(); } }
    m.insert(a, now + d);
}

fn rests(a: &SocketAddr) -> bool { RESTS.lock().unwrap().get(a).is_some_and(|t| *t > Instant::now()) }

/// A place at a host, given back when dropped.
pub struct Place(pub IpAddr);

impl Drop for Place {
    fn drop(&mut self) {
        let mut m = AT.lock().unwrap();
        if let Some(n) = m.get_mut(&self.0) { *n -= 1; if *n == 0 { m.remove(&self.0); } }
    }
}

/// None: the host is full or the peer rests
pub fn enter(a: &SocketAddr) -> Option<Place> {
    if rests(a) { return None; }
    let ip = a.ip();
    let mut m = AT.lock().unwrap();
    let n = m.entry(ip).or_insert(0);
    if *n >= MAX { return None; }
    *n += 1;
    Some(Place(ip))
}

/// Counted, full or not.
pub fn squeeze(ip: IpAddr) -> Place { *AT.lock().unwrap().entry(ip).or_insert(0) += 1; Place(ip) }

pub fn full(a: &SocketAddr) -> bool { rests(a) || AT.lock().unwrap().get(&a.ip()).is_some_and(|n| *n >= MAX) }

/// hosts that are full now
pub fn busy() -> usize { AT.lock().unwrap().values().filter(|n| **n >= MAX).count() }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_host_takes_nobody_until_one_leaves() {
        let a: SocketAddr = "192.0.2.77:1000".parse().unwrap();
        let mut v: Vec<Place> = (0..MAX).map(|_| enter(&a).unwrap()).collect();
        assert!(full(&a) && enter(&a).is_none());
        let extra = squeeze(a.ip());
        v.pop();
        assert!(full(&a));
        drop(extra);
        assert!(!full(&a) && enter(&a).is_some());
        drop(v);
        assert!(!AT.lock().unwrap().contains_key(&a.ip()));
    }

    #[test]
    fn a_resting_peer_is_left_alone_for_a_while_its_neighbour_is_not() {
        let (a, b): (SocketAddr, SocketAddr) = ("192.0.2.78:1000".parse().unwrap(), "192.0.2.78:1001".parse().unwrap());
        rest(a, Duration::from_millis(50));
        assert!(full(&a) && enter(&a).is_none() && !full(&b) && enter(&b).is_some());
        std::thread::sleep(Duration::from_millis(60));
        assert!(!full(&a) && enter(&a).is_some());
    }
}
