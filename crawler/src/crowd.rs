//! How many jobs are at one host at a time. Some hosts seed tens of thousands of torrents: asked for hundreds at once they
//! drop most connections, and hashes that would have come are given up for a day. Measured 2026-12-26 on one that holds a
//! whole tracker: 600 hashes, 40 at a time gave 597, 80 gave 458, 300 gave 89.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

pub const MAX: u32 = 32;
/// a job waits this long for a place, then goes ahead anyway
pub const WAIT: Duration = Duration::from_secs(60);
pub const POLL: Duration = Duration::from_millis(100);

static AT: LazyLock<Mutex<HashMap<IpAddr, u32>>> = LazyLock::new(Default::default);

/// A place at a host, given back when dropped.
pub struct Place(pub IpAddr);

impl Drop for Place {
    fn drop(&mut self) {
        let mut m = AT.lock().unwrap();
        if let Some(n) = m.get_mut(&self.0) { *n -= 1; if *n == 0 { m.remove(&self.0); } }
    }
}

/// None: the host is full
pub fn enter(ip: IpAddr) -> Option<Place> {
    let mut m = AT.lock().unwrap();
    let n = m.entry(ip).or_insert(0);
    if *n >= MAX { return None; }
    *n += 1;
    Some(Place(ip))
}

/// Counted, full or not.
pub fn squeeze(ip: IpAddr) -> Place { *AT.lock().unwrap().entry(ip).or_insert(0) += 1; Place(ip) }

pub fn full(ip: &IpAddr) -> bool { AT.lock().unwrap().get(ip).is_some_and(|n| *n >= MAX) }

/// hosts that are full now
pub fn busy() -> usize { AT.lock().unwrap().values().filter(|n| **n >= MAX).count() }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_full_host_takes_nobody_until_one_leaves() {
        let ip: IpAddr = "192.0.2.77".parse().unwrap();
        let mut v: Vec<Place> = (0..MAX).map(|_| enter(ip).unwrap()).collect();
        assert!(full(&ip) && enter(ip).is_none());
        let extra = squeeze(ip);
        v.pop();
        assert!(full(&ip));
        drop(extra);
        assert!(!full(&ip) && enter(ip).is_some());
        drop(v);
        assert!(!AT.lock().unwrap().contains_key(&ip));
    }
}
