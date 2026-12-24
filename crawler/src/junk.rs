//! Peer addresses that never pay off. Some DHT nodes answer get_peers with made-up or useless peers: ports that nobody
//! serves metadata on, or a run of neighbours from one subnet. Each costs a connection and, worse, counts as a peer
//! found, so the lookup stops before it reaches real ones (measured in 2026-12: 6.6% of dials went to ports with
//! no success at all; addresses from a subnet seen 3+ times in one list gave 0.2% against 3.8%).
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::sync::LazyLock;

/// tries before a port can be called bad: a normal one has ~10 successes by then
const PORT_MIN: u32 = 300;
/// a bad port still gets one try in this many, so it can recover
const PORT_PROBE: u32 = 50;
/// this many addresses from one subnet in one list make it a made-up run
const RUN: usize = 3;

/// tries and successes per port since the start
static PORTS: LazyLock<Vec<(AtomicU32, AtomicU32)>> = LazyLock::new(|| (0..65536).map(|_| Default::default()).collect());

pub fn note(a: &SocketAddr, ok: bool) {
    let p = &PORTS[a.port() as usize];
    p.0.fetch_add(1, Relaxed);
    if ok { p.1.fetch_add(1, Relaxed); }
}

pub fn bad_port(port: u16) -> bool {
    let p = &PORTS[port as usize];
    let n = p.0.load(Relaxed);
    n >= PORT_MIN && (p.1.load(Relaxed) as u64) * 1000 < n as u64
}

pub fn bad_ports() -> usize { (0..=65535u16).filter(|p| bad_port(*p)).count() }

/// /24 of an IPv4 address, /48 of an IPv6 one; None for local addresses (tests).
fn subnet(a: &SocketAddr) -> Option<u64> {
    match a.ip() {
        IpAddr::V4(v) if v.is_loopback() || v.is_private() => None,
        IpAddr::V4(v) => Some((u32::from(v) >> 8) as u64),
        IpAddr::V6(v) if v.is_loopback() => None,
        IpAddr::V6(v) => Some(1 << 63 | (u128::from(v) >> 80) as u64),
    }
}

fn sizes(peers: &[SocketAddr]) -> HashMap<u64, usize> {
    let mut m = HashMap::new();
    for s in peers.iter().filter_map(subnet) { *m.entry(s).or_insert(0) += 1; }
    m
}

/// How many separate peers the list is worth: one per subnet, none for a run or a bad port.
pub fn useful(peers: &[SocketAddr]) -> usize {
    let n = sizes(peers);
    let local = peers.iter().filter(|a| subnet(a).is_none()).count();
    let mut nets: Vec<u64> = peers.iter().filter(|a| !bad_port(a.port())).filter_map(subnet).filter(|s| n[s] < RUN).collect();
    nets.sort_unstable();
    nets.dedup();
    local + nets.len()
}

/// The order to dial in: one address per subnet, then the second ones, then two of each run. Bad ports are left out.
pub fn order(peers: Vec<SocketAddr>) -> Vec<SocketAddr> {
    let n = sizes(&peers);
    let mut nth: HashMap<u64, usize> = HashMap::new();
    let mut v: Vec<(usize, SocketAddr)> = vec![];
    for a in peers {
        let Some(s) = subnet(&a) else { v.push((0, a)); continue };
        if bad_port(a.port()) && rand::random::<u32>() % PORT_PROBE != 0 { continue; }
        let i = nth.entry(s).or_insert(0);
        *i += 1;
        if n[&s] >= RUN { if *i <= 2 { v.push((RUN, a)); } } else { v.push((*i - 1, a)); }
    }
    v.sort_by_key(|x| x.0);
    v.into_iter().map(|x| x.1).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    fn p(s: &str) -> SocketAddr { s.parse().unwrap() }

    #[test]
    fn runs_and_bad_ports_go() {
        let l: Vec<SocketAddr> = ["9.9.9.1:7001", "9.9.9.2:7001", "9.9.9.3:7001", "8.8.1.1:7002", "8.8.1.2:7002", "7.7.7.7:7003", "6.6.6.6:7004"].iter().map(|s| p(s)).collect();
        assert_eq!(useful(&l), 3);
        assert_eq!(order(l.clone()), [3, 5, 6, 4, 0, 1].map(|i| l[i]).to_vec());
        for _ in 0..PORT_MIN { note(&l[6], false); }
        assert!(bad_port(7004) && useful(&l) == 2);
        // one success makes the port good again
        note(&l[6], true);
        assert!(!bad_port(7004) && useful(&l) == 3);
        // local addresses are left alone
        let t: Vec<SocketAddr> = (1..6).map(|i| p(&format!("127.0.0.1:{i}"))).collect();
        assert!(useful(&t) == 5 && order(t.clone()) == t);
    }
}
