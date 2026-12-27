//! Peer addresses that never pay off. Some DHT nodes answer get_peers with made-up or useless peers: ports that nobody
//! serves metadata on, or a run of neighbours from one subnet. Each costs a connection and, worse, counts as a peer
//! found, so the lookup stops before it reaches real ones (measured in 2026-12: 6.6% of dials went to ports with
//! no success at all; addresses from a subnet seen 3+ times in one list gave 0.2% against 3.8%).
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::sync::{LazyLock, Mutex};
use std::time::Instant;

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

/// Networks we have no way to: dials and connections by the first 12 and the first 16 bits of an IPv4 address. The three big
/// Chinese carriers drop everything from the server's IPv4 address (2026-12: 6000 packets there in 20 s, 4 came back; the
/// same peers answer another address, and theirs over IPv6 answer us). Such peers must not count as found.
static NETS: LazyLock<Vec<(AtomicU32, AtomicU32)>> = LazyLock::new(|| (0..4096 + 65536).map(|_| Default::default()).collect());
/// dials without a single connection: elsewhere one in seven connects
const NET_MIN: [u32; 2] = [400, 150];

fn nets(a: &SocketAddr) -> Option<[usize; 2]> { match a.ip() { IpAddr::V4(v) => Some([(u32::from(v) >> 20) as usize, 4096 + (u32::from(v) >> 16) as usize]), _ => None } }

pub fn net_note(a: &SocketAddr, connected: bool) {
    for i in nets(a).into_iter().flatten() {
        NETS[i].0.fetch_add(1, Relaxed);
        if connected { NETS[i].1.fetch_add(1, Relaxed); }
    }
}

fn cut(i: usize) -> bool { NETS[i].1.load(Relaxed) == 0 && NETS[i].0.load(Relaxed) >= NET_MIN[(i >= 4096) as usize] }
pub fn cut_off(a: &SocketAddr) -> bool { nets(a).is_some_and(|n| n.into_iter().any(cut)) }
/// how many /12 and /16
pub fn cut_nets() -> [usize; 2] { [(0..4096).filter(|i| cut(*i)).count(), (4096..NETS.len()).filter(|i| cut(*i)).count()] }

pub fn bad_port(port: u16) -> bool {
    let p = &PORTS[port as usize];
    let n = p.0.load(Relaxed);
    n >= PORT_MIN && (p.1.load(Relaxed) as u64) * 1000 < n as u64
}

pub fn bad_ports() -> usize { (0..=65535u16).filter(|p| bad_port(*p)).count() }

/// strikes that make an address bad, and for how long
const STRIKES: u8 = 3;
const BAD_SECS: u64 = 6 * 3600;
const HOSTS_CAP: usize = 400_000;
/// connections after which a client that never gave metadata is known for it
const CLIENT_MIN: u64 = 200;

/// Hosts that accept a connection and close it at once: strikes and when the last one was.
static HOSTS: LazyLock<Mutex<HashMap<u64, (u8, Instant)>>> = LazyLock::new(Default::default);
/// Outcomes by the client name in the peer id: metadata, closed after the handshake, silent, other. In 2026-12 one of them
/// ("-XT100") was a fifth of all TCP connections: 17 680 closed right after the handshake, not one gave metadata.
pub static CLIENTS: LazyLock<Mutex<HashMap<String, [u64; 4]>>> = LazyLock::new(Default::default);

/// IPv4 address or the /64 of an IPv6 one; None for local addresses (tests).
fn host(a: &SocketAddr) -> Option<u64> {
    subnet(a)?;
    Some(match a.ip() { IpAddr::V4(v) => u32::from(v) as u64, IpAddr::V6(v) => 1 << 63 | (u128::from(v) >> 64) as u64 })
}

/// A connection to the peer ended: with metadata, or closed by it before it said anything useful.
pub fn host_note(a: &SocketAddr, ok: bool, closed: bool, client: &str) {
    let known = !client.is_empty() && {
        let mut m = CLIENTS.lock().unwrap();
        if m.len() < 5000 || m.contains_key(client) { m.entry(client.to_string()).or_default()[if ok { 0 } else if closed { 1 } else { 3 }] += 1; }
        m.get(client).is_some_and(|c| c[0] == 0 && c[1] >= CLIENT_MIN)
    };
    let Some(h) = host(a) else { return };
    let mut m = HOSTS.lock().unwrap();
    if ok { m.remove(&h); return; }
    if !closed { return; }
    if m.len() >= HOSTS_CAP { m.retain(|_, x| x.0 >= STRIKES && x.1.elapsed().as_secs() < BAD_SECS); }
    if m.len() >= HOSTS_CAP { m.clear(); }
    let e = m.entry(h).or_insert((0, Instant::now()));
    if e.1.elapsed().as_secs() >= BAD_SECS { e.0 = 0; }
    *e = (if known { STRIKES } else { e.0.saturating_add(1) }, Instant::now());
}

pub fn bad_host(a: &SocketAddr) -> bool {
    host(a).is_some_and(|h| HOSTS.lock().unwrap().get(&h).is_some_and(|x| x.0 >= STRIKES && x.1.elapsed().as_secs() < BAD_SECS))
}

pub fn bad_hosts() -> usize { HOSTS.lock().unwrap().values().filter(|x| x.0 >= STRIKES).count() }

fn bad(a: &SocketAddr) -> bool { bad_port(a.port()) || cut_off(a) || bad_host(a) }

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
    let mut nets: Vec<u64> = peers.iter().filter(|a| !bad(a)).filter_map(subnet).filter(|s| n[s] < RUN).collect();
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
        if bad(&a) && rand::random::<u32>() % PORT_PROBE != 0 { continue; }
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
    fn networks_that_never_answer_do_not_count() {
        let (a, b) = (p("49.79.1.1:1000"), p("49.80.1.1:1000"));
        for _ in 0..NET_MIN[1] { net_note(&a, false); net_note(&b, false); }
        // the /16 is known by now; the other one connected once
        net_note(&b, true);
        assert!(cut_off(&a) && !cut_off(&b) && !cut_off(&p("49.78.1.1:1")) && useful(&[a, b]) == 1);
        // one connection brings it back
        net_note(&a, true);
        assert!(!cut_off(&a));
        for _ in 0..NET_MIN[0] { net_note(&p("36.150.1.1:1"), false); }
        assert!(cut_off(&p("36.151.9.9:1")) && !cut_off(&p("36.160.1.1:1")));
    }

    #[test]
    fn hosts_that_hang_up_go() {
        let (a, b, c) = (p("5.5.5.5:1000"), p("5.5.5.5:2000"), p("5.5.6.6:1000"));
        for _ in 0..2 { host_note(&a, false, true, ""); }
        assert!(!bad_host(&a));
        host_note(&a, false, true, "");
        // the whole host, any port; another one is not touched
        assert!(bad_host(&b) && !bad_host(&c) && useful(&[a, b, c]) == 1);
        host_note(&b, true, false, "");
        assert!(!bad_host(&a));
        // a client known for it: once is enough
        for i in 0..CLIENT_MIN { host_note(&p(&format!("6.7.{}.{}:1", i / 200, i % 200)), false, true, "-JUNK0"); }
        host_note(&c, false, true, "-JUNK0");
        host_note(&p("5.5.7.7:1"), false, true, "-GOOD0");
        assert!(bad_host(&c) && !bad_host(&p("5.5.7.7:1")));
    }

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
