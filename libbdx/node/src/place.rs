//! Which place on the circle a node takes and how much it keeps. Half of the nodes stand where their address says, so that
//! nobody can gather a thousand nodes on one part; the other half where copies are fewest, so that no part is left empty.
use bdx_net::proto::PARTS;
use bdx_net::Seg;
use sha2::{Digest, Sha256};
use std::net::IpAddr;

/// Copies that every part should have, and how many are too many.
pub const COPIES: f64 = 10.0;
const MANY: f64 = 20.0;
/// A search must be able to go round the circle in so many nodes.
pub const AROUND: u32 = 200;
pub const LEAST: u32 = PARTS / AROUND;

/// One network of one owner: /24 or /48.
pub fn subnet(a: IpAddr) -> [u8; 7] {
    match a.to_canonical() {
        IpAddr::V4(i) => { let o = i.octets(); [4, o[0], o[1], o[2], 0, 0, 0] }
        IpAddr::V6(i) => { let o = i.octets(); [6, o[0], o[1], o[2], o[3], o[4], o[5]] }
    }
}

fn h(s: &[u8; 7], r: u8) -> [u8; 32] { Sha256::new().chain_update(b"bdx1 place").chain_update(s).chain_update([r]).finalize().into() }

/// Whether a node of this network stands by its address.
pub fn by_address(a: IpAddr) -> bool { h(&subnet(a), 255)[0] & 1 == 0 }

/// Where a node with this key and address must begin. Eight places, or people behind one address would all stand in one.
pub fn home(a: IpAddr, id: &[u8; 32]) -> u16 { let x = h(&subnet(a), id[31] & 7); u16::from_be_bytes([x[0], x[1]]) }

/// Copies of every part among these nodes; of one network no more than one counts.
pub fn copies(nodes: &[(Seg, [u8; 7])]) -> Vec<u16> {
    let mut by: std::collections::HashMap<[u8; 7], Vec<Seg>> = Default::default();
    for (s, n) in nodes { if s.len > 0 { by.entry(*n).or_default().push(*s); } }
    let mut d = vec![0i32; PARTS as usize + 1];
    for segs in by.into_values() {
        // stretches of one network, merged
        let mut v: Vec<(u32, u32)> = segs.iter().flat_map(|s| { let (a, b) = (s.from as u32, s.from as u32 + s.len.min(PARTS)); if b > PARTS { vec![(a, PARTS), (0, b - PARTS)] } else { vec![(a, b)] } }).collect();
        v.sort_unstable();
        let mut end = 0;
        for (a, b) in v { let a = a.max(end); if b > a { d[a as usize] += 1; d[b as usize] -= 1; end = b; } }
    }
    let mut c = 0;
    d[..PARTS as usize].iter().map(|x| { c += x; c.clamp(0, u16::MAX as i32) as u16 }).collect()
}

/// The start of the stretch that needs a copy most: a part without copies weighs more than any number of parts with one.
pub fn rarest(copies: &[u16], len: u32, seed: u16) -> u16 {
    let n = PARTS as usize;
    let len = (len as usize).clamp(1, n);
    // whole numbers: sums along the circle must not gather errors
    let w = |c: u16| -> u64 { 1u64 << (3 * (12 - c.min(12)) as u32) };
    let mut sum: u64 = (0..len).map(|i| w(copies[i])).sum();
    let mut best = (sum, 0usize);
    let far = |p: usize| (p as u16).wrapping_sub(seed);
    for p in 1..n {
        sum = sum - w(copies[p - 1]) + w(copies[(p + len - 1) % n]);
        if sum > best.0 || sum == best.0 && far(p) < far(best.1) { best = (sum, p); }
    }
    best.1 as u16
}

pub fn mean(copies: &[u16], s: Seg) -> f64 { if s.len == 0 { return 0.0; } (0..s.len).map(|i| copies[s.from.wrapping_add(i as u16) as usize] as f64).sum::<f64>() / s.len as f64 }
pub fn least(copies: &[u16], s: Seg) -> u16 { (0..s.len).map(|i| copies[s.from.wrapping_add(i as u16) as usize]).min().unwrap_or(0) }

/// How many parts to keep from now on. copies: with us; most: what the user's limit allows; day: a day has passed since the last change.
pub fn length(now: u32, copies: f64, least: u16, most: u32, day: bool) -> u32 {
    let low = LEAST.min(most);
    let want = if copies <= 0.0 { most as f64 } else if copies < COPIES { now as f64 * COPIES / copies } else if copies > MANY { now as f64 * MANY / copies } else { now as f64 };
    let want = (want as u32).clamp(low, most);
    // nights and weekends are no reason to move data to and fro; an almost empty place is
    if least < 3 && want > now { return want; }
    if now > most { return most; }
    if !day { return now.max(low); }
    want.clamp(now - now / 4, (now + now / 4).max(low)).min(most)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts() {
        let n = |k: u8| [4, k, 0, 0, 0, 0, 0];
        let c = copies(&[(Seg { from: 65000, len: 1000 }, n(1)), (Seg { from: 0, len: 10 }, n(1)), (Seg { from: 5, len: 10 }, n(2)), (Seg { from: 9, len: 65536 }, n(3))]);
        assert_eq!((c[65000], c[0], c[5], c[463], c[464], c[64999]), (2, 2, 3, 2, 1, 1));
        let r = rarest(&c, 100, 30000);
        assert!((464..=64900).contains(&r));
        // a narrow hole wins over a wide place with one copy
        let mut c = vec![1u16; 65536];
        c[777] = 0;
        assert!((678..=777).contains(&rarest(&c, 100, 9)));
        assert_eq!(length(400, 5.0, 4, 10_000, true), 500);
        assert_eq!(length(400, 5.0, 2, 10_000, false), 800);
        assert_eq!(length(400, 40.0, 30, 10_000, true), LEAST);
        assert_eq!(length(400, 40.0, 30, 10_000, false), 400);
        assert_eq!(length(400, 5.0, 1, 300, false), 300);
    }

    /// Nodes that come one after another leave no holes, and one owner cannot choose a place.
    #[test]
    fn full_circle() {
        let ip = |i: u32| IpAddr::from((0x0b000000 + i * 7919).to_be_bytes());
        let mut nodes = vec![];
        for i in 0..500u32 {
            let id = { let mut k = [0; 32]; k[31] = i as u8; k };
            let from = if by_address(ip(i)) { home(ip(i), &id) } else { rarest(&copies(&nodes), 1300, (i * 40503) as u16) };
            nodes.push((Seg { from, len: 1300 }, subnet(ip(i))));
        }
        let c = copies(&nodes);
        assert!(*c.iter().min().unwrap() >= 3, "{}", c.iter().min().unwrap());
        let places: std::collections::HashSet<u16> = (0..200u8).map(|k| { let mut id = [k; 32]; id[31] = k; home(ip(3), &id) }).collect();
        assert_eq!(places.len(), 8);
    }
}
