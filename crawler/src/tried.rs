//! Which peer was asked for the metadata of which torrent, and how it ended: a try with the same peer mostly ends the same way.
//! A table of fixed size, 2 bytes a pair (13 bits of a hash, 3 of the outcome); a new pair takes the place of an old one.
//! No connection says nothing about the torrent, so that is kept once for the address: six tries of seven end so.
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering::Relaxed};
use std::sync::LazyLock;

const SLOTS: usize = 1 << 23;
static T: LazyLock<Vec<AtomicU16>> = LazyLock::new(|| (0..SLOTS).map(|_| AtomicU16::new(0)).collect());

/// how the last try ended; 0: none is known
pub const NO_CONN: u16 = 1;
pub const HANDSHAKE: u16 = 2;
pub const NO_META: u16 = 3;
pub const REFUSED: u16 = 4;
pub const SILENT: u16 = 5;
const NAMES: [&str; 6] = ["new", "no-conn", "handshake", "no-meta", "refused", "silent"];

/// by the outcome before: tries, connections, metadata
static PAIRS: [[AtomicU64; 3]; 6] = [const { [const { AtomicU64::new(0) }; 3] }; 6];
/// jobs with all peers new, some, none: jobs, metadata
static JOBS: [[AtomicU64; 2]; 3] = [const { [const { AtomicU64::new(0) }; 2] }; 3];

fn slot(ih: &[u8; 20], a: &SocketAddr) -> (usize, u16) {
    let ip = match a.ip() { IpAddr::V4(v) => u32::from(v) as u64, IpAddr::V6(v) => { let x = u128::from(v); (x >> 64) as u64 ^ (x as u64).rotate_left(17) } };
    let mix = |x: u64| { let x = (x ^ x >> 32).wrapping_mul(0xD6E8_FEB8_6659_FD93); x ^ x >> 32 };
    let h = mix(mix(u64::from_le_bytes(ih[..8].try_into().unwrap()) ^ ip) ^ a.port() as u64);
    (h as usize & (SLOTS - 1), (h >> 48) as u16 & 0xFFF8)
}

/// in place of a torrent: the address by itself
const ANY: [u8; 20] = [0; 20];

fn get(ih: &[u8; 20], a: &SocketAddr) -> u16 {
    let (i, f) = slot(ih, a);
    let v = T[i].load(Relaxed);
    if v & 7 != 0 && v & 0xFFF8 == f { v & 7 } else { 0 }
}

pub fn last(ih: &[u8; 20], a: &SocketAddr) -> u16 { match get(&ANY, a) { 0 => get(ih, a), x => x } }

/// A try ended; before: what last() said when it began. how: 0 for metadata.
pub fn note(ih: &[u8; 20], a: &SocketAddr, before: u16, how: u16) {
    let p = &PAIRS[before as usize];
    p[0].fetch_add(1, Relaxed);
    if how != NO_CONN { p[1].fetch_add(1, Relaxed); }
    if how != NO_CONN && before == NO_CONN { T[slot(&ANY, a).0].store(0, Relaxed); }
    if how == 0 { p[2].fetch_add(1, Relaxed); return; }
    let (i, f) = slot(if how == NO_CONN { &ANY } else { ih }, a);
    T[i].store(f | how, Relaxed);
}

/// 0: every peer is new, 1: some, 2: none
pub fn job(ih: &[u8; 20], peers: &[SocketAddr]) -> usize {
    if peers.is_empty() { return 0; }
    let n = peers.iter().filter(|a| last(ih, a) != 0).count();
    let k = if n == 0 { 0 } else if n < peers.len() { 1 } else { 2 };
    JOBS[k][0].fetch_add(1, Relaxed);
    k
}
pub fn job_ok(k: usize) { JOBS[k][1].fetch_add(1, Relaxed); }

pub fn report() -> String {
    let n = |x: &AtomicU64| x.load(Relaxed);
    let p: Vec<String> = NAMES.iter().zip(&PAIRS).map(|(s, x)| format!("{s} {}/{}/{}", n(&x[2]), n(&x[1]), n(&x[0]))).collect();
    let j: Vec<String> = ["new", "some", "tried"].iter().zip(&JOBS).map(|(s, x)| format!("{s} {}/{}", n(&x[1]), n(&x[0]))).collect();
    format!("metadata/connections/tries by the last try with the peer: {} | metadata/jobs by peers: {}", p.join(", "), j.join(", "))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pairs_are_told_apart() {
        let (a, b): (SocketAddr, SocketAddr) = ("5.6.7.8:1000".parse().unwrap(), "5.6.7.8:1001".parse().unwrap());
        let (x, y) = ([7u8; 20], [9u8; 20]);
        assert!(last(&x, &a) == 0 && job(&x, &[a, b]) == 0);
        note(&x, &a, 0, SILENT);
        assert!(last(&x, &a) == SILENT && last(&x, &b) == 0 && last(&y, &a) == 0);
        assert!(job(&x, &[a, b]) == 1 && job(&x, &[a]) == 2);
        note(&x, &a, SILENT, NO_CONN);
        // the address is out for every torrent, until it connects
        assert!(last(&x, &a) == NO_CONN && last(&y, &a) == NO_CONN);
        note(&y, &a, NO_CONN, NO_META);
        assert!(last(&y, &a) == NO_META && last(&x, &a) == SILENT);
    }
}
