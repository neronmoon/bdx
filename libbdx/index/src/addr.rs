//! Addresses of peers that had a torrent when it was found: the first ones to try, before the DHT and trackers answer.
//! Only copies have this file, a search doesn't read it, and a copy can do without it.
//!
//! Pages of 4096 bytes: `bytes 8–11 of the infohash, big-endian, × pages >> 32` (an index may have only
//! infohashes that begin alike). A page has entries of `bytes 12–17 of the infohash | u8 n | n × (IPv4, port)` up to one with n = 0 or the end. What does not fit is left out.
use anyhow::{bail, Result};
use std::net::{Ipv4Addr, SocketAddrV4};

pub const PAGE: usize = 4096;
/// Kept of each torrent.
pub const MOST: usize = 4;

fn open(a: &SocketAddrV4) -> bool {
    let i = a.ip();
    let o = i.octets();
    a.port() != 0 && !(i.is_private() || i.is_loopback() || i.is_link_local() || i.is_multicast() || i.is_unspecified() || i.is_broadcast() || o[0] == 0 || o[0] >= 240 || o[0] == 100 && o[1] & 0xc0 == 64)
}

/// Peers as a torrent carries them; addresses inside somebody's home are left out.
pub fn pack(l: impl IntoIterator<Item = SocketAddrV4>) -> Vec<u8> {
    let mut seen = std::collections::HashSet::new();
    l.into_iter().filter(open).filter(|a| seen.insert(*a)).take(MOST).flat_map(|a| a.ip().octets().into_iter().chain(a.port().to_be_bytes())).collect()
}

/// From a line of a dump: "pa" is a list of "address:port".
pub fn of(v: &serde_json::Value) -> Vec<u8> {
    pack(v.as_array().into_iter().flatten().filter_map(|a| a.as_str()?.parse().ok()))
}

/// ih: from byte 8 on.
fn page(ih: &[u8], pages: u64) -> u64 { (u32::from_be_bytes(ih[..4].try_into().unwrap()) as u64 * pages) >> 32 }

/// Where to look for a torrent in a file of this size.
pub fn place(ih: &[u8; 20], size: u64) -> u64 { page(&ih[8..], size / PAGE as u64) * PAGE as u64 }

/// The bytes of an infohash that lead to its addresses.
pub fn key(ih: &[u8; 20]) -> [u8; 10] { ih[8..18].try_into().unwrap() }

/// Pages one after another: what is put must come in the order of keys.
pub struct Pages { pages: usize, now: usize, page: Vec<u8> }

impl Pages {
    /// bytes: of all entries, 7 for each and its addresses.
    pub fn new(bytes: usize) -> Pages {
        // room to spare: torrents are not spread quite evenly
        Pages { pages: bytes.div_ceil(PAGE * 4 / 5).max(1), now: 0, page: vec![] }
    }
    fn go(&mut self, to: usize, out: &mut Vec<u8>) {
        while self.now < to { self.page.resize(PAGE, 0); out.append(&mut self.page); self.now += 1; }
    }
    /// Pages that are ready go to out.
    pub fn put(&mut self, key: &[u8; 10], a: &[u8], out: &mut Vec<u8>) {
        self.go(page(key, self.pages as u64) as usize, out);
        if self.page.len() + 7 + a.len() > PAGE { return; }
        self.page.extend_from_slice(&key[4..]);
        self.page.push((a.len() / 6) as u8);
        self.page.extend_from_slice(a);
    }
    pub fn end(mut self, out: &mut Vec<u8>) { self.go(self.pages, out); }
}

/// The file out of (key, addresses).
pub fn make(mut all: Vec<([u8; 10], Vec<u8>)>) -> Vec<u8> {
    all.sort_unstable();
    let (mut p, mut out) = (Pages::new(all.iter().map(|a| 7 + a.1.len()).sum()), vec![]);
    for (k, a) in &all { p.put(k, a, &mut out); }
    p.end(&mut out);
    out
}

pub fn find(mut page: &[u8], ih: &[u8; 20]) -> Result<Vec<SocketAddrV4>> {
    while page.len() >= 7 && page[6] > 0 {
        let end = 7 + page[6] as usize * 6;
        if end > page.len() { bail!("a broken page of addresses"); }
        if page[..6] == ih[12..18] { return Ok(page[7..end].chunks(6).map(|c| SocketAddrV4::new(Ipv4Addr::new(c[0], c[1], c[2], c[3]), u16::from_be_bytes([c[4], c[5]]))).filter(open).collect()); }
        page = &page[end..];
    }
    Ok(vec![])
}

/// Networks (/24) whose torrents are mostly refused for their names. What else they have goes too, however it is called.
#[derive(Default)]
pub struct Nets(std::collections::HashMap<[u8; 3], (u32, u32)>);

fn nets(addr: &[u8]) -> std::collections::BTreeSet<[u8; 3]> { addr.chunks_exact(6).map(|a| a[..3].try_into().unwrap()).collect() }

impl Nets {
    /// addr: peers of one torrent, as of() gives them.
    pub fn count(&mut self, addr: &[u8], refused: bool) { for n in nets(addr) { let e = self.0.entry(n).or_default(); e.0 += 1; e.1 += refused as u32; } }
    pub fn add(&mut self, o: Nets) { for (n, c) in o.0 { let e = self.0.entry(n).or_default(); e.0 += c.0; e.1 += c.1; } }
    /// Nobody else has it.
    pub fn refuse(&self, addr: &[u8]) -> bool { addr.len() >= 6 && nets(addr).iter().all(|n| self.0.get(n).is_some_and(|c| c.1 >= 10 && c.1 * 2 >= c.0)) }
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha1::Digest;

    #[test]
    fn bad_neighbours() {
        let a = |x: &[&str]| of(&serde_json::json!(x));
        let mut n = Nets::default();
        for i in 0..30 { n.count(&a(&["9.9.9.1:5", "9.9.9.2:5"]), i % 3 > 0); n.count(&a(&["8.8.8.8:5"]), i < 12); n.count(&a(&["7.7.7.7:5"]), i < 9); }
        n.add({ let mut m = Nets::default(); for _ in 0..12 { m.count(&a(&["6.6.6.6:1"]), true); } m });
        assert!(n.refuse(&a(&["9.9.9.77:1"])) && n.refuse(&a(&["9.9.9.77:1", "6.6.6.1:1"])));
        for ok in [&["8.8.8.8:5"][..], &["7.7.7.7:5"], &["9.9.9.1:5", "8.8.8.8:5"], &["1.1.1.1:1"], &[]] { assert!(!n.refuse(&a(ok)), "{ok:?}"); }
    }

    #[test]
    fn there_and_back() {
        let got = of(&serde_json::json!(["1.2.3.4:5", "192.168.1.1:80", "1.2.3.4:5", "8.8.8.8:0", "nonsense", "[::1]:5", "5.6.7.8:65535", "9.9.9.9:1", "9.9.9.9:2", "9.9.9.9:3"]));
        assert_eq!(got.len(), 24);
        assert!(of(&serde_json::json!(null)).is_empty());
        // all begin alike
        let ih = |i: u32| -> [u8; 20] { let mut h: [u8; 20] = sha1::Sha1::digest(i.to_be_bytes()).into(); h[..4].fill(7); h };
        let all: Vec<_> = (0..50_000).map(|i| (key(&ih(i)), got[..6 * (1 + i as usize % 4)].to_vec())).collect();
        let f = make(all);
        let at = |i: [u8; 20]| find(&f[place(&i, f.len() as u64) as usize..][..PAGE], &i).unwrap();
        let lost = (0..50_000).filter(|i| at(ih(*i)).len() != 1 + *i as usize % 4).count();
        assert!(lost < 50, "{lost} lost");
        assert_eq!(at(ih(3))[1].to_string(), "5.6.7.8:65535");
        assert!((60_000..70_000).all(|i| at(ih(i)).is_empty()));
        assert!(f.len() < 50_000 * 22 * 13 / 10, "{}", f.len());
        assert_eq!(make(vec![]).len(), PAGE);
        // a page made by someone else
        assert!(find(&[1, 1, 1, 1, 1, 1, 200, 0], &ih(1)).is_err());
    }
}
