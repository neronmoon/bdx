//! BitTorrent v2 (BEP 52): the torrent goes by SHA-256 of its info, every file starts at a piece of its own and has a
//! merkle tree over its 16 KiB blocks. The info holds only the root of each tree; the hashes of the pieces ("piece layer")
//! are asked from peers and proved against that root.

use crate::bencode::B;
use crate::torrent::BLOCK;
use sha2::{Digest, Sha256};

pub type Hash = [u8; 32];
/// Piece hashes asked for at once (the most BEP 52 recommends).
const CHUNK: u32 = 512;
/// More pieces than any real torrent has: lengths come from strangers, and we keep some bytes per piece.
const MAX_PIECES: u64 = 1 << 22;

/// A file with data: its pieces and the root of its tree.
pub struct File { pub first: u32, pub n: u32, pub root: Hash }

pub struct Layout {
    pub files: Vec<File>,
    /// bytes of each piece (the last one of every file is short)
    pub sizes: Vec<u32>,
    /// height of a piece above the blocks
    pub base: u32,
}

impl Layout {
    /// The file a piece belongs to.
    pub fn file_of(&self, p: u32) -> &File { &self.files[self.files.partition_point(|f| f.first <= p) - 1] }
}

/// One file of the tree: path, length, root (None when empty).
pub type Leaf = (String, u64, Option<Hash>);

/// The files of a BEP 52 tree, in piece order.
pub fn walk(n: &B, pre: &str, out: &mut Vec<Leaf>) -> Option<()> {
    let B::D(kv) = n else { return None };
    for (k, v) in kv {
        if k.is_empty() {
            let len = u64::try_from(v.get(b"length")?.int()?).ok()?;
            out.push((pre.to_string(), len, match v.get(b"pieces root") { Some(r) => Some(r.bytes()?.try_into().ok()?), None => None }));
        } else {
            let k = String::from_utf8_lossy(k);
            walk(v, &if pre.is_empty() { k.into_owned() } else { format!("{pre}/{k}") }, out)?;
        }
    }
    Some(())
}

/// Where the pieces of each leaf are, and the first piece of each leaf (an empty one: where the next file starts).
pub fn layout(leaves: &[Leaf], piece_len: u64) -> Option<(Layout, Vec<u32>)> {
    if !piece_len.is_power_of_two() || !(BLOCK..=1 << 30).contains(&piece_len) { return None; }
    let mut l = Layout { files: vec![], sizes: vec![], base: (piece_len / BLOCK).trailing_zeros() };
    let mut at = vec![];
    for (_, len, root) in leaves {
        let first = l.sizes.len() as u32;
        at.push(first);
        if *len == 0 { continue; }
        let n = len.div_ceil(piece_len);
        if first as u64 + n > MAX_PIECES { return None; }
        l.files.push(File { first, n: n as u32, root: (*root)? });
        l.sizes.resize((first as u64 + n) as usize, piece_len as u32);
        *l.sizes.last_mut()? = (len - (n - 1) * piece_len) as u32;
    }
    (!l.sizes.is_empty()).then_some((l, at))
}

fn pair(a: &Hash, b: &Hash) -> Hash {
    let mut h = Sha256::new();
    h.update(a);
    h.update(b);
    h.finalize().into()
}

/// Root of a full tree over these hashes (a power of two of them).
fn root(mut v: Vec<Hash>) -> Hash {
    while v.len() > 1 { v = v.chunks_exact(2).map(|c| pair(&c[0], &c[1])).collect(); }
    v[0]
}

/// Hash of a piece: the tree over its blocks, missing ones are zeros. width: blocks the tree is made for.
pub fn piece_hash(data: &[u8], width: usize) -> Hash {
    let mut v: Vec<Hash> = data.chunks(BLOCK as usize).map(|b| Sha256::digest(b).into()).collect();
    v.resize(width.max(1), [0; 32]);
    root(v)
}

/// How many requests bring all hashes of a file without proofs.
pub fn chunks(f: &File) -> usize { f.n.div_ceil(CHUNK) as usize }

/// All piece hashes of a file against its root: the first f.n of them, if they are right.
pub fn whole_layer(f: &File, base: u32, mut v: Vec<Hash>) -> Option<Vec<Hash>> {
    // past the end of the file: a piece of missing blocks
    let mut pad = [0; 32];
    for _ in 0..base { pad = pair(&pad, &pad); }
    if v.len() < f.n as usize { return None; }
    v.truncate(f.n as usize);
    let mut all = v.clone();
    all.resize(f.n.next_power_of_two() as usize, pad);
    (root(all) == f.root).then_some(v)
}

/// A request for piece hashes of a file, the payload of messages 21 to 23.
#[derive(Clone, PartialEq, Debug)]
pub struct Ask { pub root: Hash, pub base: u32, pub index: u32, pub count: u32, pub proofs: u32 }

impl Ask {
    /// The request that brings the hash of a file's k-th piece; None: the file has one piece, its root is the hash.
    pub fn new(f: &File, base: u32, k: u32) -> Option<Ask> {
        if f.n < 2 { return None; }
        let width = f.n.next_power_of_two();
        let count = width.min(CHUNK);
        // layers of siblings up to the root, counting those the hashes themselves make up. All hashes of a file need no siblings,
        // and some clients (anacrolix) refuse to send any
        Some(Ask { root: f.root, base, index: k / count * count, count, proofs: if count == width { 0 } else { width.trailing_zeros() - 1 } })
    }

    pub fn bytes(&self) -> Vec<u8> {
        let mut v = self.root.to_vec();
        for x in [self.base, self.index, self.count, self.proofs] { v.extend_from_slice(&x.to_be_bytes()); }
        v
    }

    /// The same request with no proof. The hashes then mean something only once all of the file's are here (see whole_layer).
    pub fn unproved(f: &File, base: u32, chunk: u32) -> Ask { Ask { root: f.root, base, index: chunk * CHUNK, count: CHUNK, proofs: 0 } }

    /// Splits a payload into the request it answers and the rest.
    pub fn parse(p: &[u8]) -> Option<(Ask, &[u8])> {
        let g = |i: usize| Some(u32::from_be_bytes(p.get(i..i + 4)?.try_into().ok()?));
        Some((Ask { root: p.get(..32)?.try_into().ok()?, base: g(32)?, index: g(36)?, count: g(40)?, proofs: g(44)? }, &p[48..]))
    }

    /// The hashes of an answer to this request, if they lead to the root.
    pub fn check(&self, body: &[u8]) -> Option<Vec<Hash>> {
        let own = self.count.trailing_zeros();
        if !self.count.is_power_of_two() || self.count > CHUNK || body.len() != 32 * (self.count + (self.proofs + 1).saturating_sub(own)) as usize { return None; }
        let all: Vec<Hash> = body.chunks_exact(32).map(|c| c.try_into().unwrap()).collect();
        let (v, up) = all.split_at(self.count as usize);
        let mut h = root(v.to_vec());
        let mut i = self.index / self.count;
        for u in up { h = if i & 1 == 0 { pair(&h, u) } else { pair(u, &h) }; i >>= 1; }
        (h == self.root && i == 0).then(|| v.to_vec())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashes_are_proved_against_the_root() {
        // 1300 pieces of one block: three requests, siblings above each
        let n = 1300u32;
        let leaves: Vec<Hash> = (0..n).map(|i| Sha256::digest(i.to_be_bytes()).into()).collect();
        let mut full = leaves.clone();
        full.resize(2048, [0; 32]);
        let mut layers = vec![full];
        while layers.last().unwrap().len() > 1 { let v = layers.last().unwrap().chunks_exact(2).map(|c| pair(&c[0], &c[1])).collect(); layers.push(v); }
        let f = File { first: 0, n, root: layers.last().unwrap()[0] };
        for k in [0, 511, 512, 1299] {
            let a = Ask::new(&f, 0, k).unwrap();
            assert_eq!((a.index, a.count, a.proofs), (k / 512 * 512, 512, 10));
            assert_eq!(Ask::parse(&a.bytes()).unwrap().0, a);
            let mut body: Vec<u8> = layers[0][a.index as usize..][..512].concat();
            for h in 9..11 { body.extend(layers[h][(a.index as usize >> h) ^ 1]); }
            assert_eq!(a.check(&body).unwrap()[(k - a.index) as usize], leaves[k as usize]);
            body[40] ^= 1;
            assert!(a.check(&body).is_none());
            assert!(a.check(&body[..512 * 32]).is_none());
        }
        assert!(Ask::new(&File { first: 0, n: 1, root: f.root }, 0, 0).is_none());
        // all at once, without proofs
        assert_eq!((chunks(&f), Ask::unproved(&f, 0, 2).index), (3, 1024));
        let mut got = layers[0][..1536].to_vec();
        assert_eq!(whole_layer(&f, 0, got.clone()).unwrap(), leaves);
        got[1299][0] ^= 1;
        assert!(whole_layer(&f, 0, got).is_none());
    }

    #[test]
    fn files_start_at_their_own_pieces() {
        let r = Some([1; 32]);
        let v = vec![("a".to_string(), 40_000, r), ("b".into(), 0, None), ("c".into(), 32_768, r), ("d".into(), 1, r)];
        let (l, at) = layout(&v, 32_768).unwrap();
        assert_eq!((at, l.sizes, l.base), (vec![0, 2, 2, 3], vec![32_768, 7_232, 32_768, 1], 1));
        // a length nobody can have, data without a root, a piece length that is no power of two
        assert!(layout(&[("a".into(), 1 << 60, r)], 32_768).is_none());
        assert!(layout(&[("a".into(), 5, None)], 32_768).is_none());
        assert!(layout(&v, 40_000).is_none());
    }
}
