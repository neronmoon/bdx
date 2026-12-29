//! Records as they travel: between nodes one by one, and on a copy as files by area of the circle, so that a new node can take
//! its parts when it has nobody to take them from.
//!
//! A file of an area (256 parts): a head of 256 x (u32 where the part ends, 16 bytes of its sha256), then the parts, each
//! deflate with the common dictionary of a bencoded list of records. The file is cut into pieces like those of an index.
use crate::bencode::B;
use crate::build::{piece, Tor, PIECE};
use crate::codec::{unpack as inflate, Packer};
use anyhow::{bail, ensure, Context, Result};
use sha2::{Digest, Sha256};
use std::path::Path;

pub const AREA: usize = 256;
pub const HEAD: usize = AREA * 20;
const MOST: usize = 256 << 20;

pub fn pack(t: &Tor) -> B { B::dict([("b", B::str(t.body())), ("ih", B::str(t.ih)), ("s", B::Int(t.np as i64)), ("t", B::Int(t.time as i64))]) }

/// A record from a stranger: checked in full.
pub fn unpack(b: &B) -> Result<Tor> {
    let n = |k: &str| b.get(k).and_then(|n| n.int()).unwrap_or(0).max(0);
    Tor::new(b.get("ih").and_then(|i| i.bytes()).context("no ih")?.try_into()?, n("s").min(10_000_000) as u32, n("t") as u64, b.get("b").and_then(|b| b.bytes()).context("no body")?.to_vec())
}

/// All records of a copy: the folder and the sha256 of the head of each area. Without a folder each area has one of its own,
/// named after its number and head, and is replaced alone.
#[derive(Clone, Debug, PartialEq)]
pub struct Records { pub path: String, pub heads: Vec<[u8; 32]> }

impl Records {
    pub fn new(heads: Vec<[u8; 32]>) -> Records { let id: String = Sha256::digest(heads.concat())[..10].iter().map(|b| format!("{b:02x}")).collect(); Records { path: format!("parts/{id}"), heads } }
    /// The folder of an area.
    pub fn at(&self, area: u8) -> String { if self.path.is_empty() { alone(area, &self.heads[area as usize]) } else { self.path.clone() } }
}

/// With the number: the heads of all empty areas are the same.
pub fn alone(area: u8, head: &[u8; 32]) -> String { format!("parts/{area:02x}{}", head[..10].iter().map(|b| format!("{b:02x}")).collect::<String>()) }

/// One area out of all its torrents: the hash of its head, and its files.
pub fn area(tors: &[&Tor], area: u8) -> Result<([u8; 32], Vec<(String, Vec<u8>)>)> {
    use rayon::prelude::*;
    let mut parts: Vec<Vec<&Tor>> = vec![vec![]; AREA];
    for t in tors { ensure!(t.ih[0] == area, "a torrent of another area"); parts[t.ih[1] as usize].push(t); }
    let packed: Vec<Vec<u8>> = parts.par_iter_mut().map(|v| { v.sort_by_key(|t| t.ih); Packer::new(9, true).pack(&B::List(v.iter().map(|t| pack(t)).collect()).encode()) }).collect();
    let (mut out, mut end) = (Vec::with_capacity(HEAD), 0u32);
    for p in &packed { end = end.checked_add(p.len() as u32).context("too large an area")?; out.extend(end.to_le_bytes()); out.extend(&Sha256::digest(p)[..16]); }
    let head = Sha256::digest(&out).into();
    for p in &packed { out.extend(p); }
    Ok((head, out.chunks(PIECE as usize).enumerate().map(|(i, c)| (piece(&format!("{area:03}"), i as u64 * PIECE), c.to_vec())).collect()))
}

/// Writes the areas that these torrents belong to; each must be whole. Returns the area and the hash of its head.
pub fn write(tors: &[Tor], dir: &Path) -> Result<Vec<(u8, [u8; 32])>> {
    let mut by: std::collections::BTreeMap<u8, Vec<&Tor>> = Default::default();
    for t in tors { by.entry(t.ih[0]).or_default().push(t); }
    by.into_iter().map(|(n, v)| {
        let (head, files) = area(&v, n)?;
        for (name, b) in files { std::fs::write(dir.join(name), b)?; }
        Ok((n, head))
    }).collect()
}

/// Checks the head: (start in the file, length, hash) of each part.
pub fn head(b: &[u8], hash: &[u8; 32]) -> Result<Vec<(u64, usize, [u8; 16])>> {
    if b.len() != HEAD || Sha256::digest(b)[..] != hash[..] { bail!("a broken head"); }
    let mut at = 0u32;
    b.chunks(20).map(|c| { let end = u32::from_le_bytes(c[..4].try_into()?); ensure!(end >= at, "a broken head"); let r = ((HEAD as u64) + at as u64, (end - at) as usize, c[4..].try_into()?); at = end; Ok(r) }).collect()
}

/// Records of one part; those that break the rules are left out.
pub fn part(b: &[u8], hash: &[u8; 16], number: u16) -> Result<Vec<Tor>> {
    if Sha256::digest(b)[..16] != hash[..] { bail!("a broken part"); }
    let l = B::decode(&inflate(b, true, MOST)?)?;
    Ok(l.list().context("no list")?.iter().filter_map(|t| unpack(t).ok()).filter(|t| t.ih[..2] == number.to_be_bytes()).collect())
}
