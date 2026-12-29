//! Bytes: varints, deflate with a dictionary, pages found by a hash, blocks of numbers.
use anyhow::{bail, Context, Result};
use flate2::{Compress, Compression, Decompress, FlushCompress, FlushDecompress, Status};
use std::sync::OnceLock;

pub const PAGE: usize = 2048;
pub const SECTOR: usize = 8192;
/// A group's number is its sector * SLOTS + its place there.
pub const SLOTS: u32 = 256;
pub const BLOCK: usize = 1024;
/// Words with up to this many groups keep them in the page itself.
pub const INLINE: usize = 16;

/// The shared dictionary; the bytes never change once an index is out, a new one gets a new number.
pub static DICT: &[u8] = include_bytes!("../dict/1.bin");

pub fn put_var(o: &mut Vec<u8>, mut n: u64) {
    while n >= 0x80 { o.push(n as u8 | 0x80); n >>= 7; }
    o.push(n as u8);
}

pub fn put_str(o: &mut Vec<u8>, s: &[u8]) { put_var(o, s.len() as u64); o.extend_from_slice(s); }

/// Reads from the front of a slice; every method fails at its end instead of panicking.
pub struct Cur<'a>(pub &'a [u8]);

impl<'a> Cur<'a> {
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        if n > self.0.len() { bail!("cut short"); }
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Ok(a)
    }
    pub fn u8(&mut self) -> Result<u8> { Ok(self.take(1)?[0]) }
    pub fn u16(&mut self) -> Result<u16> { Ok(u16::from_le_bytes(self.take(2)?.try_into()?)) }
    pub fn u32(&mut self) -> Result<u32> { Ok(u32::from_le_bytes(self.take(4)?.try_into()?)) }
    pub fn u40(&mut self) -> Result<u64> { let b = self.take(5)?; Ok(b.iter().rev().fold(0, |n, &x| n << 8 | x as u64)) }
    pub fn var(&mut self) -> Result<u64> {
        let mut n = 0u64;
        for s in (0..64).step_by(7) {
            let c = self.u8()?;
            n |= ((c & 0x7f) as u64) << s;
            if c < 0x80 { return Ok(n); }
        }
        bail!("bad number")
    }
    pub fn str(&mut self) -> Result<&'a [u8]> { let n = self.var()? as usize; self.take(n) }
}

pub struct Packer { c: Compress, dict: bool }

impl Packer {
    pub fn new(level: u32, dict: bool) -> Packer { Packer { c: Compress::new(Compression::new(level), false), dict } }

    pub fn pack(&mut self, raw: &[u8]) -> Vec<u8> {
        self.c.reset();
        if self.dict { self.c.set_dictionary(DICT).expect("deflate dictionary"); }
        let mut out = Vec::with_capacity(raw.len() + raw.len() / 8 + 64);
        loop {
            let at = self.c.total_in() as usize;
            match self.c.compress_vec(&raw[at..], &mut out, FlushCompress::Finish).expect("deflate") {
                Status::StreamEnd => return out,
                _ => out.reserve(256),
            }
        }
    }
}

/// max: more than this is an error, so that a forged file cannot fill the memory.
pub fn unpack(data: &[u8], dict: bool, max: usize) -> Result<Vec<u8>> {
    let mut d = Decompress::new(false);
    if dict { d.set_dictionary(DICT).context("deflate dictionary")?; }
    let mut out = Vec::with_capacity((data.len() * 4).clamp(64, max + 1));
    loop {
        let at = d.total_in() as usize;
        let had = out.len();
        match d.decompress_vec(&data[at..], &mut out, FlushDecompress::Finish)? {
            Status::StreamEnd => return Ok(out),
            _ if out.len() > max => bail!("too large inside"),
            _ if out.len() < out.capacity() && out.len() == had => bail!("cut short"),
            _ => out.reserve(out.len().max(256)),
        }
    }
}

pub fn crc(b: &[u8]) -> u32 { crc32fast::hash(b) }

/// Which of n pages holds a key: by the high bits, so entries sorted by hash are sorted by page. The low 16 bits stand for the word inside.
pub fn page_of(hash: u32, n: u32) -> u32 { ((hash as u64 * n as u64) >> 32) as u32 }

const ROOM: usize = PAGE - 7; // 3 bytes before, 4 for the next page

/// How many items fit into a page on average.
pub fn per_page<T>(items: &[T], enc: impl Fn(&[T]) -> Vec<u8>, dict: bool) -> f64 {
    let mut per = items.len().clamp(1, 100) as f64;
    if items.len() <= 100 { return per; }
    let mut p = Packer::new(9, dict);
    let mut sum = 0.0;
    for i in 0..64 {
        let at = items.len() * i / 64;
        let one = &items[at..(at + per as usize).min(items.len())];
        let k = one.len() as f64 * ROOM as f64 / p.pack(&enc(one)).len() as f64;
        per = per * 0.5 + k * 0.5;
        if i >= 32 { sum += k; }
    }
    sum / 32.0
}

/// Pages first..first + count of n: u8 flag (1: goes on in the page whose u32 number is at the end), u16 length, deflate of
/// entries. Items must be sorted by hash and belong to these pages. What does not fit goes to pages after all n; more: such
/// pages so far, the new ones are added to it.
pub fn pages_at<T: Sync>(items: &[T], hash: impl Fn(&T) -> u32 + Sync, enc: impl Fn(&[T]) -> Vec<u8> + Sync, dict: bool, first: u32, count: u32, n: u32, more: &mut Vec<u8>) -> Vec<u8> {
    use rayon::prelude::*;
    let mut starts = Vec::with_capacity(count as usize + 1);
    let mut at = 0;
    for i in first..first + count { starts.push(at); while at < items.len() && page_of(hash(&items[at]), n) == i { at += 1; } }
    starts.push(at);
    assert_eq!(at, items.len(), "items of other pages");
    let made: Vec<Vec<Vec<u8>>> = (0..count as usize).into_par_iter().map_init(|| Packer::new(9, dict), |p, i| {
        let mut left = &items[starts[i]..starts[i + 1]];
        let mut out = vec![];
        loop {
            let mut k = left.len();
            loop {
                let z = p.pack(&enc(&left[..k]));
                if z.len() <= ROOM {
                    let mut page = vec![(k < left.len()) as u8];
                    page.extend_from_slice(&(z.len() as u16).to_le_bytes());
                    page.extend_from_slice(&z);
                    page.resize(PAGE, 0);
                    out.push(page);
                    break;
                }
                assert!(k > 1, "an entry larger than a page");
                k = (k * ROOM / z.len()).min(k - 1).max(1);
            }
            left = &left[k..];
            if left.is_empty() { return out; }
        }
    }).collect();
    let mut out = Vec::with_capacity(count as usize * PAGE);
    for chain in made {
        let len = chain.len();
        for (i, mut page) in chain.into_iter().enumerate() {
            let next = n + (more.len() / PAGE) as u32 + (i > 0) as u32;
            if i + 1 < len { page[PAGE - 4..].copy_from_slice(&next.to_le_bytes()); }
            if i == 0 { out.extend_from_slice(&page) } else { more.extend_from_slice(&page) }
        }
    }
    out
}

/// All pages of a small file and their number.
pub fn pages<T: Sync>(items: &[T], hash: impl Fn(&T) -> u32 + Sync, enc: impl Fn(&[T]) -> Vec<u8> + Sync, dict: bool, fill: f64) -> (Vec<u8>, u32) {
    let n = ((items.len() as f64 / (per_page(items, &enc, dict) * fill)).ceil() as u32).max(1);
    let mut more = vec![];
    let mut out = pages_at(items, hash, enc, dict, 0, n, n, &mut more);
    out.append(&mut more);
    (out, n)
}

/// Where the groups of a word are.
#[derive(Clone, Debug, PartialEq)]
pub enum Place { Here(Vec<u32>), List { count: u32, at: u64, len: u32 } }

/// Words of a page. They are not spelled out: 16 bits of the hash are enough, a record is checked against the query anyway,
/// and most words of an index are numbers and codes that occur once.
///   u16 words, u16 numbers | gaps between hashes, low bytes, then high | u8 count for each, 0: a list | numbers, 4 planes |
///   for each list: u32 count, u40 place, u32 length
pub fn put_words(items: &[(u32, Place)]) -> Vec<u8> {
    let count: usize = items.iter().map(|i| match &i.1 { Place::Here(v) => v.len(), _ => 0 }).sum();
    let mut o = (items.len() as u16).to_le_bytes().to_vec();
    o.extend_from_slice(&(count as u16).to_le_bytes());
    let low: Vec<u16> = items.iter().map(|i| i.0 as u16).collect();
    let mut order: Vec<usize> = (0..items.len()).collect();
    order.sort_by_key(|&i| low[i]);
    let gaps: Vec<u16> = order.iter().enumerate().map(|(k, &i)| if k == 0 { low[i] } else { low[i] - low[order[k - 1]] }).collect();
    o.extend(gaps.iter().map(|g| *g as u8));
    o.extend(gaps.iter().map(|g| (g >> 8) as u8));
    o.extend(order.iter().map(|&i| match &items[i].1 { Place::Here(v) => v.len() as u8, _ => 0 }));
    let nums: Vec<u32> = order.iter().flat_map(|&i| match &items[i].1 { Place::Here(v) => &v[..], _ => &[] }).copied().collect();
    for k in 0..4 { o.extend(nums.iter().map(|n| (n >> (8 * k)) as u8)); }
    for &i in &order {
        if let Place::List { count, at, len } = &items[i].1 {
            o.extend_from_slice(&count.to_le_bytes());
            o.extend_from_slice(&at.to_le_bytes()[..5]);
            o.extend_from_slice(&len.to_le_bytes());
        }
    }
    o
}

/// Places of every word of a page with this hash.
pub fn words_in(raw: &[u8], hash: u32, out: &mut Vec<Place>) -> Result<()> {
    let mut c = Cur(raw);
    let (n, m) = (c.u16()? as usize, c.u16()? as usize);
    let (lo, hi, counts) = (c.take(n)?, c.take(n)?, c.take(n)?);
    let nums = c.take(m * 4)?;
    let mut lists = Cur(c.0);
    let (mut at, mut k) = (0u16, 0usize);
    for i in 0..n {
        at = at.wrapping_add(lo[i] as u16 | (hi[i] as u16) << 8);
        let cnt = counts[i] as usize;
        let list = if cnt == 0 { Some((lists.u32()?, lists.u40()?, lists.u32()?)) } else { None };
        if at == hash as u16 {
            out.push(match list {
                Some((count, at, len)) => Place::List { count, at, len },
                None => { if k + cnt > m { bail!("a broken page"); } Place::Here((k..k + cnt).map(|j| (0..4).fold(0, |x, p| x | (nums[p * m + j] as u32) << (8 * p))).collect()) }
            });
        }
        k += cnt;
    }
    Ok(())
}

/// The entries of a page and the number of the next one of its chain.
pub fn page(b: &[u8], dict: bool) -> Result<(Vec<u8>, Option<u32>)> {
    let mut c = Cur(b);
    let flag = c.u8()?;
    let n = c.u16()? as usize;
    let raw = unpack(c.take(n)?, dict, 1 << 20)?;
    let next = if flag == 1 { Some(u32::from_le_bytes(b.get(PAGE - 4..PAGE).context("cut short")?.try_into()?)) } else { None };
    Ok((raw, next))
}

/// A list of numbers in rising order, BLOCK to a block. More than one block: [u32 last number, u32 end of the block] for each, then the blocks.
pub fn put_list(gids: &[u32], p: &mut Packer) -> Vec<u8> {
    let n = gids.len().div_ceil(BLOCK);
    let (mut toc, mut body, mut prev) = (vec![], vec![], 0u32);
    for b in gids.chunks(BLOCK) {
        let mut raw = vec![0u8; b.len() * 4];
        for (i, &g) in b.iter().enumerate() {
            for (k, x) in (g - prev).to_le_bytes().iter().enumerate() { raw[k * b.len() + i] = *x; }
            prev = g;
        }
        // planes above the highest used are left out
        while raw.len() > b.len() && raw[raw.len() - b.len()..].iter().all(|x| *x == 0) { raw.truncate(raw.len() - b.len()); }
        body.extend_from_slice(&p.pack(&raw));
        toc.extend_from_slice(&prev.to_le_bytes());
        toc.extend_from_slice(&(body.len() as u32).to_le_bytes());
    }
    if n > 1 { toc.extend_from_slice(&body); toc } else { body }
}

/// Numbers of one block; count: how many it has, prev: the last number of the block before.
pub fn block(b: &[u8], count: usize, prev: u32) -> Result<Vec<u32>> {
    let raw = unpack(b, false, BLOCK * 4)?;
    if count == 0 || raw.len() % count != 0 || raw.len() > count * 4 { bail!("a broken block"); }
    let mut at = prev;
    Ok((0..count).map(|i| {
        let d = (0..raw.len() / count).fold(0u32, |n, k| n | (raw[k * count + i] as u32) << (8 * k));
        at = at.wrapping_add(d);
        at
    }).collect())
}

/// Peers as one byte: 0 none, then four steps for each doubling.
pub fn peers_byte(n: u32) -> u8 { if n == 0 { 0 } else { (1.0 + 4.0 * (n as f64).log2()).round().min(255.0) as u8 } }
pub fn peers_of(b: u8) -> u32 { if b == 0 { 0 } else { 2f64.powf((b - 1) as f64 / 4.0).round() as u32 } }

pub fn dict_id() -> u32 { static ID: OnceLock<u32> = OnceLock::new(); *ID.get_or_init(|| crc(DICT)) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lists() {
        let mut p = Packer::new(9, false);
        for n in [1usize, 17, 1024, 1025, 5000] {
            let g: Vec<u32> = (0..n as u32).map(|i| i * i % 7 + i * 300 + 5).collect();
            let (b, blocks) = (put_list(&g, &mut p), n.div_ceil(BLOCK));
            let toc = if blocks > 1 { blocks * 8 } else { 0 };
            let (mut got, mut prev, mut at) = (vec![], 0, 0);
            for k in 0..blocks {
                let end = if blocks > 1 { u32::from_le_bytes(b[k * 8 + 4..k * 8 + 8].try_into().unwrap()) as usize } else { b.len() };
                got.extend(block(&b[toc + at..toc + end], (n - k * BLOCK).min(BLOCK), prev).unwrap());
                prev = *got.last().unwrap();
                at = end;
            }
            assert_eq!(got, g);
        }
    }

    #[test]
    fn page_chains() {
        let mut e: Vec<(u32, Place)> = (0..9000u32).map(|i| {
            let p = if i % 50 == 0 { Place::List { count: i + 17, at: 1 << 33 | i as u64, len: i } } else { Place::Here((0..=i % 16).map(|k| i * 1000 + k).collect()) };
            (crc(format!("word{}", i.wrapping_mul(2654435761)).as_bytes()), p)
        }).collect();
        e.sort_by_key(|x| x.0);
        for fill in [0.5, 0.9, 1.5] {
            let (b, n) = pages(&e, |x| x.0, put_words, false, fill);
            for (h, x) in &e {
                let mut at = Some(page_of(*h, n));
                let mut got = vec![];
                while let Some(i) = at { let (raw, next) = page(&b[i as usize * PAGE..][..PAGE], false).unwrap(); words_in(&raw, *h, &mut got).unwrap(); at = next; }
                assert!(got.contains(x) && got.len() < 4);
            }
        }
        assert!(unpack(&[1, 2, 3], true, 100).is_err());
    }
}
