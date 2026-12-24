//! Tokenization, fuzzy helpers and binary decoding shared with the Python builder (port of client/common.py).
//!
//! Strings are handled as Python does: lengths, slices and edits count code points, not bytes.

use anyhow::{anyhow, bail, Result};
use base64::Engine;
use std::collections::BTreeSet;
use std::io::Read;

pub const PRE_MAX: usize = 8;

/// Python str.isalnum() for one character (the WORD regex `[^\W_]+`).
pub fn is_alnum(c: char) -> bool {
    let cp = c as u32;
    if cp < 0x80 {
        return c.is_ascii_alphanumeric();
    }
    let t = &crate::ucd::ALNUM;
    match t.binary_search_by(|&(lo, hi)| {
        if hi < cp {
            std::cmp::Ordering::Less
        } else if lo > cp {
            std::cmp::Ordering::Greater
        } else {
            std::cmp::Ordering::Equal
        }
    }) {
        Ok(_) => true,
        Err(_) => false,
    }
}

pub fn norm(s: &str) -> String {
    s.to_lowercase().replace('ё', "е")
}

fn is_cyr_lower(c: char) -> bool {
    ('а'..='я').contains(&c)
}

fn cyr(c: char) -> Option<&'static str> {
    const T: [&str; 32] = [
        "a", "b", "v", "g", "d", "e", "zh", "z", "i", "y", "k", "l", "m", "n", "o", "p", "r", "s", "t", "u", "f",
        "h", "ts", "ch", "sh", "sch", "", "y", "", "e", "yu", "ya",
    ];
    if is_cyr_lower(c) {
        Some(T[(c as u32 - 'а' as u32) as usize])
    } else {
        None
    }
}

/// Latin transliteration of a word with cyrillic letters, if it differs and has 2+ characters.
pub fn translit(w: &str) -> Option<String> {
    if !w.chars().any(is_cyr_lower) {
        return None;
    }
    let mut t = String::new();
    for c in w.chars() {
        match cyr(c) {
            Some(s) => t.push_str(s),
            None => t.push(c),
        }
    }
    if t.chars().count() >= 2 && t != w {
        Some(t)
    } else {
        None
    }
}

fn is_cjk(c: char) -> bool {
    matches!(c as u32, 0x3040..=0x30ff | 0x3400..=0x4dbf | 0x4e00..=0x9fff | 0xac00..=0xd7af | 0xf900..=0xfaff)
}

/// Words of a string; CJK runs (written without spaces) become overlapping character bigrams.
pub fn words(s: &str) -> Vec<String> {
    let n = norm(s);
    let mut out = Vec::new();
    let mut cur: Vec<char> = Vec::new();
    let flush = |w: &mut Vec<char>, out: &mut Vec<String>| {
        if !w.is_empty() {
            split_word(w, out);
            w.clear();
        }
    };
    for c in n.chars() {
        if is_alnum(c) {
            cur.push(c);
        } else {
            flush(&mut cur, &mut out);
        }
    }
    flush(&mut cur, &mut out);
    out
}

fn split_word(w: &[char], out: &mut Vec<String>) {
    if !w.iter().any(|&c| is_cjk(c)) {
        if w.len() >= 2 {
            out.push(w.iter().collect());
        }
        return;
    }
    let mut pos = 0;
    let mut i = 0;
    while i < w.len() {
        if !is_cjk(w[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < w.len() && is_cjk(w[i]) {
            i += 1;
        }
        if start - pos >= 2 {
            out.push(w[pos..start].iter().collect());
        }
        let r = &w[start..i];
        if r.len() <= 2 {
            out.push(r.iter().collect());
        } else {
            for j in 0..r.len() - 1 {
                out.push(r[j..j + 2].iter().collect());
            }
        }
        pos = i;
    }
    if w.len() - pos >= 2 {
        out.push(w[pos..].iter().collect());
    }
}

/// Index terms of a string: words plus a latin transliteration of cyrillic words.
pub fn tokens(s: &str) -> std::collections::HashSet<String> {
    let mut out = std::collections::HashSet::new();
    for w in words(s) {
        if let Some(t) = translit(&w) {
            out.insert(t);
        }
        out.insert(w);
    }
    out
}

/// 64-bit BLAKE2b of the UTF-8 bytes, little-endian (bucket hash).
pub fn h64(s: &str) -> u64 {
    use blake2::digest::{Update, VariableOutput};
    let mut h = blake2::Blake2bVar::new(8).expect("blake2b-64");
    h.update(s.as_bytes());
    let mut out = [0u8; 8];
    h.finalize_variable(&mut out).expect("blake2b-64");
    u64::from_le_bytes(out)
}

pub fn deletes(w: &str) -> BTreeSet<String> {
    let c: Vec<char> = w.chars().collect();
    (0..c.len()).map(|i| c[..i].iter().chain(&c[i + 1..]).collect()).collect()
}

/// Allowed edits by word length: 1-2 -> 0, 3-4 -> 1, 5+ -> 2.
pub fn max_typos(n: usize) -> usize {
    if n <= 2 {
        0
    } else if n <= 4 {
        1
    } else {
        2
    }
}

/// The word and every string obtained by deleting up to d characters (symmetric delete keys).
pub fn deletes_upto(w: &str, d: usize) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    out.insert(w.to_string());
    let mut frontier = out.clone();
    for _ in 0..d {
        frontier = frontier.iter().flat_map(|f| deletes(f)).filter(|x| !x.is_empty()).collect();
        out.extend(frontier.iter().cloned());
    }
    out
}

/// Optimal-string-alignment (Damerau) distance, cut off above maxd.
pub fn osa(a: &[char], b: &[char], maxd: usize) -> usize {
    if a.len().abs_diff(b.len()) > maxd {
        return maxd + 1;
    }
    let mut prev2: Vec<usize> = Vec::new();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    for i in 1..=a.len() {
        let mut cur = vec![0usize; b.len() + 1];
        cur[0] = i;
        let mut best = i;
        for j in 1..=b.len() {
            let mut v = (prev[j] + 1).min(cur[j - 1] + 1).min(prev[j - 1] + (a[i - 1] != b[j - 1]) as usize);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                v = v.min(prev2[j - 2] + 1);
            }
            cur[j] = v;
            best = best.min(v);
        }
        if best > maxd {
            return maxd + 1;
        }
        prev2 = std::mem::replace(&mut prev, cur);
    }
    prev[b.len()]
}

pub fn osa_str(a: &str, b: &str, maxd: usize) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    osa(&a, &b, maxd)
}

/// Varint at b[i]; None when the buffer ends inside it (Python's IndexError).
pub fn rvarint(b: &[u8], i: &mut usize) -> Option<u64> {
    let mut n: u64 = 0;
    let mut s = 0u32;
    loop {
        let c = *b.get(*i)?;
        *i += 1;
        if s < 64 {
            n |= ((c & 0x7f) as u64) << s;
        }
        if c < 0x80 {
            return Some(n);
        }
        s += 7;
    }
}

/// Length-prefixed string; like a Python slice, a string cut by the end of the buffer comes back short.
pub fn get_str(b: &[u8], i: &mut usize) -> Option<String> {
    let n = rvarint(b, i)? as usize;
    let a = (*i).min(b.len());
    let e = i.saturating_add(n).min(b.len());
    *i = i.saturating_add(n);
    Some(String::from_utf8_lossy(&b[a..e]).into_owned())
}

/// One record: a file group (same name + size).
#[derive(Clone, Debug)]
pub struct Rec {
    pub score: u64,
    pub size: u64,
    pub refs: Vec<(u64, u64)>,
    pub fname: String,
    pub tname: String,
}

fn next_rec(b: &[u8], i: &mut usize) -> Option<Rec> {
    let score = rvarint(b, i)?;
    let size = rvarint(b, i)?;
    let n = rvarint(b, i)?;
    let mut refs = Vec::new();
    for _ in 0..n {
        let tid = rvarint(b, i)?;
        let fi = rvarint(b, i)?;
        refs.push((tid, fi));
    }
    let fname = get_str(b, i)?;
    let tname = get_str(b, i)?;
    Some(Rec { score, size, refs, fname, tname })
}

/// Records of a blob; partial=true stops quietly at a record cut by a truncated read.
pub fn iter_recs(b: &[u8], partial: bool) -> Result<Vec<Rec>> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        match next_rec(b, &mut i) {
            Some(r) => out.push(r),
            None if partial => break,
            None => bail!("truncated record blob"),
        }
    }
    Ok(out)
}

/// A decompression dictionary: zstd (magic 37 A4 30 EC) or a zlib preset dictionary.
pub struct ZDict {
    pub raw: Vec<u8>,
    zstd: Option<zstd::dict::DecoderDictionary<'static>>,
}

impl ZDict {
    pub fn new(raw: Vec<u8>) -> ZDict {
        let zstd = if is_zstd(&raw) { Some(zstd::dict::DecoderDictionary::copy(&raw)) } else { None };
        ZDict { raw, zstd }
    }
}

pub fn is_zstd(d: &[u8]) -> bool {
    d.len() >= 4 && d[..4] == [0x37, 0xa4, 0x30, 0xec]
}

/// Decompress with a dictionary; partial=true: data is the head of a stream, return what it decodes to.
pub fn zd(data: &[u8], dict: Option<&ZDict>, partial: bool) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    if let Some(dd) = dict.and_then(|d| d.zstd.as_ref()) {
        let mut dec = zstd::stream::read::Decoder::with_prepared_dictionary(data, dd)?.single_frame();
        match dec.read_to_end(&mut out) {
            Ok(_) => {}
            Err(_) if partial => {}
            Err(e) => return Err(e.into()),
        }
        return Ok(out);
    }
    let mut d = flate2::Decompress::new(true);
    let mut inp = data;
    let mut buf = vec![0u8; 1 << 16];
    loop {
        let (bi, bo) = (d.total_in(), d.total_out());
        let st = d.decompress(inp, &mut buf, flate2::FlushDecompress::None);
        let st = match st {
            Err(e) if e.needs_dictionary().is_some() => {
                let dict = dict.ok_or_else(|| anyhow!("zlib stream needs a dictionary"))?;
                d.set_dictionary(&dict.raw)?;
                continue;
            }
            Err(e) if partial => {
                let _ = e;
                break;
            }
            Err(e) => return Err(e.into()),
            Ok(s) => s,
        };
        let used = (d.total_in() - bi) as usize;
        let made = (d.total_out() - bo) as usize;
        out.extend_from_slice(&buf[..made]);
        inp = &inp[used..];
        if st == flate2::Status::StreamEnd {
            break;
        }
        if used == 0 && made == 0 {
            if partial {
                break;
            }
            bail!("truncated zlib stream");
        }
    }
    Ok(out)
}

pub fn zlib_decompress(data: &[u8]) -> Result<Vec<u8>> {
    zd(data, None, false)
}

/// Main bucket entry: term -> df + inline records (+ pointer to deep records).
#[derive(Clone, Debug, Default)]
pub struct Entry {
    pub term: String,
    pub df: u64,
    pub nin: u64,
    pub ndeep: u64,
    pub dfile: u64,
    pub doff: u64,
    pub dlen: u64,
    pub blob: Vec<u8>,
}

pub fn parse_main(b: &[u8], want: &[String]) -> Result<Vec<Entry>> {
    let mut out = Vec::new();
    let mut i = 0;
    let bad = || anyhow!("bad main bucket");
    while i < b.len() {
        let term = get_str(b, &mut i).ok_or_else(bad)?;
        let mut v = [0u64; 7];
        for x in v.iter_mut() {
            *x = rvarint(b, &mut i).ok_or_else(bad)?;
        }
        if want.iter().any(|w| *w == term) {
            let e0 = i.min(b.len());
            let e1 = i.saturating_add(v[6] as usize).min(b.len());
            out.push(Entry {
                term,
                df: v[0],
                nin: v[1],
                ndeep: v[2],
                dfile: v[3],
                doff: v[4],
                dlen: v[5],
                blob: b[e0..e1].to_vec(),
            });
        }
        i = i.saturating_add(v[6] as usize);
    }
    Ok(out)
}

/// Aux item: (term, df, deep file, deep offset, deep length).
#[derive(Clone, Debug)]
pub struct AuxItem {
    pub term: String,
    pub df: u64,
    pub dfile: u64,
    pub doff: u64,
    pub dlen: u64,
}

/// Aux bucket (deletion index and prefix index): key -> items.
pub fn parse_aux(b: &[u8], want: &[String]) -> Result<Vec<(String, Vec<AuxItem>)>> {
    let mut out = Vec::new();
    let mut i = 0;
    let bad = || anyhow!("bad aux bucket");
    while i < b.len() {
        let key = get_str(b, &mut i).ok_or_else(bad)?;
        let n = rvarint(b, &mut i).ok_or_else(bad)?;
        let mut items = Vec::new();
        for _ in 0..n {
            let term = get_str(b, &mut i).ok_or_else(bad)?;
            let mut v = [0u64; 4];
            for x in v.iter_mut() {
                *x = rvarint(b, &mut i).ok_or_else(bad)?;
            }
            items.push(AuxItem { term, df: v[0], dfile: v[1], doff: v[2], dlen: v[3] });
        }
        if want.iter().any(|w| *w == key) {
            out.push((key, items));
        }
    }
    Ok(out)
}

pub fn unpack_sizes(s: &str, n: usize) -> Result<Vec<u64>> {
    let b = zlib_decompress(&base64::engine::general_purpose::STANDARD.decode(s)?)?;
    let mut out = Vec::with_capacity(n);
    let mut i = 0;
    for _ in 0..n {
        out.push(rvarint(&b, &mut i).ok_or_else(|| anyhow!("bad sizes"))?);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn basics() {
        assert_eq!(words("Pink Floyd - The_Wall (1979) [FLAC]"), ["pink", "floyd", "the", "wall", "1979", "flac"]);
        assert_eq!(translit("кино").as_deref(), Some("kino"));
        assert_eq!(words("東京事変abc"), ["東京", "京事", "事変", "abc"]);
        assert_eq!(osa_str("zepelin", "zeppelin", 2), 1);
        assert_eq!(osa_str("ab", "ba", 2), 1);
        assert_eq!(deletes_upto("abc", 1).len(), 4);
    }
}
