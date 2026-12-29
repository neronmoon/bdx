//! The dictionary of the search client: every word of the index with how often it occurs.
//!
//! A segment carries its own list (terms.bin). The publisher adds the lists of new segments to one list (all.terms) and
//! makes of it the file that clients download: an FST, word -> 2 * round(4 * log2(count)) + (it is a transliteration of
//! a Cyrillic word). Read by client-rs/search/src/words.rs. Lists are streamed: 10 M words do not fit in memory next to
//! the crawler.
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};

/// Does the dictionary keep this term? Not numbers, codes (4+ digits) and CJK pairs.
pub fn dict_word(t: &str) -> bool {
    let cjk = |c: char| matches!(c as u32, 0x3040..=0x30ff | 0x3400..=0x4dbf | 0x4e00..=0x9fff | 0xac00..=0xd7af | 0xf900..=0xfaff);
    let (mut n, mut digits) = (0, 0);
    for c in t.chars() {
        n += 1;
        if c.is_numeric() { digits += 1; }
        if n > 20 || digits > 3 || cjk(c) || c == '_' { return false; }
    }
    n >= 2 && digits < n
}

/// Writes a sorted list: per word the bytes shared with the one before, the rest, and the count; zstd.
pub struct Packer<W: Write> { z: zstd::stream::write::Encoder<'static, W>, prev: Vec<u8>, pub n: u64 }
impl<W: Write> Packer<W> {
    pub fn new(w: W) -> std::io::Result<Self> { Ok(Packer { z: zstd::stream::write::Encoder::new(w, 9)?, prev: vec![], n: 0 }) }
    pub fn push(&mut self, w: &[u8], n: u64) -> std::io::Result<()> {
        let p = self.prev.iter().zip(w).take_while(|(a, b)| a == b).count();
        let mut b = vec![];
        crate::segidx::varint(p as u64, &mut b);
        crate::segidx::varint((w.len() - p) as u64, &mut b);
        b.extend_from_slice(&w[p..]);
        crate::segidx::varint(n, &mut b);
        self.prev.truncate(p);
        self.prev.extend_from_slice(&w[p..]);
        self.n += 1;
        self.z.write_all(&b)
    }
    pub fn finish(self) -> std::io::Result<W> { self.z.finish() }
}

/// Reads one back.
pub struct List<R: Read> { r: BufReader<zstd::stream::read::Decoder<'static, BufReader<R>>>, pub word: Vec<u8>, pub n: u64 }
impl List<File> {
    pub fn open(p: &str) -> std::io::Result<Self> { Ok(List { r: BufReader::new(zstd::stream::read::Decoder::new(File::open(p)?)?), word: vec![], n: 0 }) }
}
impl<R: Read> List<R> {
    fn varint(&mut self, start: bool) -> std::io::Result<Option<u64>> {
        let (mut n, mut s, mut b) = (0u64, 0, [0u8]);
        loop {
            match self.r.read_exact(&mut b) {
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof && start && s == 0 => return Ok(None),
                x => x?,
            }
            n |= ((b[0] & 0x7f) as u64) << s;
            if b[0] < 0x80 { return Ok(Some(n)); }
            s += 7;
            if s > 63 { return Err(std::io::Error::other("bad word list")); }
        }
    }
    /// The next word into self.word, self.n; false: no more.
    pub fn next(&mut self) -> std::io::Result<bool> {
        let Some(p) = self.varint(true)? else { return Ok(false) };
        let l = self.varint(false)?.unwrap_or(0) as usize;
        if p as usize > self.word.len() || l > 4096 { return Err(std::io::Error::other("bad word list")); }
        self.word.resize(p as usize + l, 0);
        self.r.read_exact(&mut self.word[p as usize..])?;
        self.n = self.varint(false)?.unwrap_or(0);
        Ok(true)
    }
}

/// Lists into one, the counts added. Returns the number of words.
pub fn merge(inputs: &[String], out: &str) -> std::io::Result<u64> {
    use std::cmp::Reverse;
    let mut ls = inputs.iter().map(|p| List::open(p)).collect::<std::io::Result<Vec<_>>>()?;
    let mut h = std::collections::BinaryHeap::new();
    for (i, l) in ls.iter_mut().enumerate() { if l.next()? { h.push(Reverse((l.word.clone(), i))); } }
    let tmp = format!("{out}.tmp");
    let mut w = Packer::new(BufWriter::new(File::create(&tmp)?))?;
    let (mut cur, mut n): (Vec<u8>, u64) = (vec![], 0);
    while let Some(Reverse((word, i))) = h.pop() {
        if word != cur {
            if n > 0 { w.push(&cur, n)?; }
            (cur, n) = (word, 0);
        }
        n += ls[i].n;
        if ls[i].next()? { h.push(Reverse((ls[i].word.clone(), i))); }
    }
    if n > 0 { w.push(&cur, n)?; }
    let k = w.n;
    w.finish()?.flush()?;
    std::fs::rename(&tmp, out)?;
    Ok(k)
}

/// Is the word common enough for the clients' file? Codes only when many files have them.
fn keep(w: &str, n: u64, min: u64) -> bool { !crate::banned::word(w) && n >= if w.bytes().any(|b| b.is_ascii_digit()) { min.max(3) * 10 } else { min } }

/// The clients' file from a list, words seen at least min times. Returns the number of words.
pub fn build(list: &str, out: &str, min: u64) -> Result<u64, String> {
    let e = |x: std::io::Error| x.to_string();
    // transliterations of the Cyrillic words, to mark them
    let (mut tr, mut l) = (vec![], List::open(list).map_err(e)?);
    while l.next().map_err(e)? {
        let w = std::str::from_utf8(&l.word).map_err(|x| x.to_string())?;
        if keep(w, l.n, min) { if let Some(t) = crate::segidx::translit(w) { tr.push(t.into_boxed_str()); } }
    }
    tr.sort_unstable();
    tr.dedup();
    let tmp = format!("{out}.tmp");
    let mut b = fst::MapBuilder::new(BufWriter::new(File::create(&tmp).map_err(e)?)).map_err(|x| x.to_string())?;
    let (mut l, mut k, mut i) = (List::open(list).map_err(e)?, 0, 0);
    while l.next().map_err(e)? {
        let w = std::str::from_utf8(&l.word).map_err(|x| x.to_string())?;
        if !keep(w, l.n, min) { continue; }
        while i < tr.len() && &*tr[i] < w { i += 1; }
        let cyr = tr.get(i).is_some_and(|t| &**t == w);
        b.insert(w, 2 * ((l.n as f64).log2() * 4.0).round() as u64 + cyr as u64).map_err(|x| x.to_string())?;
        k += 1;
    }
    b.into_inner().map_err(|x| x.to_string())?.flush().map_err(e)?;
    std::fs::rename(&tmp, out).map_err(e)?;
    Ok(k)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lists_join_and_become_a_dictionary() {
        let d = std::env::temp_dir().join(format!("bdx-words-{}", std::process::id())).to_string_lossy().into_owned();
        std::fs::create_dir_all(&d).unwrap();
        let put = |n: &str, v: &[(&str, u64)]| {
            let mut p = Packer::new(File::create(format!("{d}/{n}")).unwrap()).unwrap();
            for (w, n) in v { p.push(w.as_bytes(), *n).unwrap(); }
            p.finish().unwrap();
            format!("{d}/{n}")
        };
        let a = put("a", &[("alpha", 1), ("alphabet", 300), ("war", 2), ("x264", 40), ("война", 7)]);
        let b = put("b", &[("alpha", 4), ("voyna", 9), ("x26", 5)]);
        let none = put("c", &[]);
        assert_eq!(merge(&[a, b, none], &format!("{d}/all")).unwrap(), 7);
        let mut l = List::open(&format!("{d}/all")).unwrap();
        let mut got = vec![];
        while l.next().unwrap() { got.push((String::from_utf8(l.word.clone()).unwrap(), l.n)); }
        assert_eq!(got, [("alpha", 5), ("alphabet", 300), ("voyna", 9), ("war", 2), ("x26", 5), ("x264", 40), ("война", 7)].map(|x| (x.0.to_string(), x.1)));
        assert_eq!(build(&format!("{d}/all"), &format!("{d}/w"), 3).unwrap(), 5);
        let m = fst::Map::new(std::fs::read(format!("{d}/w")).unwrap()).unwrap();
        assert_eq!((m.get("alpha"), m.get("voyna"), m.get("war"), m.get("x26"), m.get("alphabet")), (Some(18), Some(27), None, None, Some(66)));
        assert!(m.get("x264").is_some() && m.get("война") == Some(22));
        let _ = std::fs::remove_dir_all(&d);
        assert!(dict_word("x264") && !dict_word("2024") && !dict_word("東京") && !dict_word("a") && !dict_word("s01e02") && !dict_word("rocky_2"));
    }
}
