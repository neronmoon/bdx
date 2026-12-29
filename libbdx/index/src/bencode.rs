//! Bencode: the same value always gives the same bytes, so signatures agree.
use anyhow::{bail, Context, Result};
use std::collections::BTreeMap;

#[derive(Clone, Debug, PartialEq)]
pub enum B { Int(i64), Bytes(Vec<u8>), List(Vec<B>), Dict(BTreeMap<Vec<u8>, B>) }

const DEPTH: usize = 16;

impl B {
    pub fn str(s: impl AsRef<[u8]>) -> B { B::Bytes(s.as_ref().to_vec()) }
    pub fn dict<const N: usize>(v: [(&str, B); N]) -> B { B::Dict(v.into_iter().map(|(k, v)| (k.as_bytes().to_vec(), v)).collect()) }
    pub fn set(&mut self, k: &str, v: B) { if let B::Dict(d) = self { d.insert(k.as_bytes().to_vec(), v); } }
    pub fn remove(&mut self, k: &str) -> Option<B> { if let B::Dict(d) = self { d.remove(k.as_bytes()) } else { None } }
    pub fn get(&self, k: &str) -> Option<&B> { if let B::Dict(d) = self { d.get(k.as_bytes()) } else { None } }
    pub fn int(&self) -> Option<i64> { if let B::Int(n) = self { Some(*n) } else { None } }
    pub fn bytes(&self) -> Option<&[u8]> { if let B::Bytes(b) = self { Some(b) } else { None } }
    pub fn list(&self) -> Option<&[B]> { if let B::List(l) = self { Some(l) } else { None } }
    pub fn text(&self) -> Option<&str> { std::str::from_utf8(self.bytes()?).ok() }

    pub fn encode(&self) -> Vec<u8> { let mut o = vec![]; self.put(&mut o); o }

    fn put(&self, o: &mut Vec<u8>) {
        match self {
            B::Int(n) => { o.push(b'i'); o.extend_from_slice(n.to_string().as_bytes()); o.push(b'e'); }
            B::Bytes(b) => put(o, b),
            B::List(l) => { o.push(b'l'); l.iter().for_each(|x| x.put(o)); o.push(b'e'); }
            B::Dict(d) => { o.push(b'd'); for (k, v) in d { put(o, k); v.put(o); } o.push(b'e'); }
        }
    }

    /// The whole of b must be one value.
    pub fn decode(b: &[u8]) -> Result<B> {
        let (v, n) = B::prefix(b)?;
        if n != b.len() { bail!("bytes after the end"); }
        Ok(v)
    }

    /// A value and how many bytes it takes.
    pub fn prefix(b: &[u8]) -> Result<(B, usize)> { let mut at = 0; Ok((read(b, &mut at, 0, true)?, at)) }

    /// What others wrote: keys in any order, numbers in any form. Never for anything that is signed.
    pub fn loose(b: &[u8]) -> Result<B> { read(b, &mut 0, 0, false) }
}

fn put(o: &mut Vec<u8>, b: &[u8]) { o.extend_from_slice(b.len().to_string().as_bytes()); o.push(b':'); o.extend_from_slice(b); }

fn number(b: &[u8], at: &mut usize, end: u8, strict: bool) -> Result<i64> {
    let n = b[*at..].iter().take(21).position(|c| *c == end).context("bad bencode")?;
    let s = std::str::from_utf8(&b[*at..*at + n])?;
    // one way to write a number: otherwise the same value has several signatures
    let v: i64 = s.parse()?;
    if strict && v.to_string() != s { bail!("bad number"); }
    *at += n + 1;
    Ok(v)
}

fn bytes<'a>(b: &'a [u8], at: &mut usize, strict: bool) -> Result<&'a [u8]> {
    let n = usize::try_from(number(b, at, b':', strict)?)?;
    let r = b.get(*at..at.checked_add(n).context("bad length")?).context("cut short")?;
    *at += n;
    Ok(r)
}

fn read(b: &[u8], at: &mut usize, depth: usize, strict: bool) -> Result<B> {
    if depth > if strict { DEPTH } else { 100 } { bail!("too deep"); }
    match b.get(*at).context("cut short")? {
        b'i' => { *at += 1; Ok(B::Int(number(b, at, b'e', strict)?)) }
        b'0'..=b'9' => Ok(B::Bytes(bytes(b, at, strict)?.to_vec())),
        b'l' => {
            *at += 1;
            let mut l = vec![];
            while b.get(*at).context("cut short")? != &b'e' { l.push(read(b, at, depth + 1, strict)?); }
            *at += 1;
            Ok(B::List(l))
        }
        b'd' => {
            *at += 1;
            let mut d: BTreeMap<Vec<u8>, B> = BTreeMap::new();
            while b.get(*at).context("cut short")? != &b'e' {
                let k = bytes(b, at, strict)?.to_vec();
                if d.last_key_value().is_some_and(|l| strict && *l.0 >= k) { bail!("keys out of order"); }
                let v = read(b, at, depth + 1, strict)?;
                d.entry(k).or_insert(v);
            }
            *at += 1;
            Ok(B::Dict(d))
        }
        _ => bail!("bad bencode"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn there_and_back() {
        let v = B::dict([("a", B::Int(-5)), ("b", B::List(vec![B::str("x"), B::Int(0)])), ("c", B::dict([]))]);
        assert_eq!(B::decode(&v.encode()).unwrap(), v);
        for bad in ["", "i5", "i05e", "i-0e", "d1:b1:x1:a1:ye", "5:abc", "l", "i5ei6e", "99999999999999999999:a", "d1:a"] { assert!(B::decode(bad.as_bytes()).is_err(), "{bad}"); }
        assert!(B::decode(&[b'l'; 100_000]).is_err());
    }
}
