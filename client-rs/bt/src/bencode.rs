//! Minimal, panic-free bencode decoder for untrusted network input (from crawler/src/bencode.rs).

pub enum B {
    I(i64),
    S(Vec<u8>),
    L(Vec<B>),
    D(Vec<(Vec<u8>, B)>),
}

impl B {
    pub fn get(&self, k: &[u8]) -> Option<&B> {
        match self {
            B::D(v) => v.iter().find(|(kk, _)| kk == k).map(|(_, x)| x),
            _ => None,
        }
    }
    pub fn bytes(&self) -> Option<&[u8]> {
        match self { B::S(s) => Some(s), _ => None }
    }
    pub fn int(&self) -> Option<i64> {
        match self { B::I(x) => Some(*x), _ => None }
    }
}

pub fn decode(b: &[u8]) -> Option<B> {
    let mut i = 0;
    dec(b, &mut i, 0)
}

/// Decodes one value from the start of b; returns it and the number of bytes used.
pub fn decode_prefix(b: &[u8]) -> Option<(B, usize)> {
    let mut i = 0;
    let v = dec(b, &mut i, 0)?;
    Some((v, i))
}

impl B {
    pub fn list(&self) -> Option<&[B]> {
        match self { B::L(l) => Some(l), _ => None }
    }
}

fn dec(b: &[u8], i: &mut usize, depth: u8) -> Option<B> {
    if depth > 16 { return None; }
    match *b.get(*i)? {
        b'i' => {
            let e = *i + b.get(*i..)?.iter().position(|&c| c == b'e')?;
            let v = std::str::from_utf8(b.get(*i + 1..e)?).ok()?.parse().ok()?;
            *i = e + 1;
            Some(B::I(v))
        }
        b'l' => {
            *i += 1;
            let mut v = vec![];
            while *b.get(*i)? != b'e' { v.push(dec(b, i, depth + 1)?); }
            *i += 1;
            Some(B::L(v))
        }
        b'd' => {
            *i += 1;
            let mut v = vec![];
            while *b.get(*i)? != b'e' {
                let k = match dec(b, i, depth + 1)? { B::S(s) => s, _ => return None };
                let x = dec(b, i, depth + 1)?;
                v.push((k, x));
            }
            *i += 1;
            Some(B::D(v))
        }
        b'0'..=b'9' => {
            let c = *i + b.get(*i..)?.iter().position(|&c| c == b':')?;
            let n: usize = std::str::from_utf8(b.get(*i..c)?).ok()?.parse().ok()?;
            let end = c.checked_add(1)?.checked_add(n)?;
            let s = b.get(c + 1..end)?.to_vec();
            *i = end;
            Some(B::S(s))
        }
        _ => None,
    }
}

/// Bencoded string.
pub fn bstr(out: &mut Vec<u8>, s: &[u8]) {
    out.extend_from_slice(s.len().to_string().as_bytes());
    out.push(b':');
    out.extend_from_slice(s);
}
