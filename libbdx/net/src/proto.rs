//! What nodes say to each other: bencode, a request and its answer in a stream of their own, u32 length before each.
use crate::tls::Id;
use anyhow::{bail, Context, Result};
use bdx_index::bencode::B;
use std::net::{IpAddr, SocketAddr};

pub const MESSAGE_MAX: usize = 1 << 20;
pub const RECORD_MAX: usize = 16 << 20;

/// Why a node does not answer.
#[derive(Clone, Debug, PartialEq)]
pub enum Refusal { Busy, /// ask again after so many seconds
    Limit(u32), /// another node has this part
    NotMine, Bad(String), Version }

impl Refusal {
    pub fn bad(e: impl std::fmt::Display) -> Refusal { Refusal::Bad(e.to_string()) }
    pub fn encode(&self) -> B {
        let (code, text) = match self { Refusal::Busy => ("busy", ""), Refusal::Limit(_) => ("limit", ""), Refusal::NotMine => ("not-mine", ""), Refusal::Bad(s) => ("bad", s.as_str()), Refusal::Version => ("version", "") };
        let mut b = B::dict([("e", B::str(code))]);
        if !text.is_empty() { b.set("m", B::str(text)); }
        if let Refusal::Limit(s) = self { b.set("after", B::Int(*s as i64)); }
        b
    }
    pub fn read(b: &B) -> Option<Refusal> {
        Some(match b.get("e")?.text()? {
            "busy" => Refusal::Busy,
            "limit" => Refusal::Limit(b.get("after").and_then(|n| n.int()).unwrap_or(60).clamp(1, 86400) as u32),
            "not-mine" => Refusal::NotMine,
            "version" => Refusal::Version,
            _ => Refusal::Bad(b.get("m").and_then(|m| m.text()).unwrap_or("").into()),
        })
    }
}

impl std::fmt::Display for Refusal { fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "refused: {self:?}") } }
impl std::error::Error for Refusal {}

/// Parts from a on, around the circle of 65536.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Seg { pub from: u16, pub len: u32 }

pub const PARTS: u32 = 65536;

impl Seg {
    pub fn has(&self, part: u16) -> bool { (part.wrapping_sub(self.from) as u32) < self.len }
    pub fn encode(&self) -> B { B::List(vec![B::Int(self.from as i64), B::Int(self.len as i64)]) }
    pub fn read(b: &B) -> Result<Seg> {
        let l = b.list().filter(|l| l.len() == 2).context("bad seg")?;
        let (from, len) = (l[0].int().context("bad seg")?, l[1].int().context("bad seg")?);
        if !(0..PARTS as i64).contains(&from) || !(0..=PARTS as i64).contains(&len) { bail!("bad seg"); }
        Ok(Seg { from: from as u16, len: len as u32 })
    }
}

pub fn put_addr(a: SocketAddr) -> B {
    let mut o = match a.ip() { IpAddr::V4(i) => i.octets().to_vec(), IpAddr::V6(i) => i.octets().to_vec() };
    o.extend_from_slice(&a.port().to_be_bytes());
    B::Bytes(o)
}

pub fn read_addr(b: &B) -> Option<SocketAddr> {
    let b = b.bytes()?;
    let (ip, port) = b.split_at_checked(b.len().checked_sub(2)?)?;
    let ip: IpAddr = match ip.len() { 4 => <[u8; 4]>::try_from(ip).ok()?.into(), 16 => <[u8; 16]>::try_from(ip).ok()?.into(), _ => return None };
    let port = u16::from_be_bytes(port.try_into().ok()?);
    (port > 0 && !ip.is_unspecified() && !ip.is_multicast()).then_some(SocketAddr::new(ip.to_canonical(), port))
}

pub fn addrs(b: Option<&B>) -> Vec<SocketAddr> { b.and_then(|a| a.list()).unwrap_or(&[]).iter().filter_map(read_addr).take(8).collect() }

/// Who a node is, where to find it and what it keeps.
#[derive(Clone, Debug, PartialEq)]
pub struct Card { pub id: Id, pub addr: Vec<SocketAddr>, pub seg: Seg }

impl Card {
    pub fn encode(&self) -> B { B::dict([("addr", B::List(self.addr.iter().map(|a| put_addr(*a)).collect())), ("id", B::str(self.id)), ("seg", self.seg.encode()), ("v", B::Int(1))]) }
    pub fn read(b: &B) -> Result<Card> {
        Ok(Card { id: b.get("id").and_then(|i| i.bytes()).context("no id")?.try_into()?, addr: addrs(b.get("addr")), seg: b.get("seg").map_or(Ok(Seg::default()), Seg::read)? })
    }
}

pub async fn write(s: &mut quinn::SendStream, b: &B, max: usize) -> Result<()> {
    let e = b.encode();
    if e.len() > max { bail!("a message of {} bytes", e.len()); }
    let mut o = (e.len() as u32).to_le_bytes().to_vec();
    o.extend_from_slice(&e);
    s.write_all(&o).await?;
    s.finish()?;
    Ok(())
}

pub async fn read(s: &mut quinn::RecvStream, max: usize) -> Result<B> {
    let mut n = [0; 4];
    s.read_exact(&mut n).await?;
    let n = u32::from_le_bytes(n) as usize;
    if n > max { bail!("a message of {n} bytes"); }
    // memory is taken as bytes come, not as promised
    let mut b = Vec::with_capacity(n.min(64 << 10));
    while b.len() < n {
        let c = s.read_chunk(n - b.len(), true).await?.context("cut short")?;
        b.extend_from_slice(&c.bytes);
    }
    B::decode(&b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cards() {
        let c = Card { id: [5; 32], addr: vec!["1.2.3.4:5".parse().unwrap(), "[2001:db8::1]:65535".parse().unwrap()], seg: Seg { from: 65000, len: 1000 } };
        assert_eq!(Card::read(&c.encode()).unwrap(), c);
        assert!(c.seg.has(65535) && c.seg.has(463) && !c.seg.has(464) && !c.seg.has(64999));
        assert!(Seg { from: 7, len: PARTS }.has(6) && !Seg::default().has(0));
        assert!(Card::read(&B::dict([("id", B::str("x"))])).is_err());
        assert_eq!(Refusal::read(&Refusal::Limit(9).encode()), Some(Refusal::Limit(9)));
    }
}
