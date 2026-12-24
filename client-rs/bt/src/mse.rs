//! MSE/PE (Message Stream Encryption, the obfuscated BitTorrent handshake), from crawler/src/mse.rs: initiator (wrap)
//! and receiver (accept, for incoming connections; SKEY found among our torrents' infohashes).
//! DH over the 768-bit MSE prime, then RC4 (first 1024 bytes of keystream dropped) both ways.
//! Peers that require encryption close plaintext handshakes; we retry them through this.

use crate::Io;
use num_bigint::BigUint;
use sha1::{Digest, Sha1};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::time::Instant;

const P_HEX: &[u8] = b"FFFFFFFFFFFFFFFFC90FDAA22168C234C4C6628B80DC1CD129024E088A67CC74020BBEA63B139B22514A08798E3404DDEF9519B3CD3A431B302B0A6DF25F14374FE1356D6D51C245E485B576625E7EC6F44C42E9A63A36210000000000090563";

#[derive(Clone)]
struct Rc4 { s: [u8; 256], i: u8, j: u8 }

impl Rc4 {
    fn new(key: &[u8]) -> Rc4 {
        let mut s = [0u8; 256];
        for (i, x) in s.iter_mut().enumerate() { *x = i as u8; }
        let mut j = 0u8;
        for i in 0..256 {
            j = j.wrapping_add(s[i]).wrapping_add(key[i % key.len()]);
            s.swap(i, j as usize);
        }
        let mut r = Rc4 { s, i: 0, j: 0 };
        r.apply(&mut [0u8; 1024]);
        r
    }
    fn apply(&mut self, b: &mut [u8]) {
        for x in b.iter_mut() {
            self.i = self.i.wrapping_add(1);
            self.j = self.j.wrapping_add(self.s[self.i as usize]);
            self.s.swap(self.i as usize, self.j as usize);
            *x ^= self.s[(self.s[self.i as usize].wrapping_add(self.s[self.j as usize])) as usize];
        }
    }
}

fn be96(x: &BigUint) -> [u8; 96] {
    let b = x.to_bytes_be();
    let mut o = [0u8; 96];
    o[96 - b.len()..].copy_from_slice(&b);
    o
}

fn h(parts: &[&[u8]]) -> [u8; 20] {
    let mut s = Sha1::new();
    for p in parts { s.update(p); }
    s.finalize().into()
}

async fn rd<S: Io>(s: &mut S, b: &mut [u8], dl: Instant) -> Option<()> {
    tokio::time::timeout_at(dl, s.read_exact(b)).await.ok()?.ok()?;
    Some(())
}

/// Runs the MSE handshake for infohash ih over s; returns a stream that is plain BitTorrent from
/// the caller's point of view (RC4 applied underneath if the peer selected it).
pub async fn wrap<S: Io + 'static>(mut s: S, ih: &[u8; 20], deadline: Instant) -> Option<Box<dyn Io>> {
    let p = BigUint::parse_bytes(P_HEX, 16)?;
    let xa = BigUint::from_bytes_be(&rand::random::<[u8; 20]>());
    let ya = BigUint::from(2u32).modpow(&xa, &p);
    let mut m = be96(&ya).to_vec();
    let pad: usize = rand::random::<usize>() % 64;
    m.extend((0..pad).map(|_| rand::random::<u8>()));
    tokio::time::timeout_at(deadline, s.write_all(&m)).await.ok()?.ok()?;

    let mut yb = [0u8; 96];
    rd(&mut s, &mut yb, deadline).await?;
    let sec = be96(&BigUint::from_bytes_be(&yb).modpow(&xa, &p));
    let mut enc = Rc4::new(&h(&[b"keyA", &sec, ih]));
    let mut dec = Rc4::new(&h(&[b"keyB", &sec, ih]));

    let mut m = h(&[b"req1", &sec]).to_vec();
    let r2 = h(&[b"req2", ih]);
    let r3 = h(&[b"req3", &sec]);
    m.extend(r2.iter().zip(r3.iter()).map(|(a, b)| a ^ b));
    // VC, crypto_provide (plaintext | RC4), len(PadC) = 0, len(IA) = 0
    let mut tail = [0u8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 3, 0, 0, 0, 0];
    enc.apply(&mut tail);
    m.extend_from_slice(&tail);
    tokio::time::timeout_at(deadline, s.write_all(&m)).await.ok()?.ok()?;

    // find the encrypted VC after the peer's random PadB (at most 512 bytes)
    let mut probe = dec.clone();
    let mut vc = [0u8; 8];
    probe.apply(&mut vc);
    let mut win: Vec<u8> = vec![0u8; 8];
    rd(&mut s, &mut win, deadline).await?;
    let mut scanned = 0;
    while win[win.len() - 8..] != vc {
        scanned += 1;
        if scanned > 512 { return None; }
        let mut b = [0u8; 1];
        rd(&mut s, &mut b, deadline).await?;
        win.push(b[0]);
    }
    dec = probe;
    let mut sel = [0u8; 6];
    rd(&mut s, &mut sel, deadline).await?;
    dec.apply(&mut sel);
    let select = u32::from_be_bytes([sel[0], sel[1], sel[2], sel[3]]);
    let pad_d = u16::from_be_bytes([sel[4], sel[5]]) as usize;
    if pad_d > 512 { return None; }
    let mut pd = vec![0u8; pad_d];
    rd(&mut s, &mut pd, deadline).await?;
    dec.apply(&mut pd);
    match select {
        1 => Some(Box::new(s)),
        2 => Some(Box::new(rc4_stream(s, enc, dec))),
        _ => None,
    }
}

/// Receiver side. `first` holds bytes already read from s (the start of Ya). lookup maps
/// HASH('req2', SKEY) to the infohash SKEY. Returns the plain stream (initial payload IA put back in
/// front) and the infohash.
pub async fn accept<S: Io + 'static>(mut s: S, first: Vec<u8>, lookup: impl Fn(&[u8; 20]) -> Option<[u8; 20]>,
                                     deadline: Instant) -> Option<(Box<dyn Io>, [u8; 20])> {
    let p = BigUint::parse_bytes(P_HEX, 16)?;
    let mut ya = first;
    if ya.len() < 96 { let mut rest = vec![0u8; 96 - ya.len()]; rd(&mut s, &mut rest, deadline).await?; ya.extend(rest); }
    let xb = BigUint::from_bytes_be(&rand::random::<[u8; 20]>());
    let yb = BigUint::from(2u32).modpow(&xb, &p);
    let mut m = be96(&yb).to_vec();
    let pad: usize = rand::random::<usize>() % 64;
    m.extend((0..pad).map(|_| rand::random::<u8>()));
    tokio::time::timeout_at(deadline, s.write_all(&m)).await.ok()?.ok()?;
    let sec = be96(&BigUint::from_bytes_be(&ya[..96]).modpow(&xb, &p));
    // skip the initiator's PadA (at most 512 bytes) up to HASH('req1', S)
    let r1 = h(&[b"req1", &sec]);
    let mut win: Vec<u8> = ya[96..].to_vec();
    while win.len() < 20 || win[win.len() - 20..] != r1 {
        if win.len() > 512 + 20 { return None; }
        let mut b = [0u8; 1];
        rd(&mut s, &mut b, deadline).await?;
        win.push(b[0]);
    }
    let mut x = [0u8; 20];
    rd(&mut s, &mut x, deadline).await?;
    let r3 = h(&[b"req3", &sec]);
    let r2: [u8; 20] = std::array::from_fn(|i| x[i] ^ r3[i]);
    let ih = lookup(&r2)?;
    let mut dec = Rc4::new(&h(&[b"keyA", &sec, &ih]));
    let mut enc = Rc4::new(&h(&[b"keyB", &sec, &ih]));
    // VC, crypto_provide, len(PadC)
    let mut hd = [0u8; 14];
    rd(&mut s, &mut hd, deadline).await?;
    dec.apply(&mut hd);
    if hd[..8] != [0u8; 8] { return None; }
    let provide = u32::from_be_bytes([hd[8], hd[9], hd[10], hd[11]]);
    let pad_c = u16::from_be_bytes([hd[12], hd[13]]) as usize;
    if pad_c > 512 { return None; }
    let mut pc = vec![0u8; pad_c + 2];
    rd(&mut s, &mut pc, deadline).await?;
    dec.apply(&mut pc);
    let ia_len = u16::from_be_bytes([pc[pad_c], pc[pad_c + 1]]) as usize;
    let mut ia = vec![0u8; ia_len];
    rd(&mut s, &mut ia, deadline).await?;
    dec.apply(&mut ia);
    let select: u32 = if provide & 2 != 0 { 2 } else if provide & 1 != 0 { 1 } else { return None };
    let mut reply = [0u8; 14];
    reply[8..12].copy_from_slice(&select.to_be_bytes());
    enc.apply(&mut reply);
    tokio::time::timeout_at(deadline, s.write_all(&reply)).await.ok()?.ok()?;
    let inner: Box<dyn Io> = if select == 2 { Box::new(rc4_stream(s, enc, dec)) } else { Box::new(s) };
    Some((Box::new(Prefixed::new(ia, inner)), ih))
}

/// A stream with some already-read bytes put back in front of it.
pub struct Prefixed { pre: Vec<u8>, pos: usize, inner: Box<dyn Io> }

impl Prefixed {
    pub fn new(pre: Vec<u8>, inner: Box<dyn Io>) -> Prefixed { Prefixed { pre, pos: 0, inner } }
}

impl tokio::io::AsyncRead for Prefixed {
    fn poll_read(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>, buf: &mut tokio::io::ReadBuf<'_>) -> std::task::Poll<std::io::Result<()>> {
        if self.pos < self.pre.len() {
            let n = (self.pre.len() - self.pos).min(buf.remaining());
            let pos = self.pos;
            buf.put_slice(&self.pre[pos..pos + n]);
            self.pos += n;
            return std::task::Poll::Ready(Ok(()));
        }
        std::pin::Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl tokio::io::AsyncWrite for Prefixed {
    fn poll_write(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>, b: &[u8]) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.inner).poll_write(cx, b)
    }
    fn poll_flush(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Bridges an RC4-encrypted stream to a plain duplex the caller reads and writes.
fn rc4_stream<S: Io + 'static>(s: S, mut enc: Rc4, mut dec: Rc4) -> tokio::io::DuplexStream {
    let (mine, theirs) = tokio::io::duplex(1 << 16);
    let (mut ir, mut iw) = tokio::io::split(s);
    let (mut tr, mut tw) = tokio::io::split(theirs);
    tokio::spawn(async move {
        let mut b = vec![0u8; 16384];
        loop {
            let Ok(n) = tr.read(&mut b).await else { break };
            if n == 0 { break; }
            enc.apply(&mut b[..n]);
            if iw.write_all(&b[..n]).await.is_err() { break; }
        }
        let _ = iw.shutdown().await;
    });
    tokio::spawn(async move {
        let mut b = vec![0u8; 16384];
        loop {
            let Ok(n) = ir.read(&mut b).await else { break };
            if n == 0 { break; }
            dec.apply(&mut b[..n]);
            if tw.write_all(&b[..n]).await.is_err() { break; }
        }
    });
    mine
}