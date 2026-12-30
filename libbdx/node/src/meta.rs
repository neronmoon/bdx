//! The description of a torrent from one of its peers (BEP 9, BEP 10) over TCP.
use anyhow::{bail, ensure, Context, Result};
use bdx_index::bencode::B;
use std::net::SocketAddr;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use bdx_net::way::{self, Way};

const MOST: usize = 16 << 20;
const PIECE: usize = 16384;
/// Our number of the extension.
const OURS: u8 = 1;

/// The info of a torrent as it is, its hash not checked yet.
pub async fn fetch(w: &Way, ih: [u8; 20], a: SocketAddr, limit: Duration) -> Result<Vec<u8>> { tokio::time::timeout(limit, talk(w, ih, a)).await.context("too slow")? }

async fn send(s: &mut TcpStream, ext: u8, b: &B) -> Result<()> {
    let b = b.encode();
    let mut m = ((b.len() + 2) as u32).to_be_bytes().to_vec();
    m.extend([20, ext]);
    m.extend(b);
    Ok(s.write_all(&m).await?)
}

async fn talk(w: &Way, ih: [u8; 20], a: SocketAddr) -> Result<Vec<u8>> {
    let mut s = tokio::time::timeout(Duration::from_secs(3), way::tcp(w, a)).await.context("no answer")??;
    let mut h = b"\x13BitTorrent protocol\0\0\0\0\0\x10\0\0".to_vec();
    h.extend(ih);
    h.extend(b"-bd0001-");
    h.extend(rand::random::<[u8; 12]>());
    s.write_all(&h).await?;
    let mut r = [0; 68];
    s.read_exact(&mut r).await?;
    ensure!(r[..20] == h[..20] && r[28..48] == ih, "another protocol");
    ensure!(r[25] & 0x10 != 0, "no extensions");
    send(&mut s, 0, &B::dict([("m", B::dict([("ut_metadata", B::Int(OURS as i64))]))])).await?;
    let (mut size, mut theirs, mut next) = (0, 0, 0);
    let mut have: Vec<Option<Vec<u8>>> = vec![];
    loop {
        let n = s.read_u32().await? as usize;
        if n == 0 { continue; }
        ensure!(n <= (1 << 20) + 1024, "too long a message");
        let mut m = vec![0; n];
        s.read_exact(&mut m).await?;
        if m[0] != 20 || n < 2 { continue; }
        if m[1] == 0 && have.is_empty() {
            let d = B::loose(&m[2..])?;
            theirs = d.get("m").and_then(|m| m.get("ut_metadata")).and_then(|n| n.int()).and_then(|n| u8::try_from(n).ok()).filter(|n| *n > 0).context("has no metadata")?;
            size = d.get("metadata_size").and_then(|n| n.int()).and_then(|n| usize::try_from(n).ok()).filter(|n| (1..=MOST).contains(n)).context("has no metadata")?;
            have = vec![None; size.div_ceil(PIECE)];
            // some answer only the first of many requests: two at first, then one for each that came
            while next < have.len().min(2) { send(&mut s, theirs, &ask(next)).await?; next += 1; }
        } else if m[1] == OURS && !have.is_empty() {
            let (d, at) = B::prefix(&m[2..])?;
            let i = d.get("piece").and_then(|n| n.int()).and_then(|n| usize::try_from(n).ok()).filter(|i| *i < have.len()).context("a broken answer")?;
            match d.get("msg_type").and_then(|n| n.int()) { Some(1) => {} Some(2) => bail!("refused"), _ => continue }
            let b = &m[2 + at..];
            ensure!(b.len() == PIECE.min(size - i * PIECE), "a broken piece");
            have[i] = Some(b.to_vec());
            if next < have.len() { send(&mut s, theirs, &ask(next)).await?; next += 1; }
            if have.iter().all(|p| p.is_some()) { return Ok(have.into_iter().flatten().flatten().collect()); }
        }
    }
}

fn ask(i: usize) -> B { B::dict([("msg_type", B::Int(0)), ("piece", B::Int(i as i64))]) }

/// How many peers trackers of the UDP kind (BEP 15) know; None: none of them answered.
pub async fn scrape(w: &Way, trackers: &[String], ih: [u8; 20]) -> Option<u32> {
    let mut run = tokio::task::JoinSet::new();
    for (t, w) in trackers.iter().cloned().map(|t| (t, w.clone())) { run.spawn(async move { tokio::time::timeout(Duration::from_secs(6), one(&w, &t, ih)).await.ok()?.ok() }); }
    let mut most = None;
    while let Some(r) = run.join_next().await { most = most.max(r.ok().flatten()); }
    most
}

async fn one(w: &Way, tracker: &str, ih: [u8; 20]) -> Result<u32> {
    let s = way::udp_tokio(w).await?;
    s.connect(tokio::net::lookup_host(tracker).await?.find(|a| a.is_ipv4()).context("no address")?).await?;
    let (mut id, mut b) = (0x41727101980u64.to_be_bytes(), [0; 64]);
    for action in [0u32, 2] {
        let t: [u8; 4] = rand::random();
        let mut q = [&id[..], &action.to_be_bytes(), &t].concat();
        if action == 2 { q.extend(ih); }
        s.send(&q).await?;
        loop {
            let n = s.recv(&mut b).await?;
            if n >= 8 && b[4..8] == t { ensure!(b[..4] == action.to_be_bytes() && n >= if action == 0 { 16 } else { 20 }, "refused"); break; }
        }
        id.copy_from_slice(&b[8..16]);
    }
    let n = |i: usize| u32::from_be_bytes(b[i..i + 4].try_into().unwrap());
    // seeders, times downloaded, leechers
    Ok(n(8).saturating_add(n(16)))
}
