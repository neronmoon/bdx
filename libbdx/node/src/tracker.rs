//! Trackers over HTTP that show everything they have: which torrents, and who shares one of them.
use anyhow::{ensure, Context, Result};
use bdx_index::bencode::B;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use bdx_net::way::{self, Way};

type Ih = [u8; 20];
/// A list longer than this is not read to the end.
const MOST: usize = 256 << 20;

/// The body of an answer. base: http://host:port
async fn get(w: &Way, base: &str, path: &str) -> Result<TcpStream> {
    let host = base.strip_prefix("http://").context("only http")?.trim_end_matches('/');
    let at = if host.contains(':') { host.to_string() } else { format!("{host}:80") };
    let mut s = tokio::time::timeout(Duration::from_secs(5), way::tcp_host(w, &at)).await??;
    // 1.0: the body comes as it is, not in chunks
    s.write_all(format!("GET {path} HTTP/1.0\r\nHost: {host}\r\nUser-Agent: bdx\r\nConnection: close\r\n\r\n").as_bytes()).await?;
    let mut head = vec![];
    while !head.ends_with(b"\r\n\r\n") { ensure!(head.len() < 16 << 10, "a long head"); head.push(s.read_u8().await?); }
    let code = head.split(|c| *c == b' ').nth(1).unwrap_or(b"");
    ensure!(code == b"200", "answered {}", String::from_utf8_lossy(code));
    Ok(s)
}

/// Goes through the whole list; each live torrent is given to one.
pub async fn list(w: &Way, base: &str, limit: Duration, mut one: impl FnMut(Ih)) -> Result<usize> {
    let mut s = get(w, base, "/scrape").await?;
    let (mut b, mut at, mut size, mut n): (Vec<u8>, usize, usize, usize) = (vec![], 0, 0, 0);
    let end = tokio::time::Instant::now() + limit;
    const MARK: &[u8] = b"d8:completei";
    loop {
        // "20:" hash "d8:completei5e…": looked for as it is, a list of hundreds of megabytes is not held in memory
        while let Some(x) = b.get(at..at + 23 + MARK.len() + 12) {
            if &x[..3] == b"20:" && &x[23..23 + MARK.len()] == MARK {
                let live = x[23 + MARK.len()] != b'0';
                if live { one(x[3..23].try_into()?); n += 1; }
                at += 23 + MARK.len();
            } else { at += 1; }
        }
        b.drain(..at);
        at = 0;
        match tokio::time::timeout_at(end, s.read_buf(&mut b)).await { Ok(Ok(0)) | Err(_) => break, Ok(r) => size += r? }
        if size > MOST { break; }
    }
    // the last ones
    b.resize(b.len() + 64, 0);
    while let Some(x) = b.get(at..at + 23 + MARK.len() + 1) { if &x[..3] == b"20:" && &x[23..23 + MARK.len()] == MARK && x[23 + MARK.len()] != b'0' { one(x[3..23].try_into()?); n += 1; } at += 1; }
    Ok(n)
}

/// Peers that the tracker names. We share nothing, so the port is zero and we leave at once.
pub async fn peers(w: &Way, base: &str, ih: Ih) -> Result<Vec<SocketAddr>> {
    let hex: String = ih.iter().map(|b| format!("%{b:02x}")).collect();
    let id: u64 = rand::random();
    let path = |more: &str| format!("/announce?info_hash={hex}&peer_id=-bd0001-{:012}&port=0&uploaded=0&downloaded=0&left=1&compact=1{more}", id % 1_000_000_000_000);
    let mut b = vec![];
    tokio::time::timeout(Duration::from_secs(10), async { get(w, base, &path("&numwant=50")).await?.take(1 << 16).read_to_end(&mut b).await.context("cut short") }).await??;
    let _ = tokio::time::timeout(Duration::from_secs(3), get(w, base, &path("&numwant=0&event=stopped"))).await;
    let v = B::loose(&b)?;
    Ok(v.get("peers").and_then(|p| p.bytes()).unwrap_or(&[]).chunks_exact(6).map(|c| (Ipv4Addr::new(c[0], c[1], c[2], c[3]), u16::from_be_bytes([c[4], c[5]])).into()).collect())
}
