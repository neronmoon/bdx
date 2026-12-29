//! Local HTTP server for players: GET /stream/<infohash>/<file index>[?alt=<ih>:<fi>,...] with Range, answered as the file downloads.
//! alt: the same file in other torrents (same size); every chunk comes from whichever swarm has it first.

use crate::session::Session;
use crate::unhex;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Listens on 127.0.0.1 (port 0 = any); returns the port.
pub async fn serve(s: Arc<Session>, port: u16) -> std::io::Result<u16> {
    let l = TcpListener::bind(("127.0.0.1", port)).await?;
    let port = l.local_addr()?.port();
    tokio::spawn(async move {
        loop {
            let Ok((c, _)) = l.accept().await else { continue };
            let s = s.clone();
            tokio::spawn(async move { let _ = conn(s, c).await; });
        }
    });
    Ok(port)
}

fn ctype(name: &str) -> &'static str {
    match name.rsplit('.').next().unwrap_or("").to_ascii_lowercase().as_str() {
        "mp3" => "audio/mpeg", "flac" => "audio/flac", "ogg" | "opus" | "oga" => "audio/ogg", "m4a" => "audio/mp4",
        "wav" => "audio/wav", "aac" => "audio/aac", _ => "application/octet-stream",
    }
}

/// Resolves when the player has closed the connection. Data waiting to be read (another request) is not that.
async fn gone(c: &TcpStream) {
    let mut b = [0u8; 1];
    if matches!(c.peek(&mut b).await, Ok(n) if n > 0) { std::future::pending::<()>().await }
}

/// The copy to start with: any torrent whose metadata is here and that has the file. The one with the most of it on disk,
/// then the first asked for; without any, whichever swarm answers first.
async fn first_ready(cands: &[(Arc<crate::Torrent>, usize)], limit: Duration) -> Option<(Arc<crate::Torrent>, usize)> {
    let end = tokio::time::Instant::now() + limit;
    loop {
        let mut best: Option<(u64, usize)> = None;
        for (i, (t, f)) in cands.iter().enumerate() {
            if !t.info().is_some_and(|x| x.files.get(*f).is_some()) { continue; }
            let got = t.file_got(*f);
            if best.is_none_or(|b| got > b.0) { best = Some((got, i)); }
        }
        if let Some((_, i)) = best { return Some(cands[i].clone()); }
        if tokio::time::Instant::now() >= end || cands.iter().all(|(t, _)| t.info().is_some()) { return None; }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn conn(s: Arc<Session>, mut c: TcpStream) -> std::io::Result<()> {
    loop {
        // request head
        let mut head = vec![];
        let mut b = [0u8; 1];
        while !head.ends_with(b"\r\n\r\n") {
            if c.read(&mut b).await? == 0 { return Ok(()); }
            head.push(b[0]);
            if head.len() > 16384 { return Ok(()); }
        }
        let head = String::from_utf8_lossy(&head).into_owned();
        let path = head.split_whitespace().nth(1).unwrap_or("/").to_string();
        let range = head.lines().find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.trim().eq_ignore_ascii_case("range").then(|| v.trim().to_string())
        });
        let (path, query) = path.split_once('?').unwrap_or((&path, ""));
        let alts: Vec<([u8; 20], usize)> = query.split('&').filter_map(|kv| kv.strip_prefix("alt=")).flat_map(|v| v.split(','))
            .filter_map(|x| { let (h, f) = x.split_once(':')?; Some((unhex(h)?, f.parse().ok()?)) }).collect();
        let parts: Vec<&str> = path.trim_matches('/').split('/').collect();
        let (Some(ih), Some(fi)) = (parts.get(1).and_then(|x| unhex(x)), parts.get(2).and_then(|x| x.parse::<usize>().ok())) else {
            c.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n").await?;
            continue;
        };
        // every swarm is searched at once; the first that knows the file starts, the others join it below
        let key = (ih, fi);
        let mut cands = vec![(s.torrent(ih), fi)];
        for (h, f) in &alts { if !cands.iter().any(|x| x.0.ih == *h) { cands.push((s.torrent(*h), *f)); } }
        let ready = match s.holder(&key.0, key.1) {
            // the file is shared already: its first torrent has the copy
            Some(x) => Some(x),
            None => tokio::select! { x = first_ready(&cands, Duration::from_secs(90)) => x, _ = gone(&c) => return Ok(()) },
        };
        let Some((t, fi)) = ready else {
            let known = cands.iter().all(|(t, _)| t.info().is_some());
            c.write_all(if known { &b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"[..] } else { &b"HTTP/1.1 504 Gateway Timeout\r\nContent-Length: 0\r\n\r\n"[..] }).await?;
            return Ok(());
        };
        let Some(e) = t.info().and_then(|i| i.files.get(fi).cloned()) else { return Ok(()) };
        s.apply_windows();
        t.want_file(fi);
        let size = e.len;
        let (mut start, mut end) = (0u64, size.saturating_sub(1));
        if let Some(r) = range.as_deref().and_then(|r| r.strip_prefix("bytes=")) {
            let (a, z) = r.split(',').next().unwrap_or("").split_once('-').unwrap_or(("", ""));
            if a.is_empty() {
                start = size.saturating_sub(z.parse().unwrap_or(0));
            } else {
                start = a.parse().unwrap_or(0);
                if let Ok(z) = z.parse::<u64>() { end = z.min(end); }
            }
        }
        if start >= size {
            c.write_all(format!("HTTP/1.1 416 Range Not Satisfiable\r\nContent-Range: bytes */{size}\r\nContent-Length: 0\r\n\r\n").as_bytes()).await?;
            continue;
        }
        let mut h = format!("HTTP/1.1 {}\r\nContent-Type: {}\r\nAccept-Ranges: bytes\r\nContent-Length: {}\r\n",
                            if range.is_some() { "206 Partial Content" } else { "200 OK" }, ctype(&e.path), end - start + 1);
        if range.is_some() { h += &format!("Content-Range: bytes {start}-{end}/{size}\r\n"); }
        h += "\r\n";
        c.write_all(h.as_bytes()).await?;
        let rd = t.reader(fi);
        // other swarms with the same file: one group, joined as their metadata shows the same size
        let mut pending: Vec<(Arc<crate::Torrent>, usize)> = cands.into_iter().filter(|(x, _)| x.ih != t.ih).collect();
        let g = if pending.is_empty() { None } else { s.group(key, &t, fi, size).ok() };
        let grd = g.as_ref().map(|g| g.reader());
        let mut buf = vec![0u8; 256 << 10];
        let mut pos = start;
        let dbg = std::env::var_os("BDX_DEBUG").is_some();
        let t0 = std::time::Instant::now();
        if dbg { eprintln!("http: GET {fi} from {:.1} MB ({start})", start as f64 / 1048576.0); }
        let _log = Log(dbg, start, t0, g.clone());
        if dbg && !alts.is_empty() { eprintln!("http: {} alternative swarms", alts.len()); }
        while pos <= end {
            let want = ((end - pos + 1) as usize).min(buf.len());
            let tw = std::time::Instant::now();
            if let Some(g) = &g {
                pending.retain(|(at, af)| match at.info() {
                    Some(i) if i.files.get(*af).map_or(false, |x| x.len == size) => { g.add(at.clone(), *af); false }
                    Some(_) => false,
                    None => true,
                });
            }
            // a player that seeks drops the connection: its old position must not be downloaded before the new one
            let n = {
                let read = async {
                    match &grd {
                        Some(g) => g.read(pos, &mut buf[..want], Duration::from_secs(180)).await,
                        None => rd.read(pos, &mut buf[..want], Duration::from_secs(180)).await,
                    }
                };
                tokio::pin!(read);
                loop {
                    tokio::select! {
                        biased;
                        r = &mut read => break r?,
                        _ = gone(&c) => return Ok(()),
                        _ = tokio::time::sleep(Duration::from_secs(20)) => for (at, _) in &pending { at.keep(); }
                    }
                }
            };
            if dbg && tw.elapsed() > Duration::from_millis(300) {
                eprintln!("http: waited {:.2}s at {:.1} MB (+{:.1} MB into the stream)", tw.elapsed().as_secs_f64(), pos as f64 / 1048576.0, (pos - start) as f64 / 1048576.0);
            }
            if n == 0 { return Ok(()); }
            if dbg && pos == start { eprintln!("http: first bytes at {:.1} MB after {:.2}s", start as f64 / 1048576.0, t0.elapsed().as_secs_f64()); }
            c.write_all(&buf[..n]).await?;
            pos += n as u64;
        }
    }
}

/// Logs the end of a range response (BDX_DEBUG), with what each swarm of a group brought.
struct Log(bool, u64, std::time::Instant, Option<Arc<crate::group::Group>>);
impl Drop for Log {
    fn drop(&mut self) {
        if !self.0 { return; }
        eprintln!("http: closed {:.1} MB stream after {:.1}s", self.1 as f64 / 1048576.0, self.2.elapsed().as_secs_f64());
        if let Some(g) = &self.3 {
            for (ih, proven, bad, got) in g.summary() { eprintln!("http:   swarm {ih} proven={proven} bad={bad} filled {:.1} MB", got as f64 / 1048576.0); }
        }
    }
}
