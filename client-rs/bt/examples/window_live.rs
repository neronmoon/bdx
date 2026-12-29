//! A window on a live swarm: is what lies ahead of a slow reader filled without holes?
//!   window_live IH FI SECS [IH:FI ...]     100 MB ahead, 50 MB behind, reads 0.6 MB/s; a line every 5 s
use std::time::{Duration, Instant};
const MB: u64 = 1 << 20;

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    let (ih, fi, secs) = (bt::unhex(&a[1]).unwrap(), a[2].parse::<usize>().unwrap(), a[3].parse::<u64>().unwrap());
    let cache = std::path::PathBuf::from(std::env::var("CACHE").unwrap());
    let s = bt::Session::start(cache, 0).await.unwrap();
    let port = bt::http::serve(s.clone(), 0).await.unwrap();
    s.set_windows(vec![((ih, fi), 50 * MB, 100 * MB)], vec![]);
    let alt = a[4..].join(",");
    let url = format!("/stream/{}/{fi}{}", a[1], if alt.is_empty() { String::new() } else { format!("?alt={alt}") });
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut c = tokio::net::TcpStream::connect(("127.0.0.1", port)).await.unwrap();
    c.write_all(format!("GET {url} HTTP/1.1\r\nHost: x\r\nRange: bytes=0-\r\n\r\n").as_bytes()).await.unwrap();
    let (t0, mut read, mut buf, mut last) = (Instant::now(), 0u64, vec![0u8; 1 << 16], Instant::now());
    while t0.elapsed().as_secs() < secs {
        if let Ok(Ok(n)) = tokio::time::timeout(Duration::from_millis(500), c.read(&mut buf)).await { read += n as u64; }
        let due = read as f64 / (0.6 * MB as f64) - t0.elapsed().as_secs_f64();
        if due > 0.0 { tokio::time::sleep(Duration::from_secs_f64(due.min(1.0))).await; }
        if last.elapsed().as_secs() < 5 { continue; }
        last = Instant::now();
        let Some((t, f)) = s.holder(&ih, fi).or_else(|| Some((s.get(&ih)?, fi))) else { continue };
        println!("{:>3.0} s read {:>3} MB, ready ahead {:>3} MB, got {:>3} MB, dropped {} MB | {}", t0.elapsed().as_secs_f64(), read / MB, t.ahead(f) / MB, t.file_got(f) / MB, t.dropped(f) / MB, t.holes(f));
    }
}
