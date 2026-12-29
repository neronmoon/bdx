//! The first node of all: takes its parts from a copy on a web server and answers from its own disk.
use bdx_index::{build, circle, records};
use bdx_node::node::*;
use bdx_node::store::*;
use std::io::{Read, Write};
use std::path::PathBuf;
use std::time::Duration;

/// A web server that knows only GET with one range.
fn serve(dir: PathBuf) -> std::net::SocketAddr {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let at = l.local_addr().unwrap();
    std::thread::spawn(move || for s in l.incoming() {
        let (mut s, dir) = (s.unwrap(), dir.clone());
        std::thread::spawn(move || {
            let mut had = vec![];
            loop {
                while !had.windows(4).any(|w| w == b"\r\n\r\n") { let mut b = [0; 4096]; match s.read(&mut b) { Ok(n) if n > 0 => had.extend(&b[..n]), _ => return } }
                let end = had.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
                let q = String::from_utf8(had.drain(..end).collect()).unwrap().to_lowercase();
                let path = q.split(' ').nth(1).unwrap().trim_start_matches('/').to_string();
                let Ok(b) = std::fs::read(dir.join(&path)) else { let _ = s.write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n"); continue };
                let r = q.lines().find_map(|l| l.strip_prefix("range: bytes=")).map(|r| { let (a, z) = r.trim().split_once('-').unwrap(); (a.parse::<usize>().unwrap(), z.parse::<usize>().unwrap()) });
                let (code, b) = match r { Some((a, z)) => ("206 Partial Content", &b[a..=z.min(b.len() - 1)]), None => ("200 OK", &b[..]) };
                let _ = s.write_all(format!("HTTP/1.1 {code}\r\nContent-Length: {}\r\n\r\n", b.len()).as_bytes()).and_then(|_| s.write_all(b));
            }
        });
    });
    at
}

#[tokio::test(flavor = "multi_thread")]
async fn from_a_copy() {
    let d = std::env::temp_dir().join(format!("bdx-bulk-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    let tors: Vec<build::Tor> = (0..3000u32).map(|i| {
        let mut ih = [0; 20];
        ih[..4].copy_from_slice(&i.wrapping_mul(2654435761).to_be_bytes());
        tor(ih, &format!("Some film {i}"), 1 << 20, &[(format!("film {i}.mkv"), 5_000_000 + i as u64)], i % 100, 1_700_000_000).unwrap()
    }).collect();
    std::fs::create_dir_all(d.join("www/new")).unwrap();
    std::fs::create_dir_all(d.join("www/rec")).unwrap();
    let mut sorted = tors.clone();
    sorted.sort_by_key(|t| (std::cmp::Reverse(t.np), t.ih));
    build::build(&sorted, &d.join("www/new"), 1000).unwrap();
    let part = circle::part(&d.join("www/new")).unwrap();
    let heads = records::write(&tors, &d.join("www/rec")).unwrap();
    assert_eq!(heads.len(), 256);
    let r = records::Records::new(heads.into_iter().map(|h| h.1).collect());
    std::fs::create_dir_all(d.join("www/ix")).unwrap();
    std::fs::create_dir_all(d.join("www/parts")).unwrap();
    std::fs::rename(d.join("www/new"), d.join("www").join(&part.path)).unwrap();
    std::fs::rename(d.join("www/rec"), d.join("www").join(&r.path)).unwrap();
    let key = ed25519_dalek::SigningKey::from_bytes(&[5; 32]);
    std::fs::write(d.join("www/circle.bin"), circle::Circle::sign(vec![part], Some(r), 1, &key)).unwrap();
    let at = serve(d.join("www"));
    let mut o = Options::new(&d.join("node"));
    (o.dht, o.open) = (false, false);
    (o.rules.every, o.rules.alone, o.rules.limit) = (Duration::from_millis(200), Duration::ZERO, 1 << 40);
    o.mirrors = vec![(format!("http://{at}"), Some(key.verifying_key().to_bytes()))];
    let n = Node::start(o).unwrap();
    for _ in 0..600 { if n.store.len() == 3000 { break; } tokio::time::sleep(Duration::from_millis(100)).await; }
    assert_eq!((n.store.len(), n.keep.raw()), (3000, 0));
    for t in &tors { assert_eq!(n.store.has(&t.ih), Some(sum(t))); }
    let r = n.find("film 1234", 10).await;
    assert!(r.checked == 65536 && r.hits.iter().any(|h| h.name == "Some film 1234"));
    // a typo is corrected by the copy or by our own index
    assert!(!n.find("flim 1234", 10).await.hits.is_empty());
    n.stop();
    let _ = std::fs::remove_dir_all(&d);
}
