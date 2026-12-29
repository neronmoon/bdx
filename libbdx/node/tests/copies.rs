//! A node that keeps everything lays it out as files; another that knows nobody finds that copy through the DHT and searches in it.
use bdx_index::bencode::B;
use bdx_node::mirrors::{place, Mirror};
use bdx_node::node::*;
use bdx_node::publish::*;
use bdx_node::store::*;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

type Log = Arc<Mutex<Vec<String>>>;

/// GET with one range, and PUT and DELETE as a store has them.
fn web(dir: PathBuf, log: Log) -> SocketAddr {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let at = l.local_addr().unwrap();
    std::thread::spawn(move || for s in l.incoming() {
        let (mut s, dir, log) = (s.unwrap(), dir.clone(), log.clone());
        std::thread::spawn(move || {
            let mut had = vec![];
            loop {
                let mut b = [0; 65536];
                while !had.windows(4).any(|w| w == b"\r\n\r\n") { match s.read(&mut b) { Ok(n) if n > 0 => had.extend(&b[..n]), _ => return } }
                let end = had.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
                let q = String::from_utf8(had.drain(..end).collect()).unwrap().to_lowercase();
                let head = |k: &str| q.lines().find_map(|l| l.strip_prefix(k)?.strip_prefix(": ")).unwrap_or("").to_string();
                let mut w = q.split(' ');
                let (method, path) = (w.next().unwrap(), dir.join(w.next().unwrap().trim_start_matches('/')));
                if method != "get" { log.lock().unwrap().push(format!("{method} {}", path.strip_prefix(&dir).unwrap().display())); }
                let (code, body) = match method {
                    "put" => {
                        let n: usize = head("content-length").parse().unwrap();
                        while had.len() < n { match s.read(&mut b) { Ok(n) if n > 0 => had.extend(&b[..n]), _ => return } }
                        let body: Vec<u8> = had.drain(..n).collect();
                        let sum: String = <sha2::Sha256 as sha2::Digest>::digest(&body).iter().map(|b| format!("{b:02x}")).collect();
                        let first = !log.lock().unwrap().iter().any(|l| l == "refused");
                        let refuse = first && path.to_string_lossy().ends_with("rec.000.bin");
                        if refuse { log.lock().unwrap().push("refused".into()); }
                        let good = !refuse && head("content-length") == body.len().to_string() && head("authorization").starts_with("aws4-hmac-sha256 credential=me/") && head("x-amz-content-sha256") == sum && head("cache-control").starts_with("public, max-age=");
                        if good { std::fs::create_dir_all(path.parent().unwrap()).unwrap(); std::fs::write(path, body).unwrap(); ("200 OK", vec![]) } else { ("403 Forbidden", vec![]) }
                    }
                    "delete" => { let _ = std::fs::remove_file(path); ("204 No Content", vec![]) }
                    _ => match std::fs::read(path) {
                        Err(_) => ("404 Not Found", vec![]),
                        Ok(b) => match head("range").strip_prefix("bytes=") { Some(r) => { let (a, z) = r.split_once('-').unwrap(); ("206 Partial Content", b[a.parse().unwrap()..=z.parse::<usize>().unwrap().min(b.len() - 1)].to_vec()) } None => ("200 OK", b) },
                    },
                };
                let _ = s.write_all(format!("HTTP/1.1 {code}\r\nContent-Length: {}\r\n\r\n", body.len()).as_bytes()).and_then(|_| s.write_all(&body));
            }
        });
    });
    at
}

/// A DHT that remembers only who is under the hash of copies: nodes do not find each other there.
async fn dht() -> SocketAddr {
    let s = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let at = s.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut b, mut who) = ([0; 2000], vec![]);
        loop {
            let (n, from) = s.recv_from(&mut b).await.unwrap();
            let Ok(m) = B::decode(&b[..n]) else { continue };
            let (Some(q), Some(a), Some(t)) = (m.get("q").and_then(|q| q.bytes()), m.get("a"), m.get("t")) else { continue };
            let mut r = B::dict([("id", B::str([7u8; 20])), ("nodes", B::str(b"")), ("token", B::str(b"x"))]);
            if a.get("info_hash").and_then(|k| k.bytes()) == Some(&place()) {
                if q == b"announce_peer" { let SocketAddr::V4(f) = from else { continue }; let v = [&f.ip().octets()[..], &f.port().to_be_bytes()].concat(); if !who.contains(&v) { who.push(v); } }
                r.set("values", B::List(who.iter().map(B::str).collect()));
            }
            let _ = s.send_to(&B::dict([("r", r), ("t", t.clone()), ("y", B::str("r"))]).encode(), from).await;
        }
    });
    at
}

async fn until(what: &str, secs: u64, mut f: impl FnMut() -> bool) {
    let t = Instant::now();
    while !f() { assert!(t.elapsed().as_secs() < secs, "not in time: {what}"); tokio::time::sleep(Duration::from_millis(50)).await; }
    eprintln!("{what}: {:?}", t.elapsed());
}

fn film(i: u32) -> bdx_index::build::Tor {
    let mut ih = [0; 20];
    ih[..4].copy_from_slice(&i.wrapping_mul(2654435761).to_be_bytes());
    tor(ih, &format!("Some film {i}"), 1 << 20, &[(format!("film {i}.mkv"), 5_000_000 + i as u64)], i % 100, 1_700_000_000).unwrap()
}

fn node(d: &Path, k: u8, at: SocketAddr, limit: u64, publish: Option<Publish>) -> Arc<Node> {
    let mut o = Options::new(&d.join(k.to_string()));
    (o.open, o.routers) = (false, vec![at.to_string()]);
    (o.rules.every, o.rules.alone, o.rules.limit, o.rules.ip) = (Duration::from_secs(1), Duration::ZERO, limit, Some([11, k, 3, 4].into()));
    (o.work.packets, o.work.local, o.publish) = (0.0, true, publish);
    Node::start(o).unwrap()
}

/// What the list of a copy says: removed ones and the sizes of its parts.
fn look(url: &str) -> Option<(std::collections::HashSet<[u8; 20]>, Vec<u32>)> {
    // a copy has a runtime of its own
    tokio::task::block_in_place(|| { let c = bdx_cdn::Cdn::open(url, None).ok()?; Some((c.circle.gone.clone(), c.circle.parts.iter().map(|p| p.meta.torrents).collect())) })
}

async fn copy(name: &str, store: bool) {
    let d = std::env::temp_dir().join(format!("bdx-copies-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(d.join("www/net")).unwrap();
    let (log, at) = (Log::default(), dht().await);
    let url = format!("http://{}/net", web(d.join("www"), log.clone()));
    let to = if store { Where::Store { url: url.clone(), id: "me".into(), secret: "x".into(), region: "auto".into() } } else { Where::Folder(d.join("www/net")) };
    // it is filled first: a copy is read anew only once an hour
    let a = node(&d, 0, at, 1 << 40, None);
    until("the first keeps the whole circle", 60, || a.store.ready().len == 65536).await;
    for i in 0..3000 { a.store.put(film(i)).unwrap(); }
    a.stop();
    drop(a);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let a = node(&d, 0, at, 1 << 40, Some(Publish { to, url: url.clone(), every: Duration::from_secs(2), keep: Duration::from_secs(4) }));
    until("a copy is there", 60, || d.join("www/net/mirrors.bin").exists()).await;
    // another program finds it knowing only the DHT, and keeps nothing itself
    let b = node(&d, 1, at, 0, None);
    until("the copy is found", 60, || b.others.list().iter().any(|m| m.url == url)).await;
    assert!(b.net.peers().is_empty());
    let mut r = b.find("film 1234", 10).await;
    for _ in 0..20 { if r.whole { break; } tokio::time::sleep(Duration::from_millis(500)).await; r = b.find("film 1234", 10).await; }
    assert!(r.whole && r.hits.iter().any(|h| h.name == "Some film 1234"), "{:?}", a.published.lock().unwrap());
    // what is removed disappears, what is new is added, and the large part is not sent again
    let big = |d: &Path| -> Vec<String> { let mut v: Vec<String> = std::fs::read_dir(d.join("www/net/ix")).unwrap().map(|f| f.unwrap().file_name().into_string().unwrap()).collect(); v.sort(); v };
    until("three thousand are in the copy", 60, || look(&url).is_some_and(|c| c.1.iter().sum::<u32>() == 3000)).await;
    until("the copy is at rest", 30, || big(&d).len() == 1).await;
    let had = big(&d);
    let gone = film(1234).ih;
    a.store.remove(&[gone]).unwrap();
    a.store.put(film(5000)).unwrap();
    until("the copy has changed", 60, || look(&url).is_some_and(|c| c.0.contains(&gone) && c.1.len() == 2)).await;
    assert!(big(&d).contains(&had[0]));
    let u = url.clone();
    let (x, y) = tokio::task::spawn_blocking(move || { let c = bdx_cdn::Cdn::open(&u, None).unwrap(); (c.search("film 1234", 10).unwrap().0.hits, c.search("film 5000", 10).unwrap().0.hits) }).await.unwrap();
    assert!(x.iter().all(|h| h.ih != gone) && y.iter().any(|h| h.name == "Some film 5000"));
    // merged into one: the files of both go once nobody can be reading them
    let s = a.store.clone();
    tokio::task::spawn_blocking(move || s.compact(true)).await.unwrap().unwrap();
    until("old files are gone", 60, || { let v = big(&d); v.iter().filter(|p| std::fs::read_dir(d.join("www/net/ix").join(p)).unwrap().next().is_some()).count() == 1 && !v[0].is_empty() }).await;
    assert!(look(&url).unwrap().0.is_empty());
    if store { let l = log.lock().unwrap(); assert!(l.iter().any(|x| x.starts_with("delete net/ix/")) && l.iter().filter(|x| x.contains(&had[0]) && x.starts_with("put") && x.ends_with("rec.000.bin")).count() == 2 && l.iter().any(|x| x == "refused")); }
    // a short question gets no long answer
    let s = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    s.set_read_timeout(Some(Duration::from_millis(1000))).unwrap();
    let mut buf = [0; 2000];
    for (pad, some) in [(0, false), (1100, true)] {
        let q = B::dict([("a", B::dict([("id", B::str([1u8; 20])), ("pad", B::Bytes(vec![0; pad]))])), ("q", B::str("bdx_mirrors")), ("t", B::str("aa")), ("y", B::str("q"))]).encode();
        s.send_to(&q, ("127.0.0.1", a.net.port())).unwrap();
        let n = s.recv(&mut buf).unwrap_or(0);
        assert!(n <= q.len(), "{n} bytes for {}", q.len());
        let l = B::decode(&buf[..n]).ok().and_then(|m| Some(m.get("r")?.get("mirrors")?.list()?.to_vec())).unwrap_or_default();
        assert_eq!(!l.is_empty(), some);
        for m in l { assert_eq!(Mirror::read(&m, bdx_node::social::now() as i64, true).unwrap().url, url); }
    }
    // the plugin speaks only plain UDP and finds the same copy
    let py = Path::new(env!("CARGO_MANIFEST_DIR")).join("../plugin/test_mirrors.py");
    let o = tokio::process::Command::new("python3").arg(py).arg(at.to_string()).arg(&url).output().await.unwrap();
    assert!(o.status.success(), "{}{}", String::from_utf8_lossy(&o.stdout), String::from_utf8_lossy(&o.stderr));
    eprint!("the plugin: {}", String::from_utf8_lossy(&o.stdout));
    a.stop();
    b.stop();
    let _ = std::fs::remove_dir_all(&d);
}

#[tokio::test(flavor = "multi_thread")]
async fn in_a_folder() { copy("folder", false).await; }

#[tokio::test(flavor = "multi_thread")]
async fn in_a_store() { copy("store", true).await; }
