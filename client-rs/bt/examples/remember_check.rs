//! Peers that gave good data are remembered between runs, those that sent garbage are not; PEX flags are counted.
//! Everything is on the loopback, run it without a network:
//!   unshare -rn sh -c 'ip link set lo up; target/release/examples/remember_check'

use sha1::{Digest, Sha1};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

const PIECE: usize = 16384;
const N: usize = 256;

fn msg(id: u8, body: &[u8]) -> Vec<u8> { [&(body.len() as u32 + 1).to_be_bytes()[..], &[id], body].concat() }

/// A seeder of data at 127.0.0.1; pex: peers it tells about, with their flags.
async fn seeder(ih: [u8; 20], data: std::sync::Arc<Vec<u8>>, pex: Vec<(u16, u8)>) -> u16 {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = l.local_addr().unwrap().port();
    tokio::spawn(async move {
        loop {
            let Ok((mut s, _)) = l.accept().await else { return };
            let (data, pex) = (data.clone(), pex.clone());
            tokio::spawn(async move {
                let mut h = [0u8; 68];
                s.read_exact(&mut h).await.ok()?;
                if h[0] != 19 || h[28..48] != ih { return None; }
                let mut o = b"\x13BitTorrent protocol\0\0\0\0\0\x10\0\x04".to_vec();
                o.extend(ih);
                o.extend(format!("-XX0001-{port:012}").bytes());
                o.extend(msg(14, &[]));
                o.extend(msg(1, &[]));
                if !pex.is_empty() {
                    let mut b = vec![2u8];
                    b.extend(format!("d5:added{}:", pex.len() * 6).bytes());
                    for (p, _) in &pex { b.extend([127, 0, 0, 1]); b.extend(p.to_be_bytes()); }
                    b.extend(format!("7:added.f{}:", pex.len()).bytes());
                    b.extend(pex.iter().map(|x| x.1));
                    b.push(b'e');
                    o.extend(msg(20, &b));
                }
                s.write_all(&o).await.ok()?;
                loop {
                    let n = s.read_u32().await.ok()? as usize;
                    let mut m = vec![0u8; n];
                    s.read_exact(&mut m).await.ok()?;
                    if n == 13 && m[0] == 6 {
                        let x = |i: usize| u32::from_be_bytes(m[i..i + 4].try_into().unwrap()) as usize;
                        let at = x(1) * PIECE + x(5);
                        tokio::time::sleep(Duration::from_millis(4)).await;
                        s.write_all(&msg(7, &[&m[1..9], &data[at..at + x(9)]].concat())).await.ok()?;
                    }
                }
                #[allow(unreachable_code)]
                Some(())
            });
        }
    });
    port
}

fn cache(root: &Path, name: &str, ih: &[u8; 20], info: &[u8], peers: Option<&str>) -> PathBuf {
    let d = root.join(name);
    std::fs::create_dir_all(d.join(bt::hex(ih))).unwrap();
    std::fs::write(d.join(bt::hex(ih)).join("info"), info).unwrap();
    if let Some(p) = peers { std::fs::write(d.join(bt::hex(ih)).join("peers"), p).unwrap(); }
    d
}

async fn full(t: &bt::Torrent, limit: u64) -> Option<Duration> {
    let t0 = std::time::Instant::now();
    while t0.elapsed() < Duration::from_secs(limit) {
        if t.status(Some(0)).have == (N * PIECE) as u64 { return Some(t0.elapsed()); }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    None
}

fn is(what: &str, ok: bool) { println!("{} {what}", if ok { "ok  " } else { "FAIL" }); if !ok { std::process::exit(1); } }

#[tokio::main]
async fn main() {
    // a safety catch: with a way out this would announce a made-up torrent to the real DHT
    is("no network but the loopback", std::fs::read_to_string("/proc/net/route").map_or(true, |s| s.lines().count() <= 1));
    let root = std::env::temp_dir().join(format!("bdx-remember-{}", std::process::id()));
    let data: Vec<u8> = (0..N * PIECE).map(|i| (i * 31 + i / PIECE) as u8).collect();
    let mut info = format!("d6:lengthi{}e4:name5:a.bin12:piece lengthi{PIECE}e6:pieces{}:", data.len(), N * 20).into_bytes();
    for p in data.chunks(PIECE) { info.extend(Sha1::digest(p)); }
    info.push(b'e');
    let ih: [u8; 20] = Sha1::digest(&info).into();
    let (data, junk) = (std::sync::Arc::new(data), std::sync::Arc::new(vec![7u8; N * PIECE]));

    let closed = { let l = TcpListener::bind("127.0.0.1:0").await.unwrap(); l.local_addr().unwrap().port() };
    let open = seeder(ih, data.clone(), vec![]).await;
    let good = seeder(ih, data.clone(), vec![(open, 0x10), (closed, 0)]).await;
    let bad = seeder(ih, junk, vec![]).await;
    let at = |p: u16| std::net::SocketAddr::from(([127, 0, 0, 1], p));

    let c1 = cache(&root, "first", &ih, &info, None);
    let s1 = bt::Session::start(c1.clone(), 0).await.unwrap();
    let t1 = s1.torrent(ih);
    t1.want_file(0);
    t1.add_peers([at(bad)]);
    tokio::time::sleep(Duration::from_millis(700)).await;
    t1.add_peers([at(good)]);
    is("the first run has the file", full(&t1, 20).await.is_some());
    let list = std::fs::read_to_string(c1.join(bt::hex(&ih)).join("peers")).unwrap_or_default();
    is("the good peer is remembered", list.contains(&at(good).to_string()));
    is("the one with garbage is not", !list.contains(&at(bad).to_string()));
    tokio::time::sleep(Duration::from_secs(6)).await;
    let st = bt::peer::stats();
    is("PEX: 1 of 1 flagged connected, 0 of 1 others", st.contains("pex_reach=1/1 pex_other=0/1"));

    let s2 = bt::Session::start(cache(&root, "again", &ih, &info, Some(&list)), 0).await.unwrap();
    let t2 = s2.torrent(ih);
    t2.want_file(0);
    let took = full(&t2, 20).await;
    is(&format!("a new run finds them without DHT and trackers: {took:?}"), took.is_some());

    let s3 = bt::Session::start(cache(&root, "without", &ih, &info, None), 0).await.unwrap();
    let t3 = s3.torrent(ih);
    t3.want_file(0);
    tokio::time::sleep(Duration::from_secs(5)).await;
    is("without the list there is nobody to ask", t3.status(Some(0)).have == 0);

    t1.wipe();
    is("deleting the data deletes the list", !c1.join(bt::hex(&ih)).join("peers").exists());
    let _ = std::fs::remove_dir_all(&root);
    println!("PASS");
    std::process::exit(0);
}
