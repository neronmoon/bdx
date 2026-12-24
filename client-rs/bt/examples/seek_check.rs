//! Seek latency in mpv over bdx-bt: plays a file in mpv (no audio/video output), then seeks around it and
//! measures each seek from the command to mpv's playback-restart.
//!   cargo run --release --example seek_check -- <infohash> <file index> [percent ...]
//! BDX_DEBUG=1 also logs HTTP range requests.

use serde_json::Value;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::net::UnixStream;
use std::time::{Duration, Instant};

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    let ih = bt::unhex(&a[1]).expect("infohash");
    let fi: usize = a[2].parse().unwrap();
    let pcts: Vec<f64> = if a.len() > 3 { a[3..].iter().map(|x| x.parse().unwrap()).collect() } else { vec![30.0, 60.0, 85.0, 15.0, 45.0] };
    let cache = format!("/tmp/bdx-seek-check-{}", std::process::id());
    let _ = std::fs::remove_dir_all(&cache);
    let s = bt::Session::start(cache.clone().into(), 0).await.unwrap();
    let port = bt::http::serve(s.clone(), 0).await.unwrap();
    bt::torrent::set_ahead(48 << 20);
    let t = s.torrent(ih);
    let t0 = Instant::now();
    let st = t.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let x = st.status(Some(fi));
            eprintln!("   [{:5.1}s] conns {} {:.1} MB/s have {:.0}/{:.0} MB", t0.elapsed().as_secs_f64(), x.peers, x.rate / 1048576.0, x.have as f64 / 1048576.0, x.size as f64 / 1048576.0);
        }
    });
    let sock = format!("/tmp/bdx-seek-check-{}.sock", std::process::id());
    // BDX_ALT="<ih>:<fi>,..." streams with alternative swarms of the same file
    let url = format!("http://127.0.0.1:{port}/stream/{}/{fi}{}", a[1], std::env::var("BDX_ALT").map(|x| format!("?alt={x}")).unwrap_or_default());
    let mut mpv = std::process::Command::new("mpv").args(["--no-config", "--vo=null", "--ao=null", "--idle=yes", "--cache=yes",
        "--demuxer-max-bytes=512MiB", "--demuxer-readahead-secs=60", "--network-timeout=120", "--msg-level=all=warn",
        &format!("--input-ipc-server={sock}")]).spawn().unwrap();
    let mut c = None;
    for _ in 0..100 { if let Ok(x) = UnixStream::connect(&sock) { c = Some(x); break; } std::thread::sleep(Duration::from_millis(50)); }
    let mut c = c.expect("mpv ipc");
    let (tx, rx) = std::sync::mpsc::channel::<Value>();
    let rd = c.try_clone().unwrap();
    std::thread::spawn(move || for l in BufReader::new(rd).lines() {
        let Ok(l) = l else { break };
        if let Ok(v) = serde_json::from_str::<Value>(&l) { let _ = tx.send(v); }
    });
    let mut send = |v: Value| { let _ = c.write_all(format!("{}\n", serde_json::json!({"command": v})).as_bytes()); };
    let wait = |rx: &std::sync::mpsc::Receiver<Value>, ev: &str, max: f64| -> Option<f64> {
        let t = Instant::now();
        while t.elapsed().as_secs_f64() < max {
            if let Ok(v) = rx.recv_timeout(Duration::from_millis(100)) {
                if v["event"] == ev { return Some(t.elapsed().as_secs_f64()); }
                if v["event"] == "end-file" { println!("end-file {}", v); }
            }
        }
        None
    };
    while rx.try_recv().is_ok() {}
    let tl = Instant::now();
    send(serde_json::json!(["loadfile", url]));
    match wait(&rx, "playback-restart", 120.0) { Some(_) => println!("start {:.1}s", tl.elapsed().as_secs_f64()), None => { println!("FAIL: no start"); } }
    std::thread::sleep(Duration::from_secs(8));
    let mut worst: f64 = 0.0;
    for p in pcts {
        while rx.try_recv().is_ok() {}
        send(serde_json::json!(["seek", p, "absolute-percent"]));
        let r = wait(&rx, "playback-restart", 60.0);
        match r { Some(x) => { println!("seek {p:>3}%: {x:.1}s"); worst = worst.max(x); } None => { println!("seek {p:>3}%: >60s"); worst = 99.0; } }
        std::thread::sleep(Duration::from_secs(5));
    }
    println!("{} worst seek {worst:.1}s", if worst <= 5.0 { "PASS" } else { "FAIL" });
    send(serde_json::json!(["quit"]));
    let _ = mpv.wait();
    let _ = std::fs::remove_dir_all(&cache);
    let _ = std::fs::remove_file(&sock);
}
