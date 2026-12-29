//! A node killed at any moment keeps every record it had confirmed.
use bdx_net::Seg;
use bdx_node::store::*;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;

fn make(i: u32) -> bdx_index::build::Tor {
    let mut ih = [0; 20];
    ih[..4].copy_from_slice(&i.wrapping_mul(2654435761).to_be_bytes());
    ih[4..8].copy_from_slice(&i.to_be_bytes());
    tor(ih, &format!("torrent number {i}"), 1 << 20, &[(format!("file {i}.mkv"), 5_000_000 + i as u64)], i % 100, 1_700_000_000).unwrap()
}

/// Runs only as a child: writes until it is killed, says what is confirmed.
#[test]
fn child() {
    let Ok(d) = std::env::var("BDX_KILL_DIR") else { return };
    let s = Store::open(&PathBuf::from(d)).unwrap();
    s.set_seg(Seg { from: 0, len: 65536 }).unwrap();
    let from: u32 = std::env::var("BDX_KILL_FROM").unwrap().parse().unwrap();
    std::thread::scope(|x| {
        x.spawn(|| loop { s.compact(rand::random::<u8>() < 60).unwrap(); });
        for i in from.. {
            s.put(make(i)).unwrap();
            if i % 7 == 0 && i > 20 { s.remove(&[make(i - 14).ih]).unwrap(); }
            println!("done {i}");
        }
    });
}

#[test]
fn killed() {
    let d = std::env::temp_dir().join(format!("bdx-kill-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    let mut next = 0u32;
    for round in 0..25u64 {
        let mut c = std::process::Command::new(std::env::current_exe().unwrap()).args(["child", "--exact", "--nocapture", "--test-threads=1"])
            .env("BDX_KILL_DIR", &d).env("BDX_KILL_FROM", next.to_string()).stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::null()).spawn().unwrap();
        let out = BufReader::new(c.stdout.take().unwrap());
        let h = std::thread::spawn(move || out.lines().map_while(Result::ok).filter_map(|l| l.rsplit_once("done ").and_then(|x| x.1.parse::<u32>().ok())).last());
        std::thread::sleep(std::time::Duration::from_millis(60 + round * 37 % 400));
        c.kill().unwrap();
        c.wait().unwrap();
        if let Some(n) = h.join().unwrap() { next = n + 1; }
        let s = Store::open(&d).unwrap();
        for i in 0..next {
            let gone = (i + 14) % 7 == 0 && i + 14 < next && i + 14 > 20;
            // the last removal may have been made or not
            if i + 14 >= next { assert!(s.has(&make(i).ih).is_some() || (i + 14) % 7 == 0, "round {round}: {i} of {next} is lost"); continue; }
            assert_eq!(s.has(&make(i).ih).is_some(), !gone, "round {round}: {i} of {next}");
        }
    }
    assert!(next > 1000, "only {next} records in all rounds");
    let _ = std::fs::remove_dir_all(&d);
}
