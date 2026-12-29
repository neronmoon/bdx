//! Playing a file that is kept only around the place it is read at: every byte read is compared with the original, and the
//! disk space is measured. Run by exp/25-stream-window/run.sh.
//!   window_check OUT_DIR ORIGINAL PEER_PORT IH:FI [IH:FI ...]      the first torrent is the one played, the others have the same file

use std::io::{Read, Write};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::time::{Duration, Instant};

const MB: u64 = 1 << 20;
const BEHIND: u64 = 20 * MB;
const AHEAD: u64 = 60 * MB;

struct Player { c: std::net::TcpStream, at: u64 }

impl Player {
    fn open(port: u16, path: &str, at: u64) -> Player {
        let mut c = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        c.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
        write!(c, "GET {path} HTTP/1.1\r\nHost: x\r\nRange: bytes={at}-\r\n\r\n").unwrap();
        let (mut h, mut b) = (vec![], [0u8; 1]);
        while !h.ends_with(b"\r\n\r\n") { c.read_exact(&mut b).unwrap(); h.push(b[0]); }
        Player { c, at }
    }

    /// Reads n bytes at mbs MB/s; false when any differs from the original.
    fn play(&mut self, orig: &std::fs::File, n: u64, mbs: f64) -> bool {
        let (t0, end) = (Instant::now(), self.at + n);
        let (mut a, mut b, mut got) = (vec![0u8; 1 << 18], vec![0u8; 1 << 18], 0u64);
        while self.at < end {
            let m = ((end - self.at) as usize).min(a.len());
            self.c.read_exact(&mut a[..m]).expect("the stream ended");
            orig.read_exact_at(&mut b[..m], self.at).unwrap();
            if a[..m] != b[..m] { println!("  bytes differ near {}", self.at); return false; }
            self.at += m as u64;
            got += m as u64;
            let due = got as f64 / MB as f64 / mbs;
            std::thread::sleep(Duration::from_secs_f64((due - t0.elapsed().as_secs_f64()).max(0.0)));
        }
        true
    }
}

/// Disk space of every data file below a folder.
fn disk(d: &std::path::Path) -> Vec<u64> {
    let mut v = vec![];
    for e in std::fs::read_dir(d).into_iter().flatten().flatten() {
        if e.path().is_dir() { v.extend(disk(&e.path())); } else if e.file_name() == "data" { v.push(e.metadata().unwrap().blocks() * 512); }
    }
    v
}

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let (cache, orig) = (std::path::PathBuf::from(&a[1]), std::fs::File::open(&a[2]).unwrap());
    let size = orig.metadata().unwrap().len();
    let ks: Vec<([u8; 20], usize)> = a[4..].iter().map(|x| { let (h, f) = x.split_once(':').unwrap(); (bt::unhex(h).unwrap(), f.parse().unwrap()) }).collect();
    let rt = tokio::runtime::Runtime::new().unwrap();
    let _g = rt.enter();
    let s = rt.block_on(bt::Session::start(cache.clone(), 0)).unwrap();
    let port = rt.block_on(bt::http::serve(s.clone(), 0)).unwrap();
    for k in &ks { s.torrent(k.0).add_peers([format!("127.0.0.1:{}", a[3]).parse().unwrap()]); }
    let alt = ks[1..].iter().map(|k| format!("{}:{}", bt::hex(&k.0), k.1)).collect::<Vec<_>>().join(",");
    let path = format!("/stream/{}/{}{}", bt::hex(&ks[0].0), ks[0].1, if alt.is_empty() { String::new() } else { format!("?alt={alt}") });
    let mut bad = 0;
    let mut say = |ok: bool, what: String| { println!("  {} {what}", if ok { "PASS" } else { "FAIL" }); bad += !ok as u32; };
    // the ends of the file, pieces at the borders and what a second of reading brings are on top of the window
    let most = BEHIND + AHEAD + 8 * MB + 16 * MB;
    let holder = || s.holder(&ks[0].0, ks[0].1).unwrap_or_else(|| (s.torrent(ks[0].0), ks[0].1));
    let mb = |v: &[u64]| v.iter().map(|x| format!("{}", x / MB)).collect::<Vec<_>>().join("+");
    let down = || ks.iter().map(|k| s.torrent(k.0).downloaded()).sum::<u64>();

    s.set_windows(vec![(ks[0], BEHIND, AHEAD)], vec![]);
    let mut p = Player::open(port, &path, 0);
    // for longer than the places a player left are remembered
    let ok = p.play(&orig, 200 * MB, 9.0);
    say(ok, "200 MB played, the same as the original".into());
    std::thread::sleep(Duration::from_secs(17));
    let (d, n) = (disk(&cache), down());
    say(d.iter().all(|x| *x <= most), format!("disk {} MB of {}, at most {} each", mb(&d), size / MB, most / MB));
    let (t, f) = holder();
    say(t.ahead(f) >= AHEAD - 8 * MB, format!("{} MB ready ahead", t.ahead(f) / MB));
    std::thread::sleep(Duration::from_secs(3));
    say(down() == n, format!("a paused player: nothing more comes ({} MB in all)", n / MB));
    say(t.dropped(f) > 80 * MB, format!("{} MB deleted", t.dropped(f) / MB));

    drop(p);
    let mut p = Player::open(port, &path, size - 90 * MB);
    let ok = p.play(&orig, 40 * MB, 100.0);
    say(ok, "a jump forward".into());
    drop(p);
    let mut p = Player::open(port, &path, 30 * MB);
    let ok = p.play(&orig, 60 * MB, 100.0);
    say(ok, "a jump back to what was deleted".into());
    std::thread::sleep(Duration::from_secs(17));
    let d = disk(&cache);
    say(d.iter().all(|x| *x <= most), format!("disk {} MB after the jumps", mb(&d)));

    // the list of pieces on the disk names only good ones
    let (t, f) = holder();
    let info = t.info().unwrap();
    let dir = cache.join(bt::hex(&t.ih));
    let (have, data) = (std::fs::read(dir.join("have")).unwrap(), std::fs::File::open(dir.join("data")).unwrap());
    let named: Vec<u32> = (0..info.npieces()).filter(|p| have[*p as usize] == 1).collect();
    let good = named.iter().filter(|p| { let mut b = vec![0u8; info.piece_size(**p) as usize]; data.read_exact_at(&mut b, **p as u64 * info.piece_len).unwrap(); t.check(&info, **p, &b) == Some(true) }).count();
    say(good == named.len() && good > 0, format!("{good} of {} pieces in the list are right", named.len()));

    // the same file is also a download: it comes whole, though a player reads it
    s.set_windows(vec![(ks[0], BEHIND, AHEAD)], vec![ks[0]]);
    let t0 = Instant::now();
    while t.status(Some(f)).have < size && t0.elapsed() < Duration::from_secs(60) { std::thread::sleep(Duration::from_millis(200)); }
    std::thread::sleep(Duration::from_secs(1));
    say(t.status(Some(f)).have == size, format!("as a download it comes whole: {} of {} MB", t.status(Some(f)).have / MB, size / MB));
    let ok = p.play(&orig, size - p.at, 1000.0) && Player::open(port, &path, 0).play(&orig, size, 1000.0);
    say(ok, "all of it is the same as the original".into());
    std::process::exit((bad > 0) as i32);
}
