//! Is it worth remembering, between runs, the peers that gave good data? On live torrents:
//!   remember_live learn DIR < LIST      infohashes; downloads up to 8 MB of each and keeps in DIR its metadata and its good peers
//!   remember_live ask DIR 0|1 > out.tsv later: infohash, how many are remembered, with them or without, s to the first block
//! Both ways use the DHT and trackers as usual. Peers often refuse whoever comes back at once, so a run asks each torrent one
//! way only: half of them with, half without; the run with the other number, some time later, asks them the other way. At the end, on stderr: how
//! often dials succeed to peers that PEX calls reachable and to others.
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

const WAIT: Duration = Duration::from_secs(45);
const ENOUGH: u64 = 8 << 20;

fn put(from: &Path, to: &Path, what: &[&str]) { std::fs::create_dir_all(to).unwrap(); for n in what { let _ = std::fs::copy(from.join(n), to.join(n)); } }

/// Seconds to the first block of the biggest file.
async fn first(s: &bt::Session, ih: [u8; 20]) -> Option<f64> {
    let t = s.torrent(ih);
    let t0 = Instant::now();
    let info = t.wait_info(WAIT).await?;
    let f = (0..info.files.len()).max_by_key(|f| info.files[*f].len)?;
    t.want_head(f);
    let mut r = None;
    while t0.elapsed() < WAIT { if t.downloaded() > 0 { r = Some(t0.elapsed().as_secs_f64()); break; } tokio::time::sleep(Duration::from_millis(10)).await; }
    s.forget(&ih, f, &[ih]);
    r
}

async fn learn(s: Arc<bt::Session>, ih: [u8; 20], dir: PathBuf, tmp: PathBuf) -> usize {
    let t = s.torrent(ih);
    let Some(info) = t.wait_info(WAIT).await else { return 0 };
    let Some(f) = (0..info.files.len()).max_by_key(|f| info.files[*f].len) else { return 0 };
    t.want_file(f);
    let t0 = Instant::now();
    while t0.elapsed() < WAIT && t.downloaded() < ENOUGH && t.status(Some(f)).have < info.files[f].len { tokio::time::sleep(Duration::from_millis(100)).await; }
    let h = bt::hex(&ih);
    let n = std::fs::read_to_string(tmp.join(&h).join("peers")).map_or(0, |p| p.lines().count());
    if n > 0 { put(&tmp.join(&h), &dir.join(&h), &["info", "peers"]); }
    s.forget(&ih, f, &[ih]);
    n
}

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    let (ask, dir) = (a[1] == "ask", PathBuf::from(&a[2]));
    let tmp = std::env::temp_dir().join(format!("bdx-remember-live-{}", std::process::id()));
    bt::torrent::set_upload(0);
    let sem = Arc::new(tokio::sync::Semaphore::new(3));
    let mut run = tokio::task::JoinSet::new();
    if !ask {
        let s = bt::Session::start(tmp.clone(), 0).await.unwrap();
        tokio::time::sleep(Duration::from_secs(8)).await;
        for l in std::io::stdin().lines().map_while(Result::ok) {
            let Some(ih) = bt::unhex(l.trim()) else { continue };
            let (s, dir, tmp, sem) = (s.clone(), dir.clone(), tmp.clone(), sem.clone());
            run.spawn(async move { let _p = sem.acquire_owned().await; eprintln!("{} {} peers", bt::hex(&ih), learn(s, ih, dir, tmp).await); });
        }
        while run.join_next().await.is_some() {}
    } else {
        let mut all: Vec<[u8; 20]> = std::fs::read_dir(&dir).unwrap().filter_map(|e| bt::unhex(e.ok()?.file_name().to_str()?)).collect();
        all.sort();
        for ih in &all { let h = bt::hex(ih); put(&dir.join(&h), &tmp.join("with").join(&h), &["info", "peers"]); put(&dir.join(&h), &tmp.join("without").join(&h), &["info"]); }
        let turn: usize = a[3].parse().unwrap();
        let (w, o) = (bt::Session::start(tmp.join("with"), 0).await.unwrap(), bt::Session::start(tmp.join("without"), 0).await.unwrap());
        tokio::time::sleep(Duration::from_secs(8)).await;
        for (i, ih) in all.into_iter().enumerate() {
            let (w, o, dir, sem) = (w.clone(), o.clone(), dir.clone(), sem.clone());
            run.spawn(async move {
                let _p = sem.acquire_owned().await;
                let with = (i + turn) % 2 == 0;
                let x = first(if with { &w } else { &o }, ih).await;
                let n = std::fs::read_to_string(dir.join(bt::hex(&ih)).join("peers")).map_or(0, |p| p.lines().count());
                println!("{}\t{n}\t{}\t{}", bt::hex(&ih), if with { "with" } else { "without" }, x.map_or("-".into(), |x| format!("{x:.2}")));
            });
        }
        while run.join_next().await.is_some() {}
    }
    eprintln!("{}", bt::peer::stats());
    let _ = std::fs::remove_dir_all(&tmp);
    std::process::exit(0);
}
