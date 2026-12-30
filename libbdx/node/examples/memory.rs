//! How much memory a store takes while it fills up: memory DUMP [torrents]   (DUMP: json lines, "-": stdin)
use bdx_index::build::Tor;
use bdx_node::store::*;
use std::io::BufRead;

/// Resident memory in MB: all, and without the pages of files.
fn now() -> (u64, u64) {
    let t = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let f = |k: &str| t.lines().find_map(|l| l.strip_prefix(k)?.trim().split(' ').next()?.parse::<u64>().ok()).unwrap_or(0) >> 10;
    (f("VmRSS:"), f("RssAnon:"))
}

fn main() -> anyhow::Result<()> {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let most: usize = a.get(1).map_or(Ok(usize::MAX), |n| n.parse())?;
    let dir = std::env::temp_dir().join(format!("bdx-memory-{}", std::process::id()));
    let s = Store::open(&dir)?;
    s.set_seg(bdx_net::Seg { from: 0, len: 65536 })?;
    let (mut n, mut top, mut size) = (0, 0, 0);
    let from: Box<dyn BufRead> = if a[0] == "-" { Box::new(std::io::stdin().lock()) } else { bdx_index::dump::open(a[0].as_ref())? };
    for l in from.lines() {
        let Some(t) = Tor::parse(&l?) else { continue };
        size += t.body().len();
        s.put(t)?;
        n += 1;
        if s.full() {
            // the peak is inside: another thread looks
            let on = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(true));
            let o = on.clone();
            let w = std::thread::spawn(move || { let mut m = 0; while o.load(std::sync::atomic::Ordering::Relaxed) { m = m.max(now().1); std::thread::sleep(std::time::Duration::from_millis(5)); } m });
            let t = std::time::Instant::now();
            s.compact(false)?;
            on.store(false, std::sync::atomic::Ordering::Relaxed);
            let m = w.join().unwrap();
            top = top.max(m);
            println!("{n} torrents: compact {:.1} s, at most {m} MB, then {:?} MB", t.elapsed().as_secs_f64(), now());
        }
        if n >= most { break; }
    }
    println!("{n} torrents, {} MB of names; at most {top} MB, now {:?} MB", size >> 20, now());
    let _ = std::fs::remove_dir_all(&dir);
    Ok(())
}
