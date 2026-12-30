//! typed [PAUSE_MS] QUERY...: every query is typed word by word with a pause after each; the search for what is there so far is
//! given up for the next one, as in the window. Prints how long the whole query took from its last word.
use std::sync::{atomic::Ordering::Relaxed, Arc};
use std::time::{Duration, Instant};

fn main() -> anyhow::Result<()> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let pause = args.first().and_then(|a| a.parse().ok()).inspect(|_| { args.remove(0); }).unwrap_or(700);
    let ix = Arc::new(bdx_search::Index::open(&std::env::var("BDX_INDEX").unwrap_or_else(|_| bdx_search::BASE.to_string()))?);
    let _ = ix.search("warm", 1)?;
    for q in args {
        let w: Vec<&str> = q.split(' ').collect();
        let mut old: Option<(bdx_search::http::Stop, std::thread::JoinHandle<()>)> = None;
        for i in 1..=w.len() {
            let t = Instant::now();
            // one search at a time: the last one has to end first
            if let Some((s, h)) = old.take() { s.store(true, Relaxed); let _ = h.join(); }
            let left = t.elapsed().as_millis();
            let (ix, part, stop) = (ix.clone(), w[..i].join(" "), bdx_search::http::Stop::default());
            let s = stop.clone();
            let h = std::thread::spawn(move || {
                let r = bdx_search::http::stoppable(Some(s), || ix.search_quick(&part, 200));
                println!("  {part:32} {:6} ms after {left} ms for the last one: {}", t.elapsed().as_millis(), match r { Ok(r) => format!("{} results, {:.0} KB", r.0.len(), r.1.kb), Err(e) => e.to_string() });
            });
            if i == w.len() { let _ = h.join(); } else { old = Some((stop, h)); std::thread::sleep(Duration::from_millis(pause)); }
        }
    }
    Ok(())
}
