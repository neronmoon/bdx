//! feeds <query> [k]: search every feed of $BDX_FEEDS (or ~/.config/bdx/feeds.json) and show where each came from.
fn main() -> anyhow::Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let q = a.get(1).cloned().unwrap_or_default();
    let k: usize = a.get(2).and_then(|s| s.parse().ok()).unwrap_or(5);
    let t = std::time::Instant::now();
    let ix = bdx_search::Index::open(bdx_search::BASE)?;
    println!("open {:.0} ms", t.elapsed().as_secs_f64() * 1000.0);
    for (name, mirror, n, ok) in &ix.feeds {
        println!("feed {name}: {n} segments from {mirror}, signature {}", if *ok { "OK" } else { "not checked" });
    }
    let (hits, st) = ix.search(&q, k)?;
    println!("{} results, {:.0} ms, {} rounds, {} requests", hits.len(), st.ms, st.rounds, st.reqs);
    for h in hits {
        println!("  {} ({} B) torrents {}", h.name, h.size, h.torrents.iter().map(|t| &t.0[..8]).collect::<Vec<_>>().join(","));
    }
    Ok(())
}
