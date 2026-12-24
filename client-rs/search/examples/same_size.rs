//! same_size <query> | <size>: copies of a file (same size) across the index, with the peers it knows.
//! For a query: the top result's size; prints how many torrents the search itself gave and how many the size table adds.
fn main() -> anyhow::Result<()> {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let q = a.join(" ");
    let base = std::env::var("BDX_BASE").unwrap_or_else(|_| bdx_search::BASE.to_string());
    let t = std::time::Instant::now();
    let idx = bdx_search::Index::open(&base)?;
    eprintln!("open: {:.1}s, {} segments", t.elapsed().as_secs_f64(), idx.manifest()["segments"].as_array().map_or(0, |s| s.len()));
    let (size, from_search) = match q.parse::<u64>() {
        Ok(s) => (s, 0),
        Err(_) => {
            let (h, _) = idx.search(&q, 5)?;
            let h = h.first().ok_or_else(|| anyhow::anyhow!("no results"))?;
            println!("top: {} ({} bytes), {} torrents from the search", h.name, h.size, h.torrents.len());
            (h.size, h.torrents.len())
        }
    };
    let t = std::time::Instant::now();
    let c = idx.same_size(size, 64)?;
    let np: usize = c.iter().map(|x| x.peers.len()).sum();
    println!("same_size: {} copies ({} with peers, {} peers) in {:.0} ms; search gave {}", c.len(), c.iter().filter(|x| !x.peers.is_empty()).count(), np, t.elapsed().as_secs_f64() * 1000.0, from_search);
    for x in c.iter().take(10) { println!("  {}:{} peers {:?}", x.ih, x.fi, x.peers.iter().take(3).collect::<Vec<_>>()); }
    Ok(())
}
