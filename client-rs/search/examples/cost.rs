//! cost QUERY...: what a search costs on this line the way the window asks for it: 200 quick results, then 2000 of the same.
//! Every argument is a query, all in one process. Received bytes are those of the whole machine.
fn rx() -> u64 {
    let s = std::fs::read_to_string("/proc/net/dev").unwrap_or_default();
    s.lines().filter_map(|l| l.trim().split_once(':')).filter(|(n, _)| n.starts_with("wl") || n.starts_with("en") || n.starts_with("eth"))
        .filter_map(|(_, v)| v.split_whitespace().next()?.parse::<u64>().ok()).sum()
}

fn main() -> anyhow::Result<()> {
    let base = std::env::var("BDX_BASE").unwrap_or_else(|_| bdx_search::BASE.to_string());
    let ix = bdx_search::Index::open(&base)?;
    let _ = ix.search("warm", 1)?;
    for q in std::env::args().skip(1) {
        let mut first: Vec<(String, u64)> = vec![];
        for k in [200, 2000] {
            let (a, t) = (rx(), std::time::Instant::now());
            let (h, st) = if k == 200 { ix.search_quick(&q, k)? } else { ix.search(&q, k)? };
            println!("{q:24} k {k:4}: {:6} ms, {} rounds, {:4} reads, {:6.0} KB, received {:6} KB, {} results", t.elapsed().as_millis(), st.rounds, st.reqs, st.kb, (rx() - a) / 1024, h.len());
            if k == 200 { first = h.iter().take(20).map(|h| (h.name.clone(), h.size)).collect(); }
            else { println!("{:24} of the first 20 shown, {} are in the full answer's first 20", "", h.iter().take(20).filter(|h| first.contains(&(h.name.clone(), h.size))).count()); }
        }
    }
    Ok(())
}
