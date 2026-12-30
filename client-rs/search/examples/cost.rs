//! cost QUERY...: what a search costs: the first page, then more results as the window asks for them.
fn main() -> anyhow::Result<()> {
    for q in std::env::args().skip(1) {
        // an index of its own: nothing is in memory yet
        let ix = bdx_search::Index::open(&std::env::var("BDX_INDEX").unwrap_or_else(|_| bdx_search::BASE.to_string()))?;
        let (h, s) = ix.search_quick(&q, 200)?;
        print!("{q:32} first {:5} in {:5.0} ms, {:4} reads, {:6.0} KB", h.len(), s.ms, s.reqs, s.kb);
        let (h, s) = ix.search(&q, 2000)?;
        println!(" | 2000: {:5} in {:5.0} ms, {:4} reads, {:6.0} KB", h.len(), s.ms, s.reqs, s.kb);
    }
    Ok(())
}
