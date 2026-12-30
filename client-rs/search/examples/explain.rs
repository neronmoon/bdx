//! explain QUERY...: what the words of a query are taken for, and the first results. Index: $BDX_INDEX.
fn main() -> anyhow::Result<()> {
    let q = std::env::args().skip(1).collect::<Vec<_>>().join(" ");
    let q = if std::env::args().count() == 1 { std::io::stdin().lines().collect::<Result<Vec<_>, _>>()? } else { vec![q] };
    let base = std::env::var("BDX_INDEX").unwrap_or_else(|_| bdx_search::BASE.to_string());
    let dict = std::env::var("BDX_WORDS").ok().filter(|s| !s.is_empty()).map(|p| bdx_search::words::Words::open(std::path::Path::new(&p))).transpose()?;
    let ix = bdx_search::Index::open(&base)?;
    for q in q {
        println!("=== {q}");
        let pq = bdx_search::common::Query::parse(&q);
        for more in [false, true] {
            let mut p = bdx_search::plan::Plan::new(&pq, dict.as_ref());
            if let (true, Some(d)) = (more, &dict) { p.expand(d); }
            for (i, it) in p.items.iter().enumerate() {
                let a: Vec<String> = p.alts.iter().filter(|a| a.from == i).map(|a| format!("{}{}{}:{}", a.toks.join("+"), if a.prefix { "*" } else { "" }, if a.n > 1 { format!("({} words)", a.n) } else { String::new() }, a.cost)).collect();
                println!("  {} {:?}{} df {}: {}", it.w, it.kind, if it.optional { " optional" } else { "" }, dict.as_ref().map_or(0, |d| d.df(&it.w)), a.join(" "));
            }
        }
        let (h, st) = ix.search(&q, 8)?;
        println!("  {:.0} ms, {} rounds, {} reads, {:.0} KB, {:?} {:?}", st.ms, st.rounds, st.reqs, st.kb, st.layout, st.also);
        for h in h { println!("  {} {} [{}] p{} {}", if h.fuzzy { "~" } else { " " }, h.name, h.torrent.chars().take(50).collect::<String>(), h.peers, h.torrents.len()); }
    }
    Ok(())
}
