//! Parity tool: top-k results of each query, one line per hit, in the format of parity.py.
//! Usage: parity [-k N] [queries file, one per line; default: stdin]
//! Output: "# <query>" then "name\tsize\tpeers\ttorrent\tih:fi[,ih:fi...]\tfuzzy" per hit; timings go to stderr.
use std::io::{BufRead, Read};

fn clean(s: &str) -> String {
    s.replace(['\t', '\n', '\r'], " ")
}

fn main() -> anyhow::Result<()> {
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let mut k = 50;
    if args.first().map(|s| s == "-k").unwrap_or(false) {
        k = args[1].parse()?;
        args.drain(..2);
    }
    let mut text = String::new();
    match args.first() {
        Some(p) => text = std::fs::read_to_string(p)?,
        None => {
            std::io::stdin().read_to_string(&mut text)?;
        }
    }
    let t = std::time::Instant::now();
    let ix = bdx_search::Index::open(bdx_search::BASE)?;
    let segs: Vec<&str> = ix.manifest()["segments"].as_array().unwrap().iter().map(|s| s["id"].as_str().unwrap()).collect();
    eprintln!("OPEN\t{:.0}\t{}\t{:?}", t.elapsed().as_secs_f64() * 1000.0, segs.len(), bdx_search::http::retries());
    println!("@ segments {}", segs.join(","));
    for q in text.as_bytes().lines() {
        let q = q?;
        if q.trim().is_empty() {
            continue;
        }
        let (hits, st) = ix.search(&q, k)?;
        eprintln!("TIME\t{q}\t{:.0}\t{}\t{}\t{:.0}\t{:?}", st.ms, st.rounds, st.reqs, st.kb, bdx_search::http::retries());
        println!("# {q}");
        for h in hits {
            let ts: Vec<String> = h.torrents.iter().map(|(ih, fi)| format!("{ih}:{fi}")).collect();
            println!("{}\t{}\t{}\t{}\t{}\t{}", clean(&h.name), h.size, h.peers, clean(&h.torrent), ts.join(","), h.fuzzy as u8);
        }
    }
    Ok(())
}
