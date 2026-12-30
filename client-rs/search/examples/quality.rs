//! quality CASES.tsv [--show CLASS|all] [--json OUT]: how often a search finds what was meant.
//! A case is "class \t query \t word word ...": a result is right when its file and torrent names have all these words
//! (a|b: either). Index: $BDX_INDEX. One line per class: share with a right first result, with one among the first 10,
//! mean 1/place; time and reads.
use bdx_search::common::{norm, words};
use std::io::BufRead;

fn main() -> anyhow::Result<()> {
    let a: Vec<String> = std::env::args().skip(1).collect();
    let opt = |n: &str| a.iter().position(|x| x == n).and_then(|i| a.get(i + 1)).cloned();
    let show = opt("--show");
    let base = std::env::var("BDX_INDEX").unwrap_or_else(|_| bdx_search::BASE.to_string());
    let ix = bdx_search::Index::open(&base)?;
    let mut by: Vec<(String, Vec<(usize, f64, u32, u32)>)> = vec![];
    let mut rows = vec![];
    let _ = ix.search("warm up", 10)?;
    for l in std::io::BufReader::new(std::fs::File::open(&a[0])?).lines() {
        let l = l?;
        let f: Vec<&str> = l.split('\t').collect();
        if f.len() < 3 || l.starts_with('#') { continue; }
        let (class, q, want) = (f[0], f[1], f[2]);
        let (hits, st) = ix.search(q, 50)?;
        let good = |h: &bdx_search::Hit| {
            let text = format!("{} {}", h.name, h.torrent);
            let t = words(&text);
            // single digits and letters are not among words()
            let low = format!(" {} ", norm(&text).chars().map(|c| if c.is_alphanumeric() { c } else { ' ' }).collect::<String>());
            want.split(' ').all(|w| w.split('|').any(|x| { let x = norm(x); t.contains(&x) || low.contains(&format!(" {x} ")) }))
        };
        let place = hits.iter().take(10).position(good).map_or(0, |i| i + 1);
        if show.as_deref() == Some(class) && place != 1 || show.as_deref() == Some("all") {
            let top: Vec<String> = hits.iter().take(3).map(|h| format!("{} [{}] p{}", h.name.chars().take(60).collect::<String>(), h.torrent.chars().take(40).collect::<String>(), h.peers)).collect();
            println!("{class}\t{place}\t{q}\t[{want}]\t{}", if top.is_empty() { "(nothing)".into() } else { top.join(" || ") });
        }
        rows.push(serde_json::json!([class, q, place, hits.len(), st.ms, st.rounds, st.reqs]));
        let i = by.iter().position(|b| b.0 == class).unwrap_or_else(|| { by.push((class.to_string(), vec![])); by.len() - 1 });
        by[i].1.push((place, st.ms, st.rounds, st.reqs));
    }
    println!("{:<12}{:>5}{:>8}{:>8}{:>7}{:>9}{:>9}{:>8}{:>8}", "class", "n", "first", "top10", "MRR", "ms p50", "ms p95", "rounds", "reads");
    for (c, v) in &by {
        let n = v.len() as f64;
        let mut ms: Vec<f64> = v.iter().map(|x| x.1).collect();
        ms.sort_by(f64::total_cmp);
        let share = |f: fn(usize) -> bool| v.iter().filter(|x| f(x.0)).count() as f64 * 100.0 / n;
        println!("{c:<12}{:>5}{:>7.1}%{:>7.1}%{:>7.3}{:>9.0}{:>9.0}{:>8.1}{:>8.0}", v.len(), share(|p| p == 1), share(|p| p > 0),
            v.iter().filter(|x| x.0 > 0).map(|x| 1.0 / x.0 as f64).sum::<f64>() / n, ms[ms.len() / 2], ms[ms.len() * 95 / 100],
            v.iter().map(|x| x.2 as f64).sum::<f64>() / n, v.iter().map(|x| x.3 as f64).sum::<f64>() / n);
    }
    if let Some(p) = opt("--json") { std::fs::write(p, serde_json::to_vec(&rows)?)?; }
    Ok(())
}
