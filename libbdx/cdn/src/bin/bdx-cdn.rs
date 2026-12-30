//! bdx-cdn ADDRESS QUERY...          searches a copy
//! bdx-cdn ADDRESS --json QUESTION    a question and an answer in JSON, see docs/search-api.md
//! bdx-cdn ADDRESS --peers INFOHASH   peers that had it when it was found
//! bdx-cdn ADDRESS --answers QUERIES N   first N answers to each query of a file, a line of infohash:peers
//! bdx-cdn ADDRESS --time QUERIES N   times the first N queries of a file, each word read for the first time
use anyhow::{bail, Result};
use bdx_cdn::Cdn;
use bdx_index::search::Query;
use std::time::Instant;

fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().skip(1).collect();
    if a.len() < 2 { bail!("bdx-cdn ADDRESS QUERY... | bdx-cdn ADDRESS --time QUERIES N"); }
    let t = Instant::now();
    let c = Cdn::open(&a[0], None)?;
    eprintln!("open {:.0?}: {} torrents", t.elapsed(), c.circle.parts.iter().map(|p| p.meta.torrents as u64).sum::<u64>());
    if a[1] == "--time" { return time(&c, &a[2], a[3].parse()?); }
    if a[1] == "--json" { println!("{}", c.v1(&serde_json::from_str(&a[2])?)?); return Ok(()); }
    if a[1] == "--peers" {
        let ih: Vec<u8> = (0..20).map(|i| Ok(u8::from_str_radix(a[2].get(i * 2..i * 2 + 2).unwrap_or("?"), 16)?)).collect::<Result<_>>()?;
        let t = Instant::now();
        let l = c.addresses(&ih.try_into().unwrap())?;
        eprintln!("{:.0?}", t.elapsed());
        for p in l { println!("{p}"); }
        return Ok(());
    }
    if a[1] == "--answers" {
        for q in std::fs::read_to_string(&a[2])?.lines() {
            let f = c.find(&Query::parse(q), a[3].parse()?)?;
            println!("{q}\t{}\t{}", f.more, f.hits.iter().map(|h| format!("{}:{}", h.ih.iter().map(|b| format!("{b:02x}")).collect::<String>(), h.peers)).collect::<Vec<_>>().join(" "));
        }
        return Ok(());
    }
    let t = Instant::now();
    let (f, said) = c.search(&a[1..].join(" "), 30)?;
    for h in &f.hits { println!("{} {:6} {}  [{} of {}] {}", h.ih.iter().map(|b| format!("{b:02x}")).collect::<String>(), h.peers, h.name, h.files.len(), h.total, h.files[0].path); }
    println!("{} hits, more {}, {} rounds {} reads {} KB {:.0?}", f.hits.len(), f.more, f.rounds, f.reads, f.bytes / 1000, t.elapsed());
    if let Some(s) = said { println!("also looked for: {s}"); }
    Ok(())
}

fn time(c: &Cdn, file: &str, n: usize) -> Result<()> {
    let (mut ms, mut reads, mut rounds, mut kb, mut slow, mut failed) = (vec![], vec![], vec![], vec![], vec![], 0);
    for q in std::fs::read_to_string(file)?.lines().take(n) {
        let t = Instant::now();
        match c.find(&Query::parse(q), 50) {
            Ok(f) => {
                let e = t.elapsed().as_secs_f64() * 1000.0;
                ms.push(e); reads.push(f.reads as f64); rounds.push(f.rounds as f64); kb.push(f.bytes as f64 / 1000.0);
                slow.push((e, q.to_string(), f.rounds, f.reads, f.bytes / 1000));
            }
            Err(e) => { failed += 1; eprintln!("{q}: {e:#}"); }
        }
    }
    let p = |v: &mut Vec<f64>, x: f64| { v.sort_by(|a, b| a.total_cmp(b)); v[((v.len() - 1) as f64 * x) as usize] };
    println!("{} queries, failed {failed}: ms p50 {:.0} p90 {:.0} p95 {:.0} max {:.0}; reads p50 {} p95 {}; rounds p50 {} p95 {}; KB p50 {:.0} p95 {:.0}; read, again, bytes {:?}", ms.len(), p(&mut ms, 0.5), p(&mut ms, 0.9), p(&mut ms, 0.95), p(&mut ms, 1.0),
        p(&mut reads, 0.5), p(&mut reads, 0.95), p(&mut rounds, 0.5), p(&mut rounds, 0.95), p(&mut kb, 0.5), p(&mut kb, 0.95), c.counts());
    slow.sort_by(|a, b| b.0.total_cmp(&a.0));
    for s in &slow[..slow.len().min(6)] { println!("    {:.0} ms {:?}: {} rounds {} reads {} KB", s.0, s.1, s.2, s.3, s.4); }
    Ok(())
}
