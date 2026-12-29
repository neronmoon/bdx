//! Real torrents: how many answer a condition, say otherwise, or say nothing. unsaid SAMPLE.jsonl WORD
use bdx_index::bencode::B;
use bdx_index::build::Tor;
use bdx_index::fields::{of, of_file, unsaid, Cond, Op};
use std::io::BufRead;

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let c = |f: &str, op, v: B| Cond { field: f.into(), op, value: v };
    let sets = [("res >= 1080p", vec![c("res", Op::Least, B::str("1080p"))]), ("year = 2024", vec![c("year", Op::Is, B::Int(2024))]), ("season = 1", vec![c("season", Op::Is, B::Int(1))]), ("vcodec = hevc", vec![c("vcodec", Op::Is, B::str("hevc"))])];
    let mut n = vec![[0u32; 3]; sets.len()];
    let (mut bad, mut all) = (0, 0);
    let mut spent = std::time::Duration::ZERO;
    for l in std::io::BufReader::new(std::fs::File::open(&a[1]).unwrap()).lines() {
        let l = l.unwrap();
        if Tor::parse(&l).is_none() { continue; }
        let v: serde_json::Value = serde_json::from_str(&l).unwrap();
        let name = v["name"].as_str().unwrap_or("");
        if !name.to_lowercase().contains(&a[2]) { continue; }
        all += 1;
        let f: Vec<(&str, u64)> = v["files"].as_array().unwrap().iter().map(|f| (f[0].as_str().unwrap_or(""), f[1].as_u64().unwrap_or(0))).collect();
        let whole = of(name, &f);
        for (i, (_, c)) in sets.iter().enumerate() {
            let yes = f.iter().any(|x| c.iter().all(|c| c.among(&of_file(&whole, x.0))));
            let s = std::time::Instant::now();
            let no = unsaid(name, &f, c);
            spent += s.elapsed();
            if yes && !no.is_empty() { bad += 1; }
            n[i][if yes { 0 } else if no.is_empty() { 1 } else { 2 }] += 1;
        }
    }
    println!("{all} torrents, {:.1} us each, counted twice {bad}", spent.as_micros() as f64 / (all * sets.len() as u32).max(1) as f64);
    for (i, s) in sets.iter().enumerate() { println!("{}: yes {} no {} unknown {}", s.0, n[i][0], n[i][1], n[i][2]); }
    println!("{}", if bad == 0 && all > 0 { "PASS" } else { "FAIL" });
}
