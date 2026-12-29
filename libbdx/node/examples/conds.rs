//! conds DIR SAMPLE: conditions on fields over real torrents, the index against looking at every one of them.
use bdx_index::{bencode::B, build::Tor, fields::{Cond, Op}, search::Query};
use bdx_node::store::*;
use bdx_net::Seg;
use std::collections::BTreeSet;
use std::io::BufRead;
use std::time::Instant;

fn main() {
    let a: Vec<String> = std::env::args().collect();
    let _ = std::fs::remove_dir_all(&a[1]);
    let s = Store::open(a[1].as_ref()).unwrap();
    let all = Seg { from: 0, len: 65536 };
    s.set_seg(all).unwrap();
    for l in std::io::BufReader::new(std::fs::File::open(&a[2]).unwrap()).lines() { if let Some(t) = Tor::parse(&l.unwrap()) { s.put(t).unwrap(); if s.full() { s.compact(false).unwrap(); } } }
    s.compact(true).unwrap();
    let groups: Vec<_> = s.all().iter().map(|i| s.get(i).unwrap().unwrap().group()).collect();
    println!("{} torrents", groups.len());
    let c = |f: &str, op, v: B| Cond { field: f.into(), op, value: v };
    let mut bad = 0;
    for (text, conds) in [("", vec![c("res", Op::Least, B::str("2160p"))]), ("", vec![c("res", Op::Is, B::str("1080p")), c("hdr", Op::Is, B::str("dv"))]), ("", vec![c("source", Op::Is, B::str("web-dl")), c("year", Op::Is, B::Int(2024))]),
        ("", vec![c("vcodec", Op::Is, B::str("hevc")), c("kind", Op::Is, B::str("movie"))]), ("", vec![c("khz", Op::Least, B::Int(96)), c("format", Op::Is, B::str("flac"))]), ("the", vec![c("season", Op::Is, B::Int(2)), c("res", Op::Least, B::str("1080p"))]),
        ("", vec![c("year", Op::Is, B::Int(1999))]), ("", vec![c("cut", Op::Is, B::str("extended"))]), ("", vec![c("platform", Op::Is, B::str("windows")), c("arch", Op::Is, B::str("x64"))]), ("live", vec![c("year", Op::Most, B::Int(1980)), c("kind", Op::Is, B::str("music"))])] {
        let q = Query::parse(text).with(&conds);
        let slow = Query { conds: conds.clone(), ..Query::parse(text) };
        let t = Instant::now();
        let f = s.find(&q, all, 1_000_000).unwrap();
        let (ms, more) = (t.elapsed().as_millis(), f.more);
        let got: BTreeSet<Ih> = f.hits.iter().map(|h| h.ih).collect();
        let want: BTreeSet<Ih> = groups.iter().filter(|g| !slow.matches(g).is_empty()).map(|g| g.ih).collect();
        let t = Instant::now();
        let n = s.find(&q, all, 50).unwrap().hits.len();
        println!("{text:5} {:?}: {} of {}, extra {}, more {more}, all in {ms} ms, {n} rows in {} ms", conds.iter().map(|c| format!("{} {:?}", c.field, c.op)).collect::<Vec<_>>(), got.intersection(&want).count(), want.len(), got.difference(&want).count(), t.elapsed().as_millis());
        for d in want.difference(&got).take(3) { println!("   lost {}", groups.iter().find(|g| g.ih == *d).unwrap().name); }
        // a record of the index holds up to 64 files of a torrent, so of a large one it may judge otherwise than the whole does
        if !more && want.difference(&got).count() * 30 > want.len() { bad += 1; }
    }
    println!("{}", if bad > 0 { "FAIL" } else { "PASS" });
}
