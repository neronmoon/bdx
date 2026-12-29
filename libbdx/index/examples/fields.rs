//! fields DUMP: what the names of a dump say, a line for each torrent.
use bdx_index::{bencode::B, fields};
use std::io::BufRead;
fn show(b: &B) -> String { match b { B::Int(n) => n.to_string(), B::Bytes(_) => b.text().unwrap_or("").into(), B::List(l) => format!("[{}]", l.iter().map(show).collect::<Vec<_>>().join(" ")), B::Dict(d) => d.iter().map(|(k, v)| format!("{}={}", String::from_utf8_lossy(k), show(v))).collect::<Vec<_>>().join("; ") } }
fn main() {
    for l in std::io::BufReader::new(std::fs::File::open(std::env::args().nth(1).unwrap()).unwrap()).lines() {
        let v: serde_json::Value = serde_json::from_str(&l.unwrap()).unwrap();
        let files: Vec<(&str, u64)> = v["files"].as_array().unwrap().iter().map(|f| (f[0].as_str().unwrap(), f[1].as_u64().unwrap_or(0))).collect();
        println!("{}\t{}", v["name"].as_str().unwrap_or("").replace(['\t', '\n'], " "), show(&fields::of(v["name"].as_str().unwrap_or(""), &files)));
    }
}
