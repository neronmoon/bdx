//! The whole of a search in another program: one package, no node, nothing left running.
//!   cargo run --release -p bdx-cdn --example search -- big buck bunny
use serde_json::json;

fn main() -> anyhow::Result<()> {
    let text = std::env::args().skip(1).collect::<Vec<_>>().join(" ");
    // once per program: the list of files is read here and connections stay open
    let index = bdx_cdn::Cdn::open("https://bdx.balc.one/net", None)?;
    let a = index.v1(&json!({ "text": text, "limit": 20, "adult": false }))?;
    for h in a["hits"].as_array().unwrap() {
        println!("{:>5} peers  {}", h["peers"], h["name"].as_str().unwrap());
        for f in h["files"].as_array().unwrap().iter().take(3) { println!("             {} ({} MB)", f["path"].as_str().unwrap(), f["size"].as_u64().unwrap() >> 20); }
        println!("             {}", h["magnet"].as_str().unwrap());
    }
    Ok(())
}
