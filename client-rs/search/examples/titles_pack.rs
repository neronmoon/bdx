//! titles_pack IN.tsv OUT: the table of titles that clients download (titles.rs) from lines of titles of one film
//! separated by tabs, the best known films first; OUT.zst is what goes to the server.
use sha2::Digest;
use std::collections::BTreeMap;

fn main() -> anyhow::Result<()> {
    let a: Vec<String> = std::env::args().collect();
    let text = std::fs::read_to_string(&a[1])?;
    let (mut m, mut o) = (BTreeMap::new(), 0u64);
    for l in text.lines() {
        // a title of several films belongs to the best known one
        for t in l.split('\t') { m.entry(bdx_search::common::words(t).join(" ")).or_insert(o); }
        o += l.len() as u64 + 1;
    }
    m.remove("");
    let mut b = fst::MapBuilder::memory();
    for (k, v) in &m { b.insert(k, *v)?; }
    let mut f = b.into_inner()?;
    let n = f.len() as u64;
    f.extend_from_slice(text.as_bytes());
    f.extend_from_slice(&n.to_le_bytes());
    let z = zstd::encode_all(&f[..], 19)?;
    println!("{} titles, {:.1} MB, {:.1} MB packed, sha256 {}", m.len(), f.len() as f64 / 1e6, z.len() as f64 / 1e6, sha2::Sha256::digest(&z).iter().map(|x| format!("{x:02x}")).collect::<String>());
    std::fs::write(&a[2], f)?;
    std::fs::write(format!("{}.zst", a[2]), z)?;
    Ok(())
}
