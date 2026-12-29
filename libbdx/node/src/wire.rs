//! Queries and answers as they go between nodes.
use anyhow::{bail, Context, Result};
use bdx_index::bencode::B;
use bdx_index::search::{FileRec, Found, Hit, Query, Term};

/// Files of a torrent that go with an answer; the rest is asked for when someone looks.
pub const FILES: usize = 8;
const WORDS: usize = 64;

fn strs(v: &[String]) -> B { B::List(v.iter().map(B::str).collect()) }
fn texts(b: Option<&B>) -> Result<Vec<String>> {
    let l = b.and_then(|b| b.list()).unwrap_or(&[]);
    if l.len() > WORDS { bail!("too many words"); }
    l.iter().map(|w| Ok(w.text().filter(|w| w.len() <= 200).context("a bad word")?.to_string())).collect()
}

pub fn query(q: &Query) -> B {
    let mut b = B::dict([("in", B::str("torrent")), ("not", strs(&q.not)), ("phrases", B::List(q.phrases.iter().map(|p| strs(p)).collect())), ("terms", B::List(q.terms.iter().map(|t| strs(&t.any)).collect()))]);
    if !q.conds.is_empty() { b.set("where", B::List(q.conds.iter().map(|c| c.encode()).collect())); }
    b
}

pub fn read_query(b: &B) -> Result<Query> {
    if b.get("in").and_then(|i| i.text()) != Some("torrent") { bail!("no such documents here"); }
    let lists = |k: &str| -> Result<Vec<Vec<String>>> { let l = b.get(k).and_then(|l| l.list()).unwrap_or(&[]); if l.len() > WORDS { bail!("too many words"); } l.iter().map(|x| texts(Some(x))).collect() };
    let q = Query { terms: lists("terms")?.into_iter().map(|any| Term { any }).collect(), not: texts(b.get("not"))?, phrases: lists("phrases")?,
        conds: b.get("where").and_then(|w| w.list()).unwrap_or(&[]).iter().take(WORDS + 1).map(|c| bdx_index::fields::Cond::read(c).context("a bad condition")).collect::<Result<_>>()? };
    if q.conds.len() > WORDS { bail!("too many conditions"); }
    if q.terms.is_empty() || q.terms.iter().any(|t| t.any.is_empty()) { bail!("an empty query"); }
    Ok(q)
}

pub fn hit(h: &Hit) -> B {
    let files = h.files.iter().take(FILES).map(|f| { let mut v = vec![B::Int(f.no as i64), B::str(&f.path), B::Int(f.size as i64)]; if let Some(r) = f.root { v.push(B::str(r)); } B::List(v) }).collect();
    B::dict([("c", B::Int(h.total as i64)), ("f", B::List(files)), ("ih", B::str(h.ih)), ("m", B::Int(h.files.len() as i64)), ("n", B::str(&h.name)), ("p", B::Int(h.plen as i64)), ("s", B::Int(h.peers as i64)), ("t", B::Int(h.time as i64)), ("z", B::Int(h.size as i64))])
}

pub fn read_hit(b: &B) -> Result<Hit> {
    let n = |k: &str| b.get(k).and_then(|n| n.int()).filter(|n| *n >= 0).with_context(|| format!("no {k}"));
    let files = b.get("f").and_then(|f| f.list()).context("no files")?.iter().take(FILES).map(|f| {
        let f = f.list().filter(|f| f.len() >= 3).context("a bad file")?;
        Ok(FileRec { no: f[0].int().context("a bad file")? as u32, path: f[1].text().context("a bad path")?.into(), size: f[2].int().context("a bad size")? as u64, root: f.get(3).and_then(|r| r.bytes()).and_then(|r| r.try_into().ok()) })
    }).collect::<Result<Vec<_>>>()?;
    let h = Hit { ih: b.get("ih").and_then(|i| i.bytes()).context("no ih")?.try_into()?, tid: 0, name: b.get("n").and_then(|n| n.text()).context("no name")?.into(), plen: n("p")? as u64, size: n("z")? as u64, time: n("t")? as u64, total: n("c")? as u32, peers: n("s")?.min(10_000_000) as u32, files };
    // a neighbour may be careless about what it shows; we are not
    if bdx_index::banned::name(&h.name) || h.files.iter().any(|f| bdx_index::banned::name(&f.path)) { bail!("a banned name"); }
    Ok(h)
}

pub fn found(f: &Found, skip: usize) -> B { B::dict([("hits", B::List(f.hits.iter().skip(skip).map(hit).collect())), ("more", B::Int(f.more as i64))]) }
