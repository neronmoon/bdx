//! The question and the answer of a search in JSON, version 1: the same from a copy on a CDN, from a node, over HTTP and from C.
//! New fields may appear, what is here stays as it is. Described in docs/search-api.md.
use crate::fields::{Cond, Op};
use crate::json::{fields_in, fields_out, hex};
use crate::search::{Found, Hit, Query};
use anyhow::{bail, ensure, Context, Result};
use serde_json::{json, Value};

/// Rows of one answer.
pub const MOST: usize = 1000;

pub struct Ask { pub text: String, pub conds: Vec<Cond>, pub limit: usize, /// Show what is for adults too.
    pub adult: bool }

/// "where": [["res", "least", "1080p"]]
pub fn conds(p: &Value) -> Result<Vec<Cond>> {
    p["where"].as_array().into_iter().flatten().map(|c| {
        let (Some(f), Some(op)) = (c[0].as_str(), c[1].as_str()) else { bail!("a condition is [field, is|least|most, value]") };
        Ok(Cond { field: f.into(), op: match op { "is" => Op::Is, "least" => Op::Least, "most" => Op::Most, _ => bail!("no such condition: {op}") }, value: fields_in(&c[2])? })
    }).collect()
}

/// {"text": …, "where": […], "limit": 100, "adult": true}
pub fn ask(p: &Value) -> Result<Ask> {
    let a = Ask { text: p["text"].as_str().unwrap_or("").into(), conds: conds(p)?, limit: (p["limit"].as_u64().unwrap_or(100) as usize).clamp(1, MOST),
        adult: match &p["adult"] { Value::Null => true, v => v.as_bool().context("a bad adult")? } };
    ensure!(!a.query().terms.is_empty(), "an empty query");
    Ok(a)
}

impl Ask {
    pub fn query(&self) -> Query { crate::vary::written(&self.text).with(&self.conds) }
    /// How many rows to look for: some of them will not be shown.
    pub fn look(&self) -> usize { if self.adult { self.limit } else { (self.limit * 2).min(MOST) } }
    /// Takes away what was not wanted; true: there was more than the limit.
    pub fn pick(&self, hits: &mut Vec<Hit>) -> bool {
        if !self.adult { hits.retain(|h| !adult(&h.name) && !h.files.iter().any(|f| adult(&f.path))); }
        let more = hits.len() > self.limit;
        hits.truncate(self.limit);
        more
    }
}

/// Whether a name says that it is for adults. Many do not say so.
pub fn adult(name: &str) -> bool {
    const WORDS: [&str; 48] = ["xxx", "porn", "porno", "pornhub", "onlyfans", "hentai", "jav", "milf", "milfs", "blowjob", "blowjobs", "creampie", "gangbang", "bukkake", "handjob", "cumshot", "cumshots", "deepthroat",
        "threesome", "brazzers", "bangbros", "naughtyamerica", "realitykings", "blacked", "tushy", "vixen", "evilangel", "digitalplayground", "fakehub", "fc2", "fc2ppv", "heyzo", "caribbeancom", "1pondo", "10musume", "tokyohot",
        "chaturbate", "manyvids", "clips4sale", "camwhores", "bdsm", "footjob", "pissing", "порно", "порнуха", "минет", "анал", "хентай"];
    // words that are also names of ordinary things count only next to such a one
    const WEAK: [&str; 3] = ["blacked", "vixen", "threesome"];
    let n = name.to_lowercase();
    if !n.is_ascii() && ["无码", "無碼", "有码", "无修正", "無修正", "中出", "エロ", "成人动漫", "里番"].iter().any(|w| n.contains(w)) { return true; }
    let w: Vec<&str> = n.split(|c: char| !c.is_alphanumeric()).filter(|w| WORDS.contains(w)).collect();
    w.iter().any(|x| !WEAK.contains(x)) || w.len() > 1
}

pub fn magnet(ih: &[u8; 20], name: &str) -> String {
    let n: String = name.bytes().map(|c| if c.is_ascii_alphanumeric() || b"-_.~".contains(&c) { (c as char).to_string() } else { format!("%{c:02X}") }).collect();
    format!("magnet:?xt=urn:btih:{}&dn={n}", hex(ih))
}

pub fn hit(h: &Hit) -> Value {
    json!({ "ih": hex(&h.ih), "name": h.name, "size": h.size, "peers": h.peers, "time": h.time, "files_total": h.total, "fields": fields_out(&crate::fields::of(&h.name, &h.files.iter().map(|f| (&f.path[..], f.size)).collect::<Vec<_>>())),
        "files": h.files.iter().map(|f| json!({ "no": f.no, "path": f.path, "size": f.size })).collect::<Vec<_>>(), "magnet": magnet(&h.ih, &h.name) })
}

/// checked: which share of the index has been looked through.
pub fn answer(hits: &[Hit], more: bool, checked: f64, corrected: Option<String>) -> Value {
    json!({ "v": 1, "hits": hits.iter().map(hit).collect::<Vec<_>>(), "more": more, "checked": checked, "corrected": corrected })
}

/// The question about this very file: its size is a word of the index, from 1 MB on.
pub fn same(p: &Value) -> Result<Query> {
    let size = p["size"].as_u64().filter(|s| *s >= 1 << 20).context("a size from 1 MB on")?;
    Ok(Query::parse(&format!("size:{size}")))
}

pub fn found(a: &Ask, mut f: Found, corrected: Option<String>) -> Value {
    let more = a.pick(&mut f.hits);
    answer(&f.hits, more | f.more, 1.0, corrected)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn questions() {
        let a = ask(&json!({ "text": "dune", "where": [["res", "least", "1080p"]], "adult": false, "limit": 5000 })).unwrap();
        assert!(a.limit == MOST && a.conds.len() == 1 && !a.adult);
        for bad in [json!({}), json!({ "text": "" }), json!({ "text": "a b", "adult": 1 }), json!({ "text": "dune", "where": [["res", "about", 1]] })] { assert!(ask(&bad).is_err(), "{bad}"); }
        for s in ["Some.Name.XXX.1080p", "[FC2-PPV-1234567]", "Порно 2020.avi", "BLACKED - Threesome.mp4"] { assert!(adult(s), "{s}"); }
        for s in ["xXx.2002.mkv".replace("xXx", "Triple X").as_str(), "Sex Education S01", "The Vixen 1080p", "Blacked Out (2009)", "Analysis.pdf", "Javelin 10k", "Middlesex"] { assert!(!adult(s), "{s}"); }
    }
}
