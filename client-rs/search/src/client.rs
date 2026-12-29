//! Reading one index segment: its tables are hash buckets in a few files, so a word is one range read.
//!
//! main: word -> count, its first records, where the rest of them are (deep); del and pre, kept for clients without a
//! dictionary: deletion key -> words, beginning -> words.

use crate::common::*;
use crate::http::{Counters, Remote, Req};
use anyhow::{anyhow, Result};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

const DEEP_BUDGET: u64 = 1 << 20;

/// Shared dictionaries (absolute paths, as streamed segments use), fetched once per process.
fn dict_cache() -> &'static Mutex<HashMap<String, Arc<ZDict>>> {
    static C: OnceLock<Mutex<HashMap<String, Arc<ZDict>>>> = OnceLock::new();
    C.get_or_init(Default::default)
}

/// Bucket table: hash of a key -> (file, offset, size).
struct Table {
    loc: Vec<(Arc<str>, u64, u64)>,
}

impl Table {
    fn new(t: &Value) -> Result<Table> {
        let b = t["B"].as_u64().ok_or_else(|| anyhow!("table without B"))? as usize;
        let sizes = unpack_sizes(t["sizes"].as_str().ok_or_else(|| anyhow!("table without sizes"))?, b)?;
        let mut starts: HashMap<u64, Arc<str>> = HashMap::new();
        for s in t["shards"].as_array().ok_or_else(|| anyhow!("table without shards"))? {
            let bi = s[0].as_u64().ok_or_else(|| anyhow!("bad shard"))?;
            starts.insert(bi, Arc::from(s[1].as_str().ok_or_else(|| anyhow!("bad shard"))?));
        }
        let mut loc = Vec::with_capacity(b);
        let mut name: Arc<str> = Arc::from("");
        let mut off = 0u64;
        for (i, &s) in sizes.iter().enumerate() {
            if let Some(n) = starts.get(&(i as u64)) {
                name = n.clone();
                off = 0;
            }
            loc.push((name.clone(), off, s));
            off += s;
        }
        Ok(Table { loc })
    }

    fn where_(&self, key: &str) -> &(Arc<str>, u64, u64) {
        &self.loc[(h64(key) % self.loc.len() as u64) as usize]
    }
}

/// Deep blob of a term: (term, bytes, truncated).
pub(crate) type Deep = Vec<(String, Vec<u8>, bool)>;

#[derive(Default)]
pub(crate) struct RoundOut {
    pub ents: Vec<Entry>,
    pub dl: Vec<AuxItem>,
    pub pr: Vec<AuxItem>,
    pub dp: Deep,
}

pub struct Client {
    pub rem: Remote,
    pub root: Value,
    pub(crate) zdict: Arc<ZDict>,
    adict: [Option<Arc<ZDict>>; 2],
    /// main, del, pre; a segment may come without the last two
    tab: [Option<Table>; 3],
}

fn push_uniq(v: &mut Vec<String>, s: String) {
    if !v.contains(&s) {
        v.push(s);
    }
}

impl Client {
    pub fn open(rem: Remote, cnt: &mut Counters) -> Result<Client> {
        Self::open_checked(rem, cnt, &HashMap::new())
    }

    /// Like open, but root.json and dictionaries listed in `sha` (name -> sha256 hex) must have those hashes.
    pub fn open_checked(rem: Remote, cnt: &mut Counters, sha: &HashMap<String, String>) -> Result<Client> {
        let check = |n: &str, b: &[u8]| -> Result<()> {
            match sha.get(n) {
                Some(h) if crate::sha256_hex(b) != *h => Err(anyhow!("{n}: content does not match its hash")),
                _ => Ok(()),
            }
        };
        let root_b = rem.round(&[("root.json".to_string(), 0, None)], cnt)?.pop().unwrap();
        check("root.json", &root_b)?;
        let r: Value = serde_json::from_slice(&root_b)?;
        let mut dn: Vec<String> = vec![r["zdict"].as_str().ok_or_else(|| anyhow!("root without zdict"))?.to_string()];
        for k in ["del", "pre"] {
            if let Some(d) = r[k]["dict"].as_str() {
                if !d.is_empty() {
                    dn.push(d.to_string());
                }
            }
        }
        let mut got: HashMap<String, Arc<ZDict>> = HashMap::new();
        let mut need = Vec::new();
        {
            let c = dict_cache().lock().unwrap();
            for n in &dn {
                if let Some(d) = c.get(n) {
                    got.insert(n.clone(), d.clone());
                } else if !need.contains(n) {
                    need.push(n.clone());
                }
            }
        }
        if !need.is_empty() {
            let reqs: Vec<Req> = need.iter().map(|n| (n.clone(), 0, None)).collect();
            let bs = rem.round(&reqs, cnt)?;
            let mut c = dict_cache().lock().unwrap();
            for (n, b) in need.into_iter().zip(bs) {
                check(&n, &b)?;
                let mut d = Arc::new(ZDict::new(b));
                if n.starts_with('/') {
                    d = c.entry(n.clone()).or_insert(d).clone();
                }
                got.insert(n, d);
            }
        }
        let zdict = got[&dn[0]].clone();
        let ad = |k: &str| r[k]["dict"].as_str().filter(|d| !d.is_empty()).and_then(|d| got.get(d).cloned());
        let adict = [ad("del"), ad("pre")];
        let opt = |k: &str| r.get(k).map(Table::new).transpose();
        let tab = [Some(Table::new(&r["main"])?), opt("del")?, opt("pre")?];
        Ok(Client { rem, root: r, zdict, adict, tab })
    }

    /// One round of parallel reads: main entries, deletion items, prefix items, deep blobs.
    pub(crate) fn round(&self, main: &[String], dels: &[String], pres: &[String], deep: &[Entry], cnt: &mut Counters) -> Result<RoundOut> {
        let mut reqs: Vec<Req> = Vec::new();
        enum Meta {
            Kind(usize, Vec<String>),
            Deep(String, u64),
        }
        let mut meta: Vec<Meta> = Vec::new();
        for (kind, keys) in [(0usize, main), (1, dels), (2, pres)] {
            let mut byb: Vec<(&(Arc<str>, u64, u64), Vec<String>)> = Vec::new();
            let Some(tab) = &self.tab[kind] else { continue };
            for k in keys {
                let loc = tab.where_(k);
                if loc.2 == 0 {
                    continue;
                }
                match byb.iter_mut().find(|(l, _)| *l == loc) {
                    Some((_, ks)) => push_uniq(ks, k.clone()),
                    None => byb.push((loc, vec![k.clone()])),
                }
            }
            for (loc, ks) in byb {
                reqs.push((loc.0.to_string(), loc.1, Some(loc.2)));
                meta.push(Meta::Kind(kind, ks));
            }
        }
        if !deep.is_empty() {
            let per = (64u64 << 10).max(DEEP_BUDGET / deep.len() as u64);
            let files = self.root["deep"].as_array().ok_or_else(|| anyhow!("root without deep"))?;
            for e in deep {
                let f = files
                    .get((e.dfile as usize).wrapping_sub(1))
                    .and_then(|v| v.as_str())
                    .ok_or_else(|| anyhow!("bad deep file {}", e.dfile))?;
                reqs.push((f.to_string(), e.doff, Some(e.dlen.min(per))));
                meta.push(Meta::Deep(e.term.clone(), e.dlen));
            }
        }
        let mut out = RoundOut::default();
        if reqs.is_empty() {
            return Ok(out);
        }
        for (m, b) in meta.into_iter().zip(self.rem.round(&reqs, cnt)?) {
            match m {
                Meta::Kind(0, ks) => {
                    out.ents.extend(parse_main(&b, &ks)?);
                }
                Meta::Kind(kind, ks) => {
                    let raw = match &self.adict[kind - 1] {
                        Some(d) => zd(&b, Some(d), false)?,
                        None => zlib_decompress(&b)?,
                    };
                    let dst = if kind == 1 { &mut out.dl } else { &mut out.pr };
                    dst.extend(parse_aux(&raw, &ks)?.into_iter().flat_map(|x| x.1));
                }
                Meta::Deep(term, dlen) => {
                    let part = (b.len() as u64) < dlen;
                    match out.dp.iter_mut().find(|(t, _, _)| *t == term) {
                        Some(x) => *x = (term, b, part),
                        None => out.dp.push((term, b, part)),
                    }
                }
            }
        }
        Ok(out)
    }
}
