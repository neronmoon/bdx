//! Two-round search over one index segment (port of Client in client/client.py).
//!
//! Round 1: main bucket of every query word (+ transliteration), deletion-index buckets of its symmetric-delete
//!          keys, prefix buckets for the last word in prefix mode.
//! Round 2 (only if needed): main buckets of corrections/completions found in round 1, and deep records of the
//!          rarest word when the inline heads did not give k results.
//! Python iterates sets in hash order; here every set is kept in insertion order, so only the order of
//! equally ranked results can differ from a given Python run (Python's own order changes with PYTHONHASHSEED).

use crate::common::*;
use crate::http::{Counters, Remote, Req};
use anyhow::{anyhow, Result};
use serde_json::Value;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, OnceLock};

const MAX_CAND: usize = 10;
const MAX_PREFIX: usize = 8;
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

/// One search result of a segment: the record and its distance (words missing * 10 + typos).
#[derive(Clone, Debug)]
pub struct SegHit {
    pub rec: Rec,
    pub dist: u32,
}

/// Insertion-ordered map term -> entry (a Python dict).
#[derive(Default)]
struct Ents {
    v: Vec<Entry>,
    ix: HashMap<String, usize>,
}

impl Ents {
    fn put(&mut self, e: Entry) {
        match self.ix.get(&e.term) {
            Some(&i) => self.v[i] = e,
            None => {
                self.ix.insert(e.term.clone(), self.v.len());
                self.v.push(e);
            }
        }
    }
    fn get(&self, t: &str) -> Option<&Entry> {
        self.ix.get(t).map(|&i| &self.v[i])
    }
    fn has(&self, t: &str) -> bool {
        self.ix.contains_key(t)
    }
}

struct Term {
    w: String,
    alts: Vec<String>,
    prefix: bool,
    d: usize,
    pkeys: Vec<String>,
    /// Ordered dict word -> edits.
    cand: Vec<(String, usize)>,
    df: Vec<u64>,
}

impl Term {
    fn cand_get(&self, x: &str) -> Option<usize> {
        self.cand.iter().find(|(c, _)| c == x).map(|(_, e)| *e)
    }
}

/// Deep blob of a term: (term, bytes, truncated).
type Deep = Vec<(String, Vec<u8>, bool)>;

struct RoundOut {
    ents: Ents,
    dl: HashMap<String, Vec<AuxItem>>,
    pr: HashMap<String, Vec<AuxItem>>,
    dp: Deep,
}

pub struct Client {
    pub rem: Remote,
    pub root: Value,
    zdict: Arc<ZDict>,
    adict: [Option<Arc<ZDict>>; 2],
    tab: [Table; 3],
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
        let tab = [Table::new(&r["main"])?, Table::new(&r["del"])?, Table::new(&r["pre"])?];
        Ok(Client { rem, root: r, zdict, adict, tab })
    }

    /// One round of parallel reads: main entries, deletion items, prefix items, deep blobs.
    fn round(&self, main: &[String], dels: &[String], pres: &[String], deep: &[Entry], cnt: &mut Counters) -> Result<RoundOut> {
        let mut reqs: Vec<Req> = Vec::new();
        enum Meta {
            Kind(usize, Vec<String>),
            Deep(String, u64),
        }
        let mut meta: Vec<Meta> = Vec::new();
        for (kind, keys) in [(0usize, main), (1, dels), (2, pres)] {
            let mut byb: Vec<(&(Arc<str>, u64, u64), Vec<String>)> = Vec::new();
            for k in keys {
                let loc = self.tab[kind].where_(k);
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
        let mut out = RoundOut { ents: Ents::default(), dl: HashMap::new(), pr: HashMap::new(), dp: Vec::new() };
        if reqs.is_empty() {
            return Ok(out);
        }
        for (m, b) in meta.into_iter().zip(self.rem.round(&reqs, cnt)?) {
            match m {
                Meta::Kind(0, ks) => {
                    for e in parse_main(&b, &ks)? {
                        out.ents.put(e);
                    }
                }
                Meta::Kind(kind, ks) => {
                    let raw = match &self.adict[kind - 1] {
                        Some(d) => zd(&b, Some(d), false)?,
                        None => zlib_decompress(&b)?,
                    };
                    let dst = if kind == 1 { &mut out.dl } else { &mut out.pr };
                    for (key, items) in parse_aux(&raw, &ks)? {
                        dst.insert(key, items);
                    }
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

    fn recs(&self, cache: &mut HashMap<(bool, String), Arc<Vec<Rec>>>, deep: bool, term: &str, blob: &[u8], partial: bool) -> Result<Arc<Vec<Rec>>> {
        let key = (deep, term.to_string());
        if let Some(r) = cache.get(&key) {
            return Ok(r.clone());
        }
        let r = Arc::new(iter_recs(&zd(blob, Some(&self.zdict), partial)?, partial)?);
        cache.insert(key, r.clone());
        Ok(r)
    }

    /// Soft AND: rank by (query words missing, total typos, words only in the torrent name, -popularity).
    fn rank(&self, t_all: &[Term], ents: &Ents, deep: &Deep, k: usize, cache: &mut HashMap<(bool, String), Arc<Vec<Rec>>>) -> Result<Vec<SegHit>> {
        let act: Vec<&Term> = t_all.iter().filter(|t| !t.cand.is_empty()).collect();
        let allow_missing: u32 = if act.len() >= 3 { 1 } else { 0 };
        let quick = |low: &str| {
            let miss = act
                .iter()
                .filter(|t| !t.cand.iter().any(|(c, _)| low.contains(c.as_str())) && !(t.prefix && low.contains(t.w.as_str())))
                .count();
            miss as u32 <= allow_missing || low.chars().any(|c| ('а'..='я').contains(&c))
        };
        let score = |toks: &HashSet<String>, ftoks: &HashSet<String>| -> Option<(u32, u32, u32)> {
            let (mut miss, mut typos, mut attr) = (0u32, 0u32, 0u32);
            for t in &act {
                let mut d = toks.iter().filter_map(|x| t.cand_get(x)).min();
                if t.prefix && toks.iter().any(|x| x.starts_with(t.w.as_str())) {
                    d = Some(0);
                }
                let Some(d) = d else {
                    miss += 1;
                    continue;
                };
                typos += d as u32;
                if !ftoks.iter().any(|x| t.cand_get(x).is_some() || (t.prefix && x.starts_with(t.w.as_str()))) {
                    attr += 1;
                }
            }
            if miss > allow_missing {
                None
            } else {
                Some((miss, typos, attr))
            }
        };
        type Rank = (u32, u32, u32, std::cmp::Reverse<u64>);
        let mut best: Vec<(Rank, SegHit)> = Vec::new();
        let mut bix: HashMap<(String, u64), usize> = HashMap::new();
        let mut srcs: Vec<(bool, &str, &[u8], bool)> = ents.v.iter().map(|e| (false, e.term.as_str(), e.blob.as_slice(), false)).collect();
        srcs.extend(deep.iter().map(|(t, b, p)| (true, t.as_str(), b.as_slice(), *p)));
        for (isdeep, term, blob, part) in srcs {
            let mut n0 = 0;
            for r in self.recs(cache, isdeep, term, blob, part)?.iter() {
                let low = norm(&format!("{} {}", r.fname, r.tname));
                if !quick(&low) {
                    continue;
                }
                let ft = tokens(&r.fname);
                let mut all = ft.clone();
                all.extend(tokens(&r.tname));
                let Some(sc) = score(&all, &ft) else { continue };
                if sc == (0, 0, 0) {
                    n0 += 1;
                }
                let rank = (sc.0, sc.1, sc.2, std::cmp::Reverse(r.score));
                let kk = (r.fname.clone(), r.size);
                let hit = SegHit { rec: r.clone(), dist: sc.0 * 10 + sc.1 };
                match bix.get(&kk) {
                    Some(&i) => {
                        if rank < best[i].0 {
                            best[i] = (rank, hit);
                        }
                    }
                    None => {
                        bix.insert(kk, best.len());
                        best.push((rank, hit));
                    }
                }
                if n0 >= k {
                    break; // one list is in score order: the rest of it cannot enter the top k
                }
            }
        }
        best.sort_by(|a, b| a.0.cmp(&b.0));
        best.truncate(k);
        Ok(best.into_iter().map(|(_, h)| h).collect())
    }

    /// fuzzy=false: exact words only (no typo buckets), the cheap first pass over many segments.
    /// mask: set to the query words (bit i = i-th distinct word) this segment has any candidate for; the caller
    /// counts the others as missing for this segment's hits (a word absent here may be present elsewhere).
    pub fn search(&self, text: &str, prefix: bool, fuzzy: bool, k: usize, cnt: &mut Counters, mask: &mut u64) -> Result<Vec<SegHit>> {
        let mut cache = HashMap::new();
        let mut ws: Vec<String> = Vec::new();
        for w in words(text) {
            push_uniq(&mut ws, w);
        }
        if ws.is_empty() {
            return Ok(vec![]);
        }
        let mut tt: Vec<Term> = Vec::new();
        let (mut main, mut dels, mut pres) = (Vec::new(), Vec::new(), Vec::new());
        let nw = ws.len();
        for (i, w) in ws.into_iter().enumerate() {
            let wl = w.chars().count();
            let mut t = Term {
                prefix: prefix && i == nw - 1 && wl >= 3,
                d: if fuzzy { max_typos(wl) } else { 0 },
                alts: vec![w.clone()],
                w,
                pkeys: vec![],
                cand: vec![],
                df: vec![],
            };
            if let Some(tr) = translit(&t.w) {
                push_uniq(&mut t.alts, tr);
            }
            for x in &t.alts {
                push_uniq(&mut main, x.clone());
            }
            if t.d > 0 {
                for x in &t.alts {
                    for key in deletes_upto(x, t.d) {
                        if key.chars().count() >= 2 {
                            push_uniq(&mut dels, key);
                        }
                    }
                }
            }
            if t.prefix {
                let p: String = t.w.chars().take(PRE_MAX).collect();
                let mut pk = vec![p.clone()];
                if p.chars().count() >= 4 {
                    for x in deletes(&p) {
                        if x.chars().count() >= 3 {
                            push_uniq(&mut pk, x);
                        }
                    }
                }
                for x in &pk {
                    push_uniq(&mut pres, x.clone());
                }
                t.pkeys = pk;
            }
            tt.push(t);
        }
        let RoundOut { mut ents, dl, pr, .. } = self.round(&main, &dels, &pres, &[], cnt)?;
        let mut pending: Vec<String> = Vec::new();
        let mut dloc: HashMap<String, (u64, u64, u64)> = HashMap::new();
        for t in tt.iter_mut() {
            let mut cand: Vec<(String, usize)> = Vec::new();
            for x in &t.alts {
                if ents.has(x) && !cand.iter().any(|(c, _)| c == x) {
                    cand.push((x.clone(), 0));
                }
            }
            // corrections: word -> (edits, df), in first-seen order
            let mut corr: Vec<(String, usize, u64)> = Vec::new();
            if t.d > 0 {
                for x in &t.alts {
                    let xc: Vec<char> = x.chars().collect();
                    for key in deletes_upto(x, t.d) {
                        for it in dl.get(&key).map(|v| v.as_slice()).unwrap_or(&[]) {
                            let c = &it.term;
                            if cand.iter().any(|(a, _)| a == c) || corr.iter().any(|(a, _, _)| a == c) {
                                continue;
                            }
                            let cc: Vec<char> = c.chars().collect();
                            let e = osa(&xc, &cc, t.d);
                            if e <= t.d {
                                corr.push((c.clone(), e, it.df));
                                dloc.insert(c.clone(), (it.dfile, it.doff, it.dlen));
                            }
                        }
                    }
                }
            }
            let mut cs = corr.clone();
            cs.sort_by_key(|(_, e, df)| (*e, std::cmp::Reverse(*df)));
            for (c, e, _) in cs.into_iter().take(MAX_CAND) {
                cand.push((c, e));
            }
            let mut comp: Vec<(String, usize, u64)> = Vec::new();
            if t.prefix {
                let p = t.w.as_str();
                let pc: Vec<char> = p.chars().collect();
                for key in &t.pkeys {
                    for it in pr.get(key).map(|v| v.as_slice()).unwrap_or(&[]) {
                        let c = &it.term;
                        let pos = comp.iter().position(|(a, _, _)| a == c);
                        if c.starts_with(p) {
                            match pos {
                                Some(i) => comp[i] = (c.clone(), 0, it.df),
                                None => comp.push((c.clone(), 0, it.df)),
                            }
                        } else if pc.len() >= 4 && {
                            let cc: Vec<char> = c.chars().collect();
                            [pc.len() - 1, pc.len(), pc.len() + 1]
                                .iter()
                                .map(|&n| osa(&pc, &cc[..n.min(cc.len())], 1))
                                .min()
                                .unwrap()
                                <= 1
                        } {
                            if pos.is_none() {
                                comp.push((c.clone(), 1, it.df));
                            }
                        } else {
                            continue;
                        }
                        dloc.insert(c.clone(), (it.dfile, it.doff, it.dlen));
                    }
                }
                let mut cs = comp.clone();
                cs.sort_by_key(|(_, e, df)| (*e, std::cmp::Reverse(*df)));
                for (c, e, _) in cs.into_iter().take(MAX_PREFIX) {
                    if !cand.iter().any(|(a, _)| *a == c) {
                        cand.push((c, e));
                    }
                }
            }
            t.df = cand
                .iter()
                .map(|(c, _)| {
                    if let Some(e) = ents.get(c) {
                        e.df
                    } else if let Some(x) = corr.iter().find(|(a, _, _)| a == c) {
                        x.2
                    } else {
                        comp.iter().find(|(a, _, _)| a == c).map(|x| x.2).unwrap_or(0)
                    }
                })
                .collect();
            for (c, _) in &cand {
                if !ents.has(c) {
                    push_uniq(&mut pending, c.clone());
                }
            }
            t.cand = cand;
        }
        *mask = tt.iter().enumerate().filter(|(_, t)| !t.cand.is_empty()).fold(0u64, |m, (i, _)| m | (1u64 << i.min(63)));
        let missing = tt.iter().any(|t| t.cand.is_empty());
        if tt.iter().all(|t| t.cand.is_empty()) {
            return Ok(vec![]);
        }
        // typo results only fill up: if exact words alone give k full matches, stop after round 1
        if !missing && !tt.iter().any(|t| t.prefix) && tt.iter().all(|t| t.alts.iter().any(|c| ents.has(c))) {
            let saved: Vec<Vec<(String, usize)>> = tt.iter().map(|t| t.cand.clone()).collect();
            for t in tt.iter_mut() {
                t.cand = t.alts.iter().filter(|c| ents.has(c)).map(|c| (c.clone(), 0)).collect();
            }
            let res = self.rank(&tt, &ents, &vec![], k, &mut cache)?;
            if res.iter().filter(|r| r.dist == 0).count() >= k {
                return Ok(res);
            }
            for (t, c) in tt.iter_mut().zip(saved) {
                t.cand = c;
            }
        }
        // rarest word drives the result set; its list (inline + deep) must be read deep enough
        let mut drv: Option<&Term> = None;
        for t in tt.iter().filter(|t| !t.cand.is_empty()) {
            if drv.map_or(true, |d| t.df.iter().sum::<u64>() < d.df.iter().sum::<u64>()) {
                drv = Some(t);
            }
        }
        let drv = drv.unwrap();
        let res = self.rank(&tt, &ents, &vec![], k, &mut cache)?;
        let full = res.iter().filter(|r| r.dist == 0).count();
        let mut need_deep: Vec<Entry> = Vec::new();
        for (c, _) in &drv.cand {
            if let Some(e) = ents.get(c) {
                if e.dlen > 0 && (full < k || !pending.is_empty()) {
                    need_deep.push(e.clone());
                }
            } else if let Some(&(dfile, doff, dlen)) = dloc.get(c) {
                if dlen > 0 {
                    need_deep.push(Entry { term: c.clone(), dfile, doff, dlen, ..Default::default() });
                }
            }
        }
        if !pending.is_empty() || !need_deep.is_empty() {
            let r2 = self.round(&pending, &[], &[], &need_deep, cnt)?;
            for e in r2.ents.v {
                ents.put(e);
            }
            return self.rank(&tt, &ents, &r2.dp, k, &mut cache);
        }
        Ok(res)
    }
}
