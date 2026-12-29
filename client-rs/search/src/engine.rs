//! A search: read the lists of the query's words in every segment at once, place every record by one rule (plan.rs),
//! read more only when that gave too little.

use crate::client::{Client, Deep};
use crate::common::{self, deletes_upto, iter_recs, zd, Entry, Query, Rec, PRE_MAX};
use crate::http::{self, Counters};
use crate::plan::{Key, Kind, Plan, COST_FORM, COST_WRITTEN};
use crate::words::{pick_typos, typos_in, Words};
use crate::{hex, Hit, Index, Stat, MAX_REFS, MIN_EXACT};
use anyhow::{anyhow, Result};
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

/// How long the first search of a new machine waits for the dictionary.
const WAIT_WORDS: Duration = Duration::from_secs(8);
/// So many full answers are enough to show first.
const QUICK: usize = 40;
/// Words tried for a beginning.
const COMPLETIONS: usize = 8;

/// What was read of a segment.
#[derive(Default)]
struct Seg { ents: Vec<Entry>, deep: Deep, asked: HashSet<String>, asked_deep: HashSet<String> }

struct Run<'a> { ix: &'a Index, dict: Option<&'a Words>, plans: Vec<(Plan, u32)>, segs: Vec<Seg>, cnt: Counters, ndocs: u64, more: bool }

/// Records of one segment that answer the query, the best first.
type Found = Vec<(Key, Rec)>;

fn uniq(v: impl IntoIterator<Item = String>) -> Vec<String> {
    let mut seen = HashSet::new();
    v.into_iter().filter(|x| seen.insert(x.clone())).collect()
}

impl Run<'_> {
    /// One round over all segments: words of the main table not read yet, the other tables, further records.
    fn read(&mut self, terms: &[String], dels: &[String], pres: &[String], deep: &[Vec<Entry>]) -> Result<(Vec<common::AuxItem>, Vec<common::AuxItem>)> {
        let jobs: Vec<(&Client, Vec<String>, &[Entry])> = self.ix.cls.iter().enumerate()
            .map(|(i, c)| (c, terms.iter().filter(|t| !self.segs[i].asked.contains(*t)).cloned().collect(), deep.get(i).map_or(&[][..], |v| v))).collect();
        let outs = http::par_map(&jobs, jobs.len().max(1), |(c, main, deep)| {
            let mut cnt = Counters::default();
            Ok((c.round(main, dels, pres, deep, &mut cnt)?, cnt))
        })?;
        let mut aux = (vec![], vec![]);
        let mut rounds = 0;
        for (s, ((_, main, deep), (o, c))) in self.segs.iter_mut().zip(jobs.into_iter().zip(outs)) {
            s.asked.extend(main);
            s.asked_deep.extend(deep.iter().map(|e| e.term.clone()));
            s.ents.extend(o.ents);
            s.deep.extend(o.dp);
            aux.0.extend(o.dl);
            aux.1.extend(o.pr);
            self.cnt.reqs += c.reqs;
            self.cnt.bytes += c.bytes;
            rounds = rounds.max(c.rounds);
        }
        self.cnt.rounds += rounds;
        Ok(aux)
    }

    /// Reads what the plans ask for. Beginnings (s01, harry pot*) become words: the dictionary knows them, except for
    /// codes, which only the segments' own tables have.
    fn read_words(&mut self, dels: &[String]) -> Result<Vec<common::AuxItem>> {
        let mut terms: Vec<String> = self.plans.iter().flat_map(|p| p.0.terms(self.dict)).collect();
        let mut open = vec![];
        for a in self.plans.iter().flat_map(|p| p.0.alts.iter()).filter(|a| a.prefix) {
            let w = &a.toks[0];
            // files of a season mostly come with the other words: its episodes are looked for when they did not
            if common::is_season(w) && !self.more { continue; }
            match self.dict.filter(|_| !w.chars().any(|c| c.is_numeric())) { Some(d) => terms.extend(d.complete(w, COMPLETIONS)), None => open.push(w.clone()) }
        }
        let open = uniq(open);
        let pres = uniq(open.iter().map(|w| w.chars().take(PRE_MAX).collect()));
        let (dl, pr) = self.read(&uniq(terms), dels, &pres, &[])?;
        let more = uniq(open.iter().flat_map(|w| most(pr.iter().filter(|x| x.term.starts_with(w.as_str()))).into_iter().take(COMPLETIONS).map(|x| x.0)));
        if !more.is_empty() { self.read(&more, &[], &[], &[])?; }
        Ok(dl)
    }

    fn weigh(&mut self) {
        let mut df: HashMap<String, u64> = HashMap::new();
        for e in self.segs.iter().flat_map(|s| &s.ents) { *df.entry(e.term.clone()).or_default() += e.df; }
        for (p, _) in &mut self.plans { p.weigh(&df, self.ndocs); }
    }

    fn score(&mut self) -> Result<Vec<Found>> {
        self.weigh();
        let at: Vec<usize> = (0..self.segs.len()).collect();
        let cores = std::thread::available_parallelism().map_or(4, |n| n.get());
        http::par_map(&at, cores, |&i| {
            anyhow::ensure!(!http::stopped(), "stopped");
            let (s, c) = (&self.segs[i], &self.ix.cls[i]);
            let mut best: HashMap<(String, u64), (Key, Rec)> = HashMap::new();
            let blobs = s.ents.iter().map(|e| (&e.blob, false)).chain(s.deep.iter().map(|d| (&d.1, d.2)));
            for (blob, part) in blobs {
                for r in iter_recs(&zd(blob, Some(&c.zdict), part)?, part)? {
                    if crate::banned::name(&r.fname) || crate::banned::name(&r.tname) { continue; }
                    let Some(key) = self.plans.iter().filter_map(|(p, more)| p.score(&r).map(|k| Key { cost: k.cost + more, ..k })).min() else { continue };
                    let id = (r.fname.clone(), r.size);
                    if best.get(&id).is_none_or(|b| key < b.0) { best.insert(id, (key, r)); }
                }
            }
            let mut v: Found = best.into_values().collect();
            v.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| (&a.1.fname, a.1.size).cmp(&(&b.1.fname, b.1.size))));
            Ok(v)
        })
    }

    /// Further records of the rarest word, segment by segment, where its first ones are not all.
    fn read_deep(&mut self) -> Result<bool> {
        let deep: Vec<Vec<Entry>> = self.segs.iter().map(|s| {
            let ent: HashMap<&str, &Entry> = s.ents.iter().map(|e| (e.term.as_str(), e)).collect();
            let mut out: Vec<Entry> = vec![];
            for (p, _) in &self.plans {
                let mut lists: Vec<(u64, Vec<&Entry>)> = p.items.iter().map(|_| (0, vec![])).collect();
                for a in &p.alts {
                    let es: Vec<&Entry> = if a.prefix { s.ents.iter().filter(|e| e.term.starts_with(&a.toks[0])).collect() } else { a.toks.iter().filter_map(|t| ent.get(t.as_str()).copied()).min_by_key(|e| e.df).into_iter().collect() };
                    for l in &mut lists[a.from..a.from + a.n] { for e in &es { l.0 += e.df; l.1.push(e); } }
                }
                // without one of the words the segment has no full answers
                if lists.iter().zip(&p.items).any(|(l, it)| l.0 == 0 && !it.optional && it.kind == Kind::Word) { continue; }
                let Some((_, es)) = lists.into_iter().zip(&p.items).filter(|(l, it)| l.0 > 0 && !it.optional).map(|x| x.0).min_by_key(|l| l.0) else { continue };
                for e in es { if e.dlen > 0 && !s.asked_deep.contains(&e.term) && !out.iter().any(|x| x.term == e.term) { out.push(Entry { blob: vec![], ..e.clone() }); } }
            }
            out
        }).collect();
        if deep.iter().all(|d| d.is_empty()) { return Ok(false); }
        self.read(&[], &[], &[], &deep)?;
        Ok(true)
    }

    /// Reads the plans' words and places the records; goes deeper when all segments together have less than k full answers.
    fn pass(&mut self, k: usize) -> Result<Vec<Found>> {
        self.read_words(&[])?;
        let f = self.score()?;
        if count(&f, |_| true) >= k || !self.read_deep()? { return Ok(f); }
        self.score()
    }

    /// Corrections without a dictionary, from the segments' tables of deletions.
    fn typos_from_segments(&mut self) -> Result<()> {
        let ws = self.plans[0].0.correctable();
        let keys = uniq(ws.iter().flat_map(|(_, w)| deletes_upto(w, typos_in(w))).filter(|k| k.chars().count() >= 2));
        let (dl, _) = self.read(&[], &keys, &[], &[])?;
        let all = most(dl.iter());
        let own: HashMap<&str, u64> = all.iter().map(|x| (x.0.as_str(), x.1)).collect();
        for (i, w) in ws { let c = pick_typos(&w, *own.get(w.as_str()).unwrap_or(&0), all.iter().map(|x| (x.0.as_str(), x.1)), 3); self.plans[0].0.typos(i, c); }
        self.plans[0].0.go_on();
        Ok(())
    }
}

/// Words of table items by how many records they have in all segments; a segment gives an item once per key.
fn most<'a>(v: impl Iterator<Item = &'a common::AuxItem>) -> Vec<(String, u64)> {
    let mut m: HashMap<&str, (u64, HashSet<(u64, u64, u64)>)> = HashMap::new();
    for x in v { let e = m.entry(&x.term).or_default(); if e.1.insert((x.df, x.dfile, x.doff)) { e.0 += x.df; } }
    let mut o: Vec<(String, u64)> = m.into_iter().map(|(w, x)| (w.to_string(), x.0)).collect();
    o.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    o
}

/// Different files that have every word needed.
fn count(f: &[Found], ok: impl Fn(&Key) -> bool) -> usize {
    f.iter().flatten().filter(|x| x.0.level <= 1 && ok(&x.0)).map(|x| (x.1.fname.as_str(), x.1.size)).collect::<HashSet<_>>().len()
}

impl Index {
    /// Top-k results. Words in quotes must stand together exactly as given; a trailing '*' makes the last word a
    /// prefix. Otherwise words also match other spellings, forms and corrections of them, after what was typed.
    pub fn search(&self, q: &str, k: usize) -> Result<(Vec<Hit>, Stat)> { self.search_until(q, k, k) }

    /// The same, but rarer records and other titles are read only when there is little without them: `Stat::more` says
    /// that `search` will find more.
    pub fn search_quick(&self, q: &str, k: usize) -> Result<(Vec<Hit>, Stat)> { self.search_until(q, k, k.min(QUICK)) }

    fn search_until(&self, q: &str, k: usize, enough: usize) -> Result<(Vec<Hit>, Stat)> {
        let dict = self.words.get(WAIT_WORDS);
        // typed in the wrong keyboard layout
        if let Some(o) = dict.as_ref().and_then(|d| d.layout(q)) {
            let (h, mut st) = self.with_season(&o, k, enough, dict.as_deref())?;
            if !h.is_empty() { st.layout = Some(o); return Ok((h, st)); }
        }
        self.with_season(q, k, enough, dict.as_deref())
    }

    fn with_season(&self, q: &str, k: usize, enough: usize, dict: Option<&Words>) -> Result<(Vec<Hit>, Stat)> {
        let (hits, stat) = self.search_as_is(q, k, enough, dict)?;
        // files are named S01E02 whatever language the season was asked for in
        let few = hits.iter().filter(|h| !h.fuzzy).count() < k.min(MIN_EXACT);
        let Some(q2) = common::with_season(q).filter(|_| few) else { return Ok((hits, stat)) };
        let (more, s2) = self.search_as_is(&q2, k, enough, dict)?;
        let mut all: Vec<Hit> = vec![];
        for h in hits.into_iter().chain(more) { if !all.iter().any(|x| x.size == h.size && x.name == h.name && (!x.fuzzy || h.fuzzy)) { all.push(h); } }
        all.sort_by_key(|h| h.fuzzy);
        all.truncate(k);
        Ok((all, Stat { ms: stat.ms + s2.ms, rounds: stat.rounds + s2.rounds, reqs: stat.reqs + s2.reqs, kb: stat.kb + s2.kb, more: stat.more || s2.more, ..stat }))
    }

    fn search_as_is(&self, q: &str, k: usize, enough: usize, dict: Option<&Words>) -> Result<(Vec<Hit>, Stat)> {
        let t0 = Instant::now();
        let query = Query::parse(q);
        if query.words.is_empty() || crate::banned::name(q) { return Ok((vec![], Stat::default())); }
        let films = self.titles.get(if self.films && query.phrases.is_empty() { WAIT_WORDS } else { Duration::ZERO }).filter(|_| self.films && query.phrases.is_empty());
        let film = |q: &str| films.as_ref().and_then(|t| t.known(q));
        let mut plans = vec![(Plan::new(&query, dict), 0)];
        plans[0].0.film = film(q);
        let ndocs = self.cls.iter().map(|c| c.root["ndocs"].as_u64().unwrap_or(0)).sum();
        let mut run = Run { ix: self, dict, plans, segs: self.cls.iter().map(|_| Seg::default()).collect(), cnt: Counters::default(), ndocs, more: false };
        let mut found = run.pass(enough)?;
        // the same film under its other titles: they come after the title typed, so only when that gave less than was asked for
        if count(&found, |x| x.cost <= COST_WRITTEN) < enough {
            let t = self.titles.get(Duration::ZERO).filter(|_| query.phrases.is_empty() && !query.star);
            let other = t.map_or(vec![], |t| t.other(q));
            if !other.is_empty() {
                run.plans.extend(other.iter().map(|o| { let mut p = Plan::new(&Query::parse(o), dict); p.film = film(o); (p, COST_WRITTEN) }));
                found = run.pass(enough)?;
            }
        }
        if count(&found, |x| x.cost <= COST_WRITTEN) < k.min(MIN_EXACT) && query.words.iter().any(|w| !w.1 || query.last_quoted) {
            run.more = true;
            match dict { Some(d) => run.plans[0].0.expand(d), None => run.typos_from_segments()? }
            found = run.pass(enough)?;
        }
        let also = run.plans[0].0.instead(&run.segs.iter().flat_map(|s| s.ents.iter().map(|e| e.term.as_str())).collect());
        let stat = Stat { ms: t0.elapsed().as_secs_f64() * 1000.0, rounds: run.cnt.rounds, reqs: run.cnt.reqs, kb: run.cnt.bytes as f64 / 1024.0, layout: None, also, more: enough < k && count(&found, |_| true) < k };
        // answers that lack a word only when there are few without
        let full = count(&found, |_| true);
        let partial = full < if run.plans[0].0.short() { 1 } else { k.min(MIN_EXACT) };
        Ok((self.merge(&found, partial, k)?, stat))
    }

    /// One result per (name, size) with the torrents of every segment that has it (more swarms to stream from), the best first.
    fn merge(&self, found: &[Found], partial: bool, k: usize) -> Result<Vec<Hit>> {
        let mut by: HashMap<(&str, u64), Vec<(Key, usize, &Rec)>> = HashMap::new();
        for (si, v) in found.iter().enumerate() {
            for (key, r) in v.iter().filter(|x| partial || x.0.level <= 1) { by.entry((r.fname.as_str(), r.size)).or_default().push((*key, si, r)); }
        }
        let mut top: Vec<Vec<(Key, usize, &Rec)>> = by.into_values().collect();
        for v in &mut top { v.sort_by_key(|x| (x.0, x.1)); }
        top.sort_by(|a, b| a[0].0.cmp(&b[0].0).then(a[0].1.cmp(&b[0].1)).then_with(|| (&a[0].2.fname, a[0].2.size).cmp(&(&b[0].2.fname, b[0].2.size))));
        top.truncate(k);
        let refs: Vec<Vec<(usize, u64, u64)>> = top.iter().map(|v| v.iter().flat_map(|(_, si, r)| r.refs.iter().map(move |&(t, f)| (*si, t, f))).take(MAX_REFS).collect()).collect();
        // infohashes of every torrent that holds each result (one more parallel read)
        let mut need: Vec<(usize, u64)> = refs.iter().flatten().map(|&(si, t, _)| (si, t)).collect();
        need.sort();
        need.dedup();
        let mut sis: Vec<usize> = need.iter().map(|x| x.0).collect();
        sis.dedup();
        let got = http::par_map(&sis, sis.len().max(1), |&si| {
            let c = &self.cls[si];
            let tors = c.root["tors"].as_str().ok_or_else(|| anyhow!("root without tors"))?;
            let ts: Vec<u64> = need.iter().filter(|x| x.0 == si).map(|x| x.1).collect();
            let reqs: Vec<http::Req> = ts.iter().map(|&t| (tors.to_string(), t * 20, Some(20))).collect();
            let bs = c.rem.round(&reqs, &mut Counters::default())?;
            Ok(ts.into_iter().zip(bs).map(|(t, b)| ((si, t), hex(&b))).collect::<Vec<_>>())
        })?;
        let hs: HashMap<(usize, u64), String> = got.into_iter().flatten().collect();
        Ok(top.iter().zip(refs).map(|(v, rs)| {
            let mut torrents: Vec<(String, u32)> = vec![];
            for (si, t, fi) in rs {
                let h = &hs[&(si, t)];
                if !torrents.iter().any(|x| x.0 == *h) { torrents.push((h.clone(), fi as u32)); }
            }
            let (key, _, r) = &v[0];
            Hit { name: r.fname.clone(), size: r.size, peers: r.score.min(u32::MAX as u64) as u32, torrent: r.tname.clone(), fuzzy: key.level > 0 || key.cost >= COST_FORM, torrents }
        }).collect())
    }
}
