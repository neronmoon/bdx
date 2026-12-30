//! A search: ask the index for the files that have the query's words, place every one by one rule (plan.rs), ask for more
//! only when that gave too little.

use crate::common::{self, Query, Rec};
use crate::plan::{Key, Kind, Plan, COST_FORM, COST_WRITTEN};
use crate::words::{pick_typos, Words};
use crate::{hex, Hit, Index, Stat, MAX_REFS, MIN_EXACT};
use anyhow::{Context, Result};
use bdx_cdn::How;
use bdx_index::search::{Found, Query as Ask};
use std::collections::{HashMap, HashSet};
use std::time::{Duration, Instant};

/// How long the first search of a new machine waits for the dictionary.
const WAIT_WORDS: Duration = Duration::from_secs(8);
/// So many full answers are enough to show first.
const QUICK: usize = 40;
/// Torrents looked at at least: the index gives them by popularity, and the best match may stand further down.
const LOOK: usize = 300;
/// The same for the first page, which should come fast.
const LOOK_FIRST: usize = 120;
/// ... and at most.
const LOOK_MAX: usize = 1000;
/// Reads in one part of the index for one question.
const BUDGET: u32 = 500;
/// Files smaller than this are mostly covers, notes and subtitles next to what was meant; they lose so many steps of popularity.
const SMALL: u64 = 256 << 10;
const SMALL_COST: i32 = 300;
/// A torrent of more files than this is a collection.
const MANY: u32 = 50;

/// A file that answers, and where it lies.
struct Row { key: Key, rec: Rec, tname: String, ih: [u8; 20], fi: u32 }

struct Run<'a> { ix: &'a Index, dict: Option<&'a Words>, plans: Vec<(Plan, u32)>, stat: Stat, asked: HashSet<String>, hits: HashMap<[u8; 20], bdx_index::search::Hit>, /// some question has more answers
    more: bool }

impl Run<'_> {
    /// Asks what was not asked yet, all at once.
    fn ask(&mut self, qs: Vec<Ask>, limit: usize) -> Result<()> {
        let qs: Vec<Ask> = qs.into_iter().filter(|q| self.asked.insert(format!("{limit} {:?} {:?}", q.terms, q.phrases))).collect();
        if qs.is_empty() { return Ok(()); }
        let how = How { budget: BUDGET.max(limit as u32), stop: crate::http::current() };
        let got: Vec<Found> = self.ix.find(&qs, limit, &how)?;
        self.stat.rounds += got.iter().map(|f| f.rounds).max().unwrap_or(0);
        for f in got {
            self.stat.reqs += f.reads;
            self.stat.kb += f.bytes as f64 / 1024.0;
            self.more |= f.more;
            for h in f.hits {
                match self.hits.get_mut(&h.ih) {
                    Some(old) => for f in h.files { if !old.files.iter().any(|x| x.no == f.no) { old.files.push(f); } },
                    None => { self.hits.insert(h.ih, h); }
                }
            }
        }
        Ok(())
    }

    fn ask_plans(&mut self, limit: usize) -> Result<Vec<Row>> {
        let qs = self.plans.iter().flat_map(|p| p.0.questions(self.dict, None)).collect();
        self.ask(qs, limit)?;
        Ok(self.score())
    }

    fn score(&mut self) -> Vec<Row> {
        let n = self.ix.about().files;
        for (p, _) in &mut self.plans {
            let df: HashMap<String, u64> = p.alts.iter().flat_map(|a| &a.toks).map(|t| (t.clone(), self.dict.map_or(0, |d| d.df(t)))).collect();
            p.weigh(&df, n);
        }
        // a file is as popular as all torrents that have it
        let base = |p: &str| p.rsplit('/').next().unwrap_or(p).to_lowercase();
        let mut all: HashMap<(String, u64), u64> = HashMap::new();
        for h in self.hits.values() { for f in &h.files { *all.entry((base(&f.path), f.size)).or_default() += h.peers as u64 + 1; } }
        let mut out = vec![];
        for h in self.hits.values() {
            for f in &h.files {
                let (dir, name) = f.path.rsplit_once('/').unwrap_or(("", &f.path));
                let rec = Rec { score: all[&(base(&f.path), f.size)], size: f.size, fname: name.to_string(), tname: if dir.is_empty() { h.name.clone() } else { format!("{} / {dir}", h.name) } };
                let Some(mut key) = self.plans.iter().filter_map(|(p, more)| p.score(&rec).map(|k| Key { cost: k.cost + more, ..k })).min() else { continue };
                if f.size < SMALL && f.size * 2 < h.size { key.good.0 -= SMALL_COST; }
                // peers of a large collection did not come for this one file
                if h.total > MANY && f.size < h.size / MANY as u64 { key.good.0 -= (100.0 * (1.0 + (h.total as f64 / MANY as f64).log2()).min(5.0)) as i32; }
                out.push(Row { key, rec, tname: h.name.clone(), ih: h.ih, fi: f.no });
            }
        }
        out.sort_by(|a, b| a.key.cmp(&b.key).then_with(|| (&a.rec.fname, a.rec.size, a.ih, a.fi).cmp(&(&b.rec.fname, b.rec.size, b.ih, b.fi))));
        out
    }

    /// Corrections without a dictionary, from the index's table of near words.
    fn typos_from_index(&mut self) -> Result<()> {
        let ws = self.plans[0].0.correctable();
        let near = self.ix.cdn().near(&ws.iter().map(|w| w.1.as_str()).collect::<Vec<_>>())?;
        for ((i, w), near) in ws.into_iter().zip(near) {
            let own = near.iter().find(|n| n.2 == 0).map_or(0, |n| n.1 as u64);
            let c = pick_typos(&w, own, near.iter().map(|n| (n.0.as_str(), n.1 as u64)), 3);
            self.plans[0].0.typos(i, c);
        }
        self.plans[0].0.go_on();
        Ok(())
    }
}

/// Different files that have every word needed.
fn count(f: &[Row], ok: impl Fn(&Key) -> bool) -> usize {
    f.iter().filter(|x| x.key.level <= 1 && ok(&x.key)).map(|x| (x.rec.fname.as_str(), x.rec.size)).collect::<HashSet<_>>().len()
}

impl Index {
    /// Several questions at once. A layer that is gone since the list was read: the list is read again.
    fn find(&self, qs: &[Ask], limit: usize, how: &How) -> Result<Vec<Found>> {
        let run = || -> Result<Vec<Found>> {
            let cdn = self.cdn();
            std::thread::scope(|s| {
                let jobs: Vec<_> = qs.iter().map(|q| { let cdn = &cdn; s.spawn(move || cdn.find_as(q, limit, how)) }).collect();
                jobs.into_iter().map(|j| j.join().ok().context("a search failed")?).collect()
            })
        };
        run().or_else(|e| { if crate::http::stopped() || !self.reopen()? { return Err(e); } run() })
    }

    /// Top-k results. Words in quotes must stand together exactly as given; a trailing '*' makes the last word a
    /// prefix. Otherwise words also match other spellings, forms and corrections of them, after what was typed.
    pub fn search(&self, q: &str, k: usize) -> Result<(Vec<Hit>, Stat)> { self.search_until(q, k, k) }

    /// The same, but fewer torrents are looked at and other titles are asked for only when there is little without them:
    /// `Stat::more` says that `search` will find more.
    pub fn search_quick(&self, q: &str, k: usize) -> Result<(Vec<Hit>, Stat)> { self.search_until(q, k, k.min(QUICK)) }

    fn search_until(&self, q: &str, k: usize, enough: usize) -> Result<(Vec<Hit>, Stat)> {
        self.refresh();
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
        if query.words.is_empty() || bdx_index::banned::name(q) { return Ok((vec![], Stat::default())); }
        let films = self.titles.get(if self.films && query.phrases.is_empty() { WAIT_WORDS } else { Duration::ZERO }).filter(|_| self.films && query.phrases.is_empty());
        let film = |q: &str| films.as_ref().and_then(|t| t.known(q));
        let mut plans = vec![(Plan::new(&query, dict), 0)];
        plans[0].0.film = film(q);
        let look = if enough < k { LOOK_FIRST } else { k.clamp(LOOK, LOOK_MAX) };
        let mut run = Run { ix: self, dict, plans, stat: Stat::default(), asked: HashSet::new(), hits: HashMap::new(), more: false };
        let mut found = run.ask_plans(look)?;
        // the same film under its other titles: they come after the title typed, so only when that gave less than was asked for
        if count(&found, |x| x.cost <= COST_WRITTEN) < enough {
            let t = self.titles.get(Duration::ZERO).filter(|_| query.phrases.is_empty() && !query.star);
            let other = t.map_or(vec![], |t| t.other(q));
            if !other.is_empty() {
                run.plans.extend(other.iter().map(|o| { let mut p = Plan::new(&Query::parse(o), dict); p.film = film(o); (p, COST_WRITTEN) }));
                found = run.ask_plans(look)?;
            }
        }
        let few = k.min(MIN_EXACT);
        if count(&found, |x| x.cost <= COST_WRITTEN) < few && query.words.iter().any(|w| !w.1 || query.last_quoted) {
            match dict { Some(d) => run.plans[0].0.expand(d), None => run.typos_from_index()? }
            found = run.ask_plans(look)?;
        }
        // answers that lack a word only when there are few without
        let full = count(&found, |_| true);
        let partial = full < if run.plans[0].0.short() { 1 } else { few };
        if partial {
            let p = &run.plans[0].0;
            let words = p.items.iter().filter(|i| i.kind == Kind::Word && !i.optional).count();
            let mut qs: Vec<Ask> = if words > 1 { p.spare().into_iter().take(4).filter_map(|i| p.questions(dict, Some(i)).into_iter().next()).collect() } else { vec![] };
            // a part that is not there: at least the others
            if words == 1 { if let Some(i) = p.items.iter().position(|i| matches!(i.kind, Kind::Num(_))) { qs.extend(p.questions(dict, Some(i)).into_iter().next()); } }
            run.ask(qs, few * 3)?;
            found = run.score();
        }
        let have: HashSet<String> = found.iter().take(200).flat_map(|r| [&r.rec.fname, &r.rec.tname]).flat_map(|s| bdx_index::text::words(s)).flat_map(|w| [bdx_index::text::translit(&w), Some(w)]).flatten().collect();
        let also = run.plans[0].0.instead(&have.iter().map(|w| w.as_str()).collect());
        let stat = Stat { ms: t0.elapsed().as_secs_f64() * 1000.0, layout: None, also, more: run.more || enough < k && full < k, ..run.stat };
        Ok((merge(found, partial, k), stat))
    }
}

/// One result per (name, size) with every torrent that has it (more swarms to stream from), the best first.
fn merge(found: Vec<Row>, partial: bool, k: usize) -> Vec<Hit> {
    let mut at: HashMap<(String, u64), usize> = HashMap::new();
    let mut out: Vec<Hit> = vec![];
    for r in found.into_iter().filter(|x| partial || x.key.level <= 1) {
        let id = (r.rec.fname, r.rec.size);
        let to = (hex(&r.ih), r.fi);
        if let Some(&i) = at.get(&id) {
            let h: &mut Hit = &mut out[i];
            if h.torrents.len() < MAX_REFS && !h.torrents.iter().any(|x| x.0 == to.0) { h.torrents.push(to); }
            continue;
        }
        if out.len() == k { continue; }
        at.insert(id.clone(), out.len());
        out.push(Hit { name: id.0, size: id.1, peers: r.rec.score.min(u32::MAX as u64) as u32, torrent: r.tname, fuzzy: r.key.level > 0 || r.key.cost >= COST_FORM, torrents: vec![to] });
    }
    out
}
