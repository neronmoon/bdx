//! What a query means: its words, what else in the index stands for each of them, and how well a record answers it.
//!
//! An Alt is one or several index words in a row that stand for one or several query words, at a cost: 0 the word as typed,
//! 1 another way to write it, 2 another form of it, 3 per typo. A record's place follows from the words it lacks, the cost
//! of the rest, then popularity less a penalty for words outside of the file name or far from each other.

use crate::common::{words_of, is_alnum, is_season, Query, Rec};
// names are compared as the index keeps words: without diacritics
use bdx_index::text::norm as plain;
use bdx_index::search::{Query as Ask, Term};
use crate::words::{han_variants, index_translit, is_cyr, typos_in, Words};
use std::cmp::Reverse;
use std::collections::HashMap;

pub const COST_WRITTEN: u32 = 1;
pub const COST_FORM: u32 = 2;
pub const COST_TYPO: u32 = 3;
/// Corrections tried per word.
const TYPOS: usize = 3;
/// Words tried for a beginning.
const COMPLETIONS: usize = 8;
/// Questions at a time at most.
const QUESTIONS: usize = 6;
const ROMAN: [&str; 10] = ["i", "ii", "iii", "iv", "v", "vi", "vii", "viii", "ix", "x"];
const PARTS: [&str; 10] = ["one", "two", "three", "four", "five", "six", "seven", "eight", "nine", "ten"];

#[derive(Clone, Debug, PartialEq)]
pub enum Kind {
    Word,
    /// 2, ii, two: a part's number. One digit is not in the index: it is looked for in the names found by other words.
    Num(u32),
    /// One letter, likewise.
    Letter(char),
}

#[derive(Clone, Debug)]
pub struct Item {
    pub w: String,
    pub kind: Kind,
    pub quoted: bool,
    /// Says what the file is, not which one ("movie", "download"): hardly counts when missing.
    pub optional: bool,
}

#[derive(Clone, Debug)]
pub struct Alt {
    /// The query words it stands for: items[from..from + n].
    pub from: usize,
    pub n: usize,
    pub toks: Vec<String>,
    pub cost: u32,
    /// Any word that begins with it will do.
    pub prefix: bool,
}

#[derive(Default)]
pub struct Plan {
    pub q: Query,
    pub items: Vec<Item>,
    pub alts: Vec<Alt>,
    /// By item: how much is lost without it (set once the counts are known).
    pub weight: Vec<f64>,
    by_tok: HashMap<String, Vec<(u32, u32)>>,
    prefixes: Vec<u32>,
    latin: bool,
    nums: bool,
    /// The title when the query is a well-known film: its video goes before songs and books of the same name.
    pub film: Option<Vec<String>>,
}

pub fn roman(w: &str) -> Option<u32> {
    ROMAN.iter().position(|x| *x == w).map(|i| i as u32 + 1)
}

/// The number of a part, 1 to 10, in any writing. Must match part_no() of crawler/src/segidx.rs.
pub fn part_no(w: &str) -> Option<u32> {
    if w.len() > 5 || !w.is_ascii() { return None; }
    if let Some(n) = roman(w) { return Some(n); }
    if let Some(i) = PARTS.iter().position(|x| *x == w) { return Some(i as u32 + 1); }
    if w.len() <= 2 && w.bytes().all(|b| b.is_ascii_digit()) { return w.parse().ok().filter(|n| (1..=10).contains(n)); }
    None
}

const OPTIONAL: [&str; 30] = ["movie", "movies", "film", "films", "watch", "online", "free", "download", "downloads", "torrent", "torrents", "full", "hd", "video", "file",
    "смотреть", "онлайн", "фильм", "фильмы", "скачать", "торрент", "бесплатно", "сериал", "видео", "файл", "хорошем", "качестве", "pelicula", "descargar", "gratis"];

pub fn is_optional(w: &str) -> bool { OPTIONAL.contains(&w) }

/// A name's words with their places. Single letters and digits count too; a digit of 5.1 or 2.0 is none.
fn each_token<'a>(s: &'a str, mut f: impl FnMut(&'a str, u32)) {
    let cjk = |c: char| matches!(c as u32, 0x3040..=0x30ff | 0x3400..=0x4dbf | 0x4e00..=0x9fff | 0xac00..=0xd7af | 0xf900..=0xfaff);
    let digit = |t: &str| t.len() == 1 && t.as_bytes()[0].is_ascii_digit();
    let mut pos = 0u32;
    // a digit waits for the token after it: channels are written 5.1, 5 1, 2.0
    let mut held: Option<(&'a str, u32)> = None;
    let mut skip_next = false;
    let mut put = |t: &'a str, held: &mut Option<(&'a str, u32)>, skip: &mut bool| {
        if let Some((h, p)) = held.take() {
            if matches!(t, "0" | "1") { *skip = true; } else { f(h, p); }
        }
        if std::mem::take(skip) && digit(t) { pos += 1; return; }
        if digit(t) { *held = Some((t, pos)); } else { f(t, pos); }
        pos += 1;
    };
    let mut run = |a: usize, b: usize| {
        let w = &s[a..b];
        if !w.chars().any(cjk) { put(w, &mut held, &mut skip_next); return; }
        let c: Vec<(usize, char)> = w.char_indices().collect();
        let at = |i: usize| if i < c.len() { c[i].0 } else { w.len() };
        let mut i = 0;
        while i < c.len() {
            let j = (i..c.len()).find(|&j| cjk(c[j].1) != cjk(c[i].1)).unwrap_or(c.len());
            if cjk(c[i].1) && j - i > 2 { for k in i..j - 1 { put(&w[at(k)..at(k + 2)], &mut held, &mut skip_next); } } else { put(&w[at(i)..at(j)], &mut held, &mut skip_next); }
            i = j;
        }
    };
    let mut st: Option<usize> = None;
    for (i, c) in s.char_indices() {
        match (is_alnum(c), st) {
            (true, None) => st = Some(i),
            (false, Some(a)) => { run(a, i); st = None; }
            _ => {}
        }
    }
    if let Some(a) = st { run(a, s.len()); }
    if let Some((h, p)) = held { f(h, p); }
}

/// Where a record stands among the results: the less the better.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Key {
    /// 0: nothing is missing, 1: only optional words, 2: little, 3: much
    pub level: u32,
    /// what is missing, in twentieths of the query's weight
    pub lost: u32,
    /// the worst of its words: 0 as typed, 1 written otherwise, 2 a guess
    pub cost: u32,
    pub good: Reverse<i32>,
    pub score: Reverse<u64>,
}

/// Matches of one item in one field.
#[derive(Clone, Copy)]
struct Found { cost: u32, n: usize, at: [u32; 4] }
const NONE: Found = Found { cost: u32::MAX, n: 0, at: [0; 4] };

impl Plan {
    /// The query's words and what is certain about them. With a dictionary also other spellings; typos only for words
    /// that it does not have (expand() adds the rest).
    pub fn new(q: &Query, dict: Option<&Words>) -> Plan {
        let mut p = Plan { q: q.clone(), ..Default::default() };
        for (w, quoted) in &q.all {
            let one = w.chars().count() == 1 && !q.words.iter().any(|x| x.0 == *w);
            let kind = match part_no(w) {
                // in a lone "ii" or a quoted phrase the word itself is meant
                Some(n) if !quoted && q.all.len() > 1 && (one || roman(w).is_some()) => Kind::Num(n),
                _ if one => Kind::Letter(w.chars().next().unwrap()),
                _ => Kind::Word,
            };
            if one && *quoted { continue; } // the phrase check sees to it
            p.items.push(Item { w: w.clone(), kind, quoted: *quoted, optional: !quoted && is_optional(w) });
        }
        if p.items.iter().all(|i| i.optional) { for i in &mut p.items { i.optional = false; } }
        for i in 0..p.items.len() {
            let it = p.items[i].clone();
            match it.kind {
                Kind::Letter(_) => continue,
                Kind::Num(n) => {
                    if it.w.len() > 1 { p.add(i, 1, vec![it.w.clone()], 0, false); }
                    // rocky 2: a key of its own
                    if i > 0 && p.items[i - 1].kind == Kind::Word && !p.items[i - 1].quoted { let w = p.items[i - 1].w.clone(); p.add(i - 1, 2, vec![format!("{w}_{n}")], 0, false); if let Some(t) = index_translit(&w) { p.add(i - 1, 2, vec![format!("{t}_{n}")], COST_WRITTEN, false); } }
                    continue;
                }
                Kind::Word => {}
            }
            // a season stands for its episodes too: s01 finds S01E02
            p.add(i, 1, vec![it.w.clone()], 0, !it.quoted && is_season(&it.w) || q.star && it.w == q.words[q.last].0);
            if it.quoted { continue; }
            if let Some(t) = index_translit(&it.w) { p.add(i, 1, vec![t], COST_WRITTEN, false); }
            for v in han_variants(&it.w) { p.add(i, 1, vec![v], 0, false); }
            let Some(d) = dict else { continue };
            for v in d.spellings(&it.w) { p.add(i, 1, vec![v], 0, false); }
            for v in d.translits(&it.w, 4) { p.add(i, 1, vec![v], COST_WRITTEN, false); }
            if let Some(v) = d.split(&it.w, false) { p.add(i, 1, v, COST_WRITTEN, false); }
            for n in 2..=3 {
                let Some(run) = p.items.get(i..i + n) else { break };
                if run.iter().any(|x| x.kind != Kind::Word || x.quoted || x.w.chars().all(|c| c.is_numeric())) { break; }
                let j: String = run.iter().map(|x| x.w.as_str()).collect();
                if d.df(&j) >= 3 { p.add(i, n, vec![j], COST_WRITTEN, false); }
            }
            // a word that is not there, or a far commoner one a letter away: its files come after the exact ones
            let own = d.df(&it.w);
            let t = d.typos(&it.w, TYPOS);
            p.typos(i, if own == 0 { t } else { t.into_iter().filter(|x| x.1 == 1 && d.df(&x.0) >= own.saturating_mul(100)).take(1).collect() });
        }
        p
    }

    /// Too little was found: completions of the last word, forms, typos of the words that exist.
    pub fn expand(&mut self, dict: &Words) {
        for i in 0..self.items.len() {
            let it = self.items[i].clone();
            if it.kind != Kind::Word || it.quoted { continue; }
            if let Some(v) = dict.split(&it.w, true) { self.add(i, 1, v, COST_FORM, false); }
            if it.w.len() == 3 { for v in dict.translits(&it.w, 3) { self.add(i, 1, vec![v], COST_FORM, false); } }
            for v in dict.forms(&it.w) { self.add(i, 1, vec![v], COST_FORM, false); }
            // two letters wrong leave many candidates
            self.typos(i, dict.typos(&it.w, if typos_in(&it.w) == 2 && dict.df(&it.w) == 0 { 2 * TYPOS } else { TYPOS }));
        }
        self.go_on();
    }

    /// The word typed last may be unfinished.
    pub fn go_on(&mut self) {
        let Some(i) = self.q.words.get(self.q.last).and_then(|w| self.items.iter().position(|x| x.w == w.0)) else { return };
        if self.items[i].w.chars().count() >= 3 { let w = self.items[i].w.clone(); self.add(i, 1, vec![w], COST_WRITTEN, true); }
    }

    /// Of words that the index does not have (have: those it has), what was found in place of them.
    pub fn instead(&self, have: &std::collections::HashSet<&str>) -> Vec<String> {
        let ok = |a: &Alt| a.toks.iter().any(|t| have.contains(t.as_str()));
        (0..self.items.len()).filter(|&i| self.items[i].kind == Kind::Word && !self.alts.iter().any(|a| a.from == i && a.n == 1 && a.cost == 0 && ok(a)))
            .filter_map(|i| self.alts.iter().filter(|a| a.from == i && a.cost > 0 && !a.prefix && ok(a)).min_by_key(|a| a.cost).map(|a| a.toks.join(" "))).collect()
    }

    pub fn typos(&mut self, i: usize, v: Vec<(String, usize)>) {
        for (w, e) in v { self.add(i, 1, vec![w], COST_TYPO * e as u32, false); }
    }

    /// Words that may be corrected.
    pub fn correctable(&self) -> Vec<(usize, String)> {
        self.items.iter().enumerate().filter(|(_, x)| x.kind == Kind::Word && !x.quoted && typos_in(&x.w) > 0).map(|(i, x)| (i, x.w.clone())).collect()
    }

    pub fn add(&mut self, from: usize, n: usize, toks: Vec<String>, cost: u32, prefix: bool) {
        let toks: Vec<String> = toks.iter().map(|t| plain(t)).collect();
        if self.alts.iter().any(|a| a.from == from && a.n == n && a.toks == toks && a.cost <= cost && a.prefix == prefix) { return; }
        let id = self.alts.len() as u32;
        for (j, t) in toks.iter().enumerate() { self.by_tok.entry(t.clone()).or_default().push((id, j as u32)); }
        if prefix { self.prefixes.push(id); }
        self.latin |= toks.iter().any(|t| t.is_ascii());
        self.alts.push(Alt { from, n, toks, cost, prefix });
    }

    /// The questions for the index: a file must have one of the words of every term. Words that the index does not keep
    /// (single letters, a lone 1) and those that say little are left to score(). An item written as several words makes a
    /// question of its own.
    pub fn questions(&self, dict: Option<&Words>, without: Option<usize>) -> Vec<Ask> {
        let all_optional = self.items.iter().all(|i| i.optional);
        let term = |i: usize| -> Option<Term> {
            let it = &self.items[i];
            if Some(i) == without || matches!(it.kind, Kind::Letter(_)) || it.optional && !all_optional { return None; }
            let mut any: Vec<String> = vec![];
            for a in self.alts.iter().filter(|a| a.from == i && a.n == 1 && a.toks.len() == 1) {
                any.push(a.toks[0].clone());
                // the index has a Russian word in its own letters only
                if let Some(d) = dict { any.extend(d.cyrillic(&a.toks[0])); }
                if let Some(d) = dict.filter(|_| a.prefix && !a.toks[0].chars().any(|c| c.is_numeric())) { any.extend(d.complete(&a.toks[0], COMPLETIONS).iter().map(|w| plain(w))); }
            }
            if let Kind::Num(n) = it.kind {
                // the first part mostly goes without its number
                if n == 1 || i == 0 { return None; }
                for a in self.alts.iter().filter(|a| a.from == i - 1 && a.n == 1 && a.toks.len() == 1) { any.extend([format!("{}_{n}", a.toks[0]), format!("{}{n}", a.toks[0])]); }
                any.extend([ROMAN, PARTS].iter().map(|v| v[n as usize - 1].to_string()).filter(|w| w.len() > 1));
                if n == 10 { any.push("10".into()); }
            }
            any.iter_mut().for_each(|w| *w = bdx_index::text::key(w).to_string());
            let mut seen = std::collections::HashSet::new();
            any.retain(|w| seen.insert(w.clone()));
            (!any.is_empty()).then_some(Term { any })
        };
        let terms: Vec<Option<Term>> = (0..self.items.len()).map(term).collect();
        let phrases: Vec<Vec<String>> = if self.q.star { vec![] } else { self.q.phrases.iter().filter(|p| p.len() > 1).map(|p| p.iter().flat_map(|w| bdx_index::text::words(w)).collect()).collect() };
        let ask = |terms: Vec<Term>| Ask { terms, phrases: phrases.clone(), ..Default::default() };
        let mut out = vec![ask(terms.iter().flatten().cloned().collect())];
        for a in self.alts.iter().filter(|a| a.n > 1 || a.toks.len() > 1) {
            if a.toks[0].contains('_') || without.is_some_and(|w| (a.from..a.from + a.n).contains(&w)) { continue; }
            let own = a.toks.iter().filter(|t| t.chars().count() > 1).map(|t| Term { any: std::iter::once(bdx_index::text::key(t).to_string()).chain(dict.map_or(vec![], |d| d.cyrillic(t))).collect() });
            out.push(ask(terms.iter().enumerate().filter(|(i, _)| !(a.from..a.from + a.n).contains(i)).filter_map(|x| x.1.clone()).chain(own).collect()));
        }
        // the film itself, however many other files have these words
        if self.film.is_some() { let mut q = out[0].clone(); q.terms.push(Term { any: vec!["kind:video".into()] }); out.insert(1, q); }
        out.retain(|q| !q.terms.is_empty());
        out.truncate(QUESTIONS);
        out
    }

    /// Items that an answer may lack, those that say least first.
    pub fn spare(&self) -> Vec<usize> {
        let mut v: Vec<usize> = (0..self.items.len()).filter(|&i| !self.items[i].quoted && !self.items[i].optional && !matches!(self.items[i].kind, Kind::Letter(_))).collect();
        v.sort_by(|&a, &b| self.weight[a].total_cmp(&self.weight[b]));
        v
    }

    /// Weights of the words from their counts (0: unknown): a rare word says more.
    pub fn weigh(&mut self, df: &HashMap<String, u64>, ndocs: u64) {
        self.weight = self.items.iter().enumerate().map(|(i, it)| {
            if it.optional { return 0.3; }
            match it.kind { Kind::Num(_) => return 5.0, Kind::Letter(_) => return 3.0, Kind::Word => {} }
            let n = self.alts.iter().filter(|a| a.from == i && a.n == 1 && a.toks.len() == 1).filter_map(|a| df.get(&a.toks[0])).max().copied().unwrap_or(0);
            (1.0 + ndocs as f64 / (n as f64 + 1.0)).ln().min(14.0)
        }).collect();
        self.nums = self.items.iter().any(|x| x.kind != Kind::Word);
    }

    fn scan(&self, text: &str, out: &mut [Found]) {
        let mut runs: Vec<(u32, u32, u32)> = vec![]; // alt, words matched so far, place of the last one
        let mut hit = |alt: &Alt, pos: u32| for (k, f) in out[alt.from..alt.from + alt.n].iter_mut().enumerate() {
            // the cost of words written together is counted once
            let cost = if k == 0 { alt.cost } else { 0 };
            if f.n < 4 { f.at[f.n] = pos + k as u32 * (alt.toks.len() == 1 && alt.n > 1) as u32; f.n += 1; }
            f.cost = f.cost.min(cost);
        };
        let mut nums: Vec<(usize, u32)> = vec![];
        each_token(text, |t, pos| {
            let mut look = |t: &str| {
                for &(a, j) in self.by_tok.get(t).map_or(&[][..], |v| v) {
                    let alt = &self.alts[a as usize];
                    if alt.toks.len() == 1 { hit(alt, pos); continue; }
                    if j == 0 { runs.retain(|r| r.0 != a); runs.push((a, 1, pos)); continue; }
                    if let Some(r) = runs.iter_mut().find(|r| r.0 == a && r.1 == j && r.2 + 1 == pos) {
                        *r = (a, j + 1, pos);
                        if j as usize + 1 == alt.toks.len() { hit(alt, pos); }
                    }
                }
                for &a in &self.prefixes { let alt = &self.alts[a as usize]; if t.len() > alt.toks[0].len() && t.starts_with(alt.toks[0].as_str()) { hit(alt, pos); } }
            };
            look(t);
            if self.latin && is_cyr(t) { if let Some(x) = index_translit(t) { look(&x); } }
            if self.nums {
                for (i, it) in self.items.iter().enumerate() {
                    let ok = match it.kind { Kind::Num(n) => part_no(t) == Some(n), Kind::Letter(c) => t.chars().eq([c]), Kind::Word => false };
                    if ok { nums.push((i, pos)); }
                }
            }
        });
        for (i, pos) in nums { let f = &mut out[i]; f.cost = 0; if f.n < 4 { f.at[f.n] = pos; f.n += 1; } }
    }

    /// The record's place, None if it does not answer the query.
    pub fn score(&self, r: &Rec) -> Option<Key> {
        let k = self.items.len();
        let (mut name, mut tor) = (vec![NONE; k], vec![NONE; k]);
        self.scan(&plain(&r.fname), &mut name);
        self.scan(&plain(&r.tname), &mut tor);
        let mut worst = 0;
        let (mut cost, mut lost, mut all, mut missing, mut found, mut here, mut there) = (0, 0.0, 0.0, false, 0u32, 0u32, 0u32);
        for i in 0..k {
            all += self.weight[i];
            let c = name[i].cost.min(tor[i].cost);
            if c == u32::MAX {
                if self.items[i].quoted { return None; }
                lost += self.weight[i];
                missing |= !self.items[i].optional;
                continue;
            }
            cost += c;
            worst = worst.max(c);
            found += 1;
            here += (name[i].n > 0) as u32;
            there += (tor[i].n > 0) as u32;
        }
        if found == 0 { return None; }
        let part = lost / all;
        let level = if lost == 0.0 { 0 } else if !missing { 1 } else if part <= 0.35 { 2 } else if part <= 0.7 { 3 } else { return None };
        if !self.q.phrases_in(&r.fname, &r.tname, self.prefixes.iter().any(|&a| self.items[self.alts[a as usize].from].quoted)) { return None; }
        let attr = if here == found { 0 } else if here * 2 >= found { 1 } else if here > 0 { 2 } else { 3 };
        // a part's number that stands apart from the title is likely some other number
        for i in 1..k {
            if !matches!(self.items[i].kind, Kind::Num(_)) || name[i].n + tor[i].n == 0 || self.items[i - 1].kind != Kind::Word { continue; }
            let by = |f: &[Found]| { let (a, b) = (&f[i - 1], &f[i]); a.at[..a.n].iter().any(|&x| b.at[..b.n].iter().any(|&y| x.abs_diff(y) == 1)) };
            if !by(&name) && !by(&tor) { cost += COST_WRITTEN; worst = worst.max(COST_WRITTEN); }
        }
        // how far apart the words stand, in the field that has more of them
        let f = if here >= there { &name } else { &tor };
        let (mut gap, mut prev): (u32, Option<&Found>) = (0, None);
        for (it, x) in self.items.iter().zip(f).filter(|x| x.1.n > 0) {
            if let Some(p) = prev {
                let d = p.at[..p.n].iter().flat_map(|&a| x.at[..x.n].iter().map(move |&b| if b >= a { (b - a).max(1) - 1 } else { a - b })).min().unwrap_or(0);
                // a part's number stands right after the title; elsewhere it is any number
                let after = || p.at[..p.n].iter().any(|&a| x.at[..x.n].contains(&(a + 1)));
                gap += if matches!(it.kind, Kind::Num(_)) && !after() { 6 } else { d.min(3) };
            }
            prev = Some(x);
        }
        // among guesses (forms, typos) popularity tells as much as closeness
        let film = match &self.film { Some(t) if is_film(r) => FILM + if titled(&r.fname, t) { TITLED } else { 0.0 }, _ => 0.0 };
        let good = (r.score as f64 + 1.0).log2() + film - cost as f64 * GUESS - ATTR[attr] - GAP * (gap as f64).min(8.0);
        Some(Key { level, lost: if level < 2 { 0 } else { (part * 20.0) as u32 }, cost: worst.min(COST_FORM),  good: Reverse((good * 100.0) as i32), score: Reverse(r.score) })
    }

    /// How many words must be there for a partial answer to be worth showing next to full ones.
    pub fn short(&self) -> bool { self.items.iter().filter(|i| !i.optional).count() <= 2 }
}

/// A video too big for a clip or a trailer.
fn is_film(r: &Rec) -> bool {
    let ext = r.fname.rsplit('.').next().unwrap_or("").to_ascii_lowercase();
    r.size >= 300 << 20 && matches!(ext.as_str(), "mkv" | "avi" | "mp4" | "m4v" | "ts" | "m2ts" | "mov" | "wmv" | "vob")
}

/// Does the file's name begin with the title, with nothing more of a title after it? "01. Frozen (2013)", not "Frozen Fever".
fn titled(name: &str, title: &[String]) -> bool {
    let stem = name.rsplit_once('.').map_or(name, |x| x.0);
    let ws = words_of(&plain(stem), 1);
    let same = |a: &String, b: &String| *a == plain(b) || part_no(a).is_some_and(|n| part_no(b) == Some(n));
    let at = |i: usize| ws.len() >= i + title.len() && ws[i..].iter().zip(title).all(|(a, b)| same(a, b)) && ws.get(i + title.len()).is_none_or(|w| crate::titles::extra(w));
    // numbered files of a collection
    at(0) || ws.first().is_some_and(|w| w.len() <= 2 && w.bytes().all(|b| b.is_ascii_digit())) && at(1)
}

/// Steps of popularity (each twice as many peers) a record loses for words outside of its file name.
const ATTR: [f64; 4] = [0.0, 1.5, 3.0, 8.0];
/// ... it gains as the film asked for
const FILM: f64 = 10.0;
/// ... and when the name says just this title: not a sequel, nor a film with these words in its own title.
const TITLED: f64 = 4.0;
/// ... for each unit of cost
const GUESS: f64 = 1.0;
/// ... and for each word between those of the query.
const GAP: f64 = 0.6;

#[cfg(test)]
mod tests {
    use super::*;

    fn rec(f: &str, t: &str, n: u64) -> Rec { Rec { score: n, size: 1, fname: f.into(), tname: t.into() } }
    /// Records from best to worst.
    fn order<'a>(q: &str, d: &Words, more: bool, v: &[(&'a str, &'a str, u64)]) -> Vec<&'a str> {
        let mut p = Plan::new(&Query::parse(q), Some(d));
        if more { p.expand(d); }
        p.weigh(&HashMap::new(), 1000);
        let mut o: Vec<(Key, &str)> = v.iter().filter_map(|x| Some((p.score(&rec(x.0, x.1, x.2))?, x.0))).collect();
        o.sort();
        o.into_iter().map(|x| x.1).collect()
    }

    #[test]
    fn tokens() {
        let t = |s: &str| { let mut v = vec![]; each_token(s, |t, p| v.push(format!("{t}{p}"))); v.join(" ") };
        assert_eq!(t("rocky.2.ddp5.1.x264"), "rocky0 21 ddp52 13 x2644");
        assert_eq!(t("a 5.1 b 2.0 c 3"), "a0 b3 c6 37");
        assert_eq!(t("東京事変x"), "東京0 京事1 事変2 x3");
    }

    #[test]
    fn places() {
        let d = crate::words::tests::dict(&[("rocky", 9000), ("ii", 90000), ("big", 90000), ("buck", 9000), ("bunny", 9000), ("you", 90000), ("tube", 9000), ("youtube", 90000), ("война", 9000), ("войны", 900),
            ("мир", 90000), ("мира", 9000), ("pokemon", 9000), ("pokémon", 900), ("debian", 9000), ("netinst", 900)]);
        assert_eq!(order("rocky 2", &d, false, &[("Rocky.1976.DDP2.0.mkv", "", 1800), ("Rocky.II.1979.mkv", "", 200), ("Rocky.2.mkv", "", 90), ("Rocky.III.mkv", "", 900)])[..2], ["Rocky.II.1979.mkv", "Rocky.2.mkv"]);
        assert_eq!(order("rocky ii", &d, false, &[("Rocky.1976.mkv", "", 1800), ("Rocky 2.mkv", "", 90)])[0], "Rocky 2.mkv");
        assert_eq!(order("big buckbunny", &d, false, &[("Big.Bunny.mkv", "", 900), ("Big.Buck.Bunny.mkv", "", 9)])[0], "Big.Buck.Bunny.mkv");
        assert_eq!(order("you tube", &d, false, &[("You.and.the.big.old.tube.mp4", "", 30), ("youtube.mp4", "", 30)]).len(), 2);
        assert_eq!(order("voina i mir", &d, false, &[("Война и мир.avi", "", 3), ("Vojna.i.mir.avi", "", 2)]), ["Война и мир.avi", "Vojna.i.mir.avi"]);
        assert_eq!(order("войны и мира", &d, true, &[("Война и мир.avi", "", 3), ("Войны и мира.avi", "", 2)]), ["Войны и мира.avi", "Война и мир.avi"]);
        assert_eq!(order("pokémon", &d, false, &[("qjpeg.dll", "Pokémon Pokopia", 348), ("Pokemon Red.gb", "", 20), ("Pokémon.mkv", "", 30)]), ["Pokémon.mkv", "Pokemon Red.gb", "qjpeg.dll"]);
        assert_eq!(order("debina netinst", &d, false, &[("debian-13-netinst.iso", "", 3), ("netinst.txt", "", 9)])[0], "debian-13-netinst.iso");
        // the guide with both words side by side is not what everybody shares
        assert_eq!(order("big bunny", &d, false, &[("Big Bunny.pdf", "", 2), ("big-26.04.1-bunny.iso", "", 200)])[0], "big-26.04.1-bunny.iso");
        assert_eq!(order("bunny movie watch", &d, false, &[("Bunny.mkv", "", 3), ("other.mkv", "", 9)]), ["Bunny.mkv"]);
        assert!(order("\"big buck\"", &d, true, &[("Buck.Big.mkv", "", 3)]).is_empty());
    }
}
