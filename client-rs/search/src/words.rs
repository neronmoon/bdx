//! The dictionary: words of the whole index with how often they occur, kept by the client.
//!
//! With it a query is corrected without reading anything: typos, words written together or apart, other spellings
//! (diacritics, transliteration), forms of a word, the wrong keyboard layout. The publisher builds it
//! (crawler/src/words.rs) as an FST: word -> 2 * round(4 * log2(count)) + (the word is a transliteration of a Cyrillic one).

use crate::common::{norm, osa, translit, words};
use crate::fold;
use anyhow::{anyhow, Result};
use fst::raw::{Fst, Node};
use fst::{IntoStreamer, Streamer};
use levenshtein_automata::{Distance, LevenshteinAutomatonBuilder, DFA, SINK_STATE};
use std::collections::HashMap;
use std::sync::OnceLock;

/// A word is worth offering as a correction from this count on.
const MIN_DF: u64 = 3;

pub struct Words {
    fst: fst::Map<memmap2::Mmap>,
    /// All occurrences together, for probabilities.
    total: f64,
}

fn df_of(v: u64) -> u64 {
    2f64.powf((v >> 1) as f64 / 4.0).round() as u64
}

struct Dfa<'a>(&'a DFA);
impl fst::Automaton for Dfa<'_> {
    type State = u32;
    fn start(&self) -> u32 { self.0.initial_state() }
    fn is_match(&self, s: &u32) -> bool { matches!(self.0.distance(*s), Distance::Exact(_)) }
    fn can_match(&self, s: &u32) -> bool { *s != SINK_STATE }
    fn accept(&self, s: &u32, b: u8) -> u32 { self.0.transition(*s, b) }
}

pub fn is_cyr(w: &str) -> bool {
    w.chars().any(|c| ('а'..='я').contains(&c))
}

fn latin_base(c: char) -> Option<&'static str> {
    if c.is_ascii() { return None; }
    fold::LATIN.binary_search_by_key(&c, |x| x.0).ok().map(|i| fold::LATIN[i].1)
}

/// The word without diacritics, Latin letters only (й stays й).
pub fn fold_latin(w: &str) -> String {
    let mut o = String::with_capacity(w.len());
    for c in w.chars() {
        match latin_base(c) { Some(b) => o.push_str(b), None => o.push(c) }
    }
    o
}

/// Letters that fold to the text at the start of a word: base -> letters.
fn unfold() -> &'static HashMap<&'static str, Vec<char>> {
    static M: OnceLock<HashMap<&'static str, Vec<char>>> = OnceLock::new();
    M.get_or_init(|| {
        let mut m: HashMap<&'static str, Vec<char>> = HashMap::new();
        for (c, b) in fold::LATIN { m.entry(b).or_default().push(*c); }
        m
    })
}

fn pairs(t: &'static str, cell: &'static OnceLock<HashMap<char, char>>) -> &'static HashMap<char, char> {
    cell.get_or_init(|| { let c: Vec<char> = t.chars().collect(); c.chunks_exact(2).map(|p| (p[0], p[1])).collect() })
}

/// The same Chinese text in simplified and in traditional characters, where it differs.
pub fn han_variants(s: &str) -> Vec<String> {
    static A: OnceLock<HashMap<char, char>> = OnceLock::new();
    static B: OnceLock<HashMap<char, char>> = OnceLock::new();
    let mut out = vec![];
    for m in [pairs(fold::TO_SIMPLE, &A), pairs(fold::TO_TRAD, &B)] {
        let v: String = s.chars().map(|c| *m.get(&c).unwrap_or(&c)).collect();
        if v != s && !out.contains(&v) { out.push(v); }
    }
    out
}

const EN: &str = "qwertyuiop[]asdfghjkl;'zxcvbnm,.`QWERTYUIOP{}ASDFGHJKL:\"ZXCVBNM<>~";
const RU: &str = "йцукенгшщзхъфывапролджэячсмитьбюёЙЦУКЕНГШЩЗХЪФЫВАПРОЛДЖЭЯЧСМИТЬБЮЁ";

/// The text as the same keys give it in the other layout (English <-> Russian).
pub fn other_layout(s: &str) -> String {
    let ru = s.chars().filter(|c| RU.contains(*c)).count() > s.chars().filter(|c| c.is_ascii_alphabetic()).count();
    let (a, b) = if ru { (RU, EN) } else { (EN, RU) };
    s.chars().map(|c| a.chars().position(|x| x == c).and_then(|i| b.chars().nth(i)).unwrap_or(c)).collect()
}

const ENDINGS: [&str; 45] = ["иями", "ями", "ами", "ией", "иям", "ием", "иях", "ого", "его", "ому", "ему", "ыми", "ими", "ях", "ах", "ов", "ев", "ей", "ой", "ый", "ий", "ая", "яя",
        "ое", "ее", "ые", "ие", "ую", "юю", "ых", "их", "ом", "ем", "ам", "ям", "ия", "ья", "ию", "ью", "ии", "ьи", "ым", "им", "ье", "ье"];

/// Do two Russian words differ in the ending only? остров, острова: stems alone do not tell (ов is an ending too).
fn same_word_ru(a: &str, b: &str) -> bool {
    let end = |s: &str| s.is_empty() || ENDINGS.contains(&s) || s.chars().count() == 1 && "аеиоуыэюяьй".contains(s);
    let n = a.char_indices().zip(b.chars()).take_while(|(x, y)| x.1 == *y).map(|(x, _)| x.0 + x.1.len_utf8()).last().unwrap_or(0);
    // the letters are two bytes long each
    (0..3).filter_map(|i| n.checked_sub(2 * i)).any(|n| n >= 6 && end(&a[n..]) && end(&b[n..]))
}

/// A Russian word without its ending (nouns and adjectives), at least 3 letters.
pub fn stem_ru(w: &str) -> &str {

    for e in ENDINGS {
        if let Some(s) = w.strip_suffix(e) { if s.chars().count() >= 3 { return s; } }
    }
    match w.char_indices().next_back() {
        Some((i, c)) if "аеиоуыэюяьй".contains(c) && w[..i].chars().count() >= 3 => &w[..i],
        _ => w,
    }
}

/// Spellings of a transliterated Russian word in the index's own scheme (война -> voyna): voina, vojna -> voyna.
fn canon(w: &str) -> Vec<String> {
    if !w.bytes().all(|b| b.is_ascii_lowercase()) || w.len() < 4 { return vec![]; }
    let mut s = w.to_string();
    for (a, b) in [("shch", "sch"), ("shh", "sch"), ("kh", "h"), ("x", "h"), ("tz", "ts"), ("w", "v"), ("yo", "e"), ("jo", "e")] { s = s.replace(a, b); }
    let vowel = |c: Option<&u8>| c.is_some_and(|c| b"aeiouy".contains(c));
    let b = s.into_bytes();
    let mut o: Vec<u8> = vec![];
    for i in 0..b.len() {
        let (p, n) = (if i > 0 { b.get(i - 1) } else { None }, b.get(i + 1));
        match b[i] {
            b'c' if n != Some(&b'h') => o.extend_from_slice(b"ts"),
            // ye is a plain e at the start and after a vowel
            b'y' | b'j' if n == Some(&b'e') && (p.is_none() || vowel(p)) => {}
            b'j' => o.push(b'y'),
            b'i' if matches!(n, Some(b'a' | b'u')) => o.push(b'y'),
            b'i' if vowel(p) && !vowel(n) => o.push(b'y'),
            c => o.push(c),
        }
    }
    let base = String::from_utf8(o).unwrap();
    let mut out = vec![base.clone()];
    let mut add = |x: String| if !out.contains(&x) { out.push(x); };
    // мария: mariya; the rules above made it marya
    let c: Vec<char> = base.chars().collect();
    let mut t = String::new();
    for i in 0..c.len() {
        if c[i] == 'y' && i > 0 && !"aeiouy".contains(c[i - 1]) && matches!(c.get(i + 1), Some('a' | 'u')) { t.push('i'); }
        t.push(c[i]);
    }
    add(t);
    if let Some(p) = base.strip_suffix('y') {
        if p.ends_with(['k', 'g', 'n', 'h']) { add(format!("{p}iy")); add(format!("{p}yy")); }
    }
    if let Some(p) = base.strip_suffix("iy") { add(format!("{p}yy")); }
    out
}

/// Other people's spellings of a word transliterated as the index does it.
fn foreign(w: &str) -> Vec<String> {
    let mut out: Vec<String> = vec![];
    for (a, b) in [("y", "j"), ("y", "i"), ("h", "kh"), ("sch", "shch"), ("ts", "c"), ("ya", "ia"), ("ya", "ja"), ("yu", "iu"), ("yu", "ju"), ("iy", "y"), ("iy", "ij"), ("yy", "y"), ("yy", "iy")] {
        let v = w.replace(a, b);
        if v != w && !out.contains(&v) { out.push(v); }
    }
    out
}

/// Jaro-Winkler similarity: letters in common near the same place, and a bonus for the same beginning.
pub fn jaro_winkler(a: &[char], b: &[char]) -> f64 {
    if a.is_empty() || b.is_empty() { return 0.0; }
    let w = (a.len().max(b.len()) / 2).saturating_sub(1);
    let (mut ma, mut mb) = (vec![false; a.len()], vec![false; b.len()]);
    for i in 0..a.len() {
        for j in i.saturating_sub(w)..(i + w + 1).min(b.len()) {
            if !mb[j] && a[i] == b[j] { ma[i] = true; mb[j] = true; break; }
        }
    }
    let x: Vec<char> = a.iter().zip(&ma).filter(|p| *p.1).map(|p| *p.0).collect();
    let y: Vec<char> = b.iter().zip(&mb).filter(|p| *p.1).map(|p| *p.0).collect();
    if x.is_empty() { return 0.0; }
    let m = x.len() as f64;
    let t = x.iter().zip(&y).filter(|p| p.0 != p.1).count() as f64 / 2.0;
    let s = (m / a.len() as f64 + m / b.len() as f64 + (m - t) / m) / 3.0;
    let p = a.iter().zip(b).take(4).take_while(|p| p.0 == p.1).count() as f64;
    s + p * 0.1 * (1.0 - s)
}

/// Edits allowed in a word that is not in quotes: none in short ones, codes and numbers.
pub fn typos_in(w: &str) -> usize {
    let n = w.chars().count();
    if n < 4 || w.chars().any(|c| c.is_numeric()) || crate::plan::roman(w).is_some() { 0 } else if n < 6 { 1 } else { 2 }
}

/// Of words with their counts, the likeliest corrections of w (which itself occurs own times), best first: (word, edits).
pub fn pick_typos<'a>(w: &str, own: u64, from: impl Iterator<Item = (&'a str, u64)>, top: usize) -> Vec<(String, usize)> {
    let d = typos_in(w);
    let wc: Vec<char> = w.chars().collect();
    let folded = fold_latin(w);
    let mut c: Vec<(f64, &str, usize)> = vec![];
    for (k, df) in from {
        // a word people do write is wrong only next to a much more common one
        if df < MIN_DF || k == w || df < own.saturating_mul(10) || k.chars().any(|c| c.is_numeric()) { continue; }
        let kc: Vec<char> = k.chars().collect();
        if kc.len().abs_diff(wc.len()) > d || fold_latin(k) == folded { continue; }
        let e = osa(&wc, &kc, d);
        if e <= d { c.push(((df as f64).log2() - TYPO_COST * e as f64 + JW * jaro_winkler(&wc, &kc), k, e)); }
    }
    c.sort_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(b.1)));
    c.truncate(top);
    c.into_iter().map(|x| (x.1.to_string(), x.2)).collect()
}

impl Words {
    /// The unpacked file (see assets.rs).
    pub fn open(p: &std::path::Path) -> Result<Words> {
        let f = std::fs::File::open(p)?;
        // the file is written aside and renamed, and never changes afterwards
        let fst = fst::Map::new(unsafe { memmap2::Mmap::map(&f)? }).map_err(|e| anyhow!("dictionary: {e}"))?;
        Ok(Words { fst, total: 3e9 })
    }

    pub fn len(&self) -> usize { self.fst.len() }
    pub fn is_empty(&self) -> bool { self.fst.is_empty() }

    /// How often the word occurs (roughly); 0: not in the index, or not a word the dictionary keeps.
    pub fn df(&self, w: &str) -> u64 { self.fst.get(w).map_or(0, df_of) }
    fn from_cyr(&self, w: &str) -> bool { self.fst.get(w).is_some_and(|v| v & 1 == 1) }

    /// Corrections of a word, best first: (word, edits).
    pub fn typos(&self, w: &str, top: usize) -> Vec<(String, usize)> {
        let d = typos_in(w);
        if d == 0 { return vec![]; }
        static B: OnceLock<[LevenshteinAutomatonBuilder; 2]> = OnceLock::new();
        let dfa = B.get_or_init(|| [LevenshteinAutomatonBuilder::new(1, true), LevenshteinAutomatonBuilder::new(2, true)])[d - 1].build_dfa(w);
        let mut c: Vec<(String, u64)> = vec![];
        let mut st = self.fst.search(Dfa(&dfa)).into_stream();
        while let Some((k, v)) = st.next() { if let Ok(k) = std::str::from_utf8(k) { c.push((k.to_string(), df_of(v))); } }
        pick_typos(w, self.df(w), c.iter().map(|x| (x.0.as_str(), x.1)), top)
    }

    /// The same word with other diacritics: pokemon, pokémon.
    pub fn spellings(&self, w: &str) -> Vec<String> {
        let base = fold_latin(w);
        if !base.chars().any(|c| c.is_ascii_alphabetic()) || base.len() < 3 { return vec![]; }
        let mut out = vec![];
        self.walk(self.fst.as_fst(), self.fst.as_fst().root(), &base, &mut String::new(), &mut out);
        let own = self.df(w).max(self.df(&base));
        // the plain form always; a rare variant of a common word is not worth reading
        let mut v: Vec<(u64, String)> = out.into_iter().filter(|x| x != w).map(|x| (self.df(&x), x)).filter(|(d, x)| *x == base || *d >= MIN_DF && *d >= own / 200).collect();
        v.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        v.truncate(4);
        v.into_iter().map(|x| x.1).collect()
    }

    fn walk(&self, f: &Fst<memmap2::Mmap>, n: Node, rest: &str, cur: &mut String, out: &mut Vec<String>) {
        if rest.is_empty() {
            if n.is_final() { out.push(cur.clone()); }
            return;
        }
        let step = |s: &str| { let mut n = n; for b in s.bytes() { n = f.node(n.transition(n.find_input(b)?).addr); } Some(n) };
        let first = rest.chars().next().unwrap();
        let mut try_ = |c: char, used: usize, out: &mut Vec<String>| {
            let mut t = [0u8; 4];
            if let Some(m) = step(c.encode_utf8(&mut t)) {
                cur.push(c);
                self.walk(f, m, &rest[used..], cur, out);
                cur.pop();
            }
        };
        try_(first, first.len_utf8(), out);
        for l in [1, 2] {
            if let Some(cs) = rest.get(..l).and_then(|b| unfold().get(b)) { for &c in cs { try_(c, l, out); } }
        }
    }

    /// Transliterated words in other schemes, as far as such words exist.
    pub fn translits(&self, w: &str, min: usize) -> Vec<String> {
        if w.len() < min || !w.bytes().all(|b| b.is_ascii_lowercase()) { return vec![]; }
        let mut out: Vec<String> = canon(w).into_iter().filter(|x| x != w && self.from_cyr(x)).collect();
        out.sort_by_key(|x| std::cmp::Reverse(self.df(x)));
        out.truncate(2);
        let home = if self.from_cyr(w) { Some(w.to_string()) } else { out.first().cloned() };
        if let Some(h) = home.filter(|h| h.len() >= 5) {
            let mut f: Vec<String> = foreign(&h).into_iter().filter(|x| x != w && !out.contains(x) && self.df(x) >= MIN_DF).collect();
            f.sort_by_key(|x| std::cmp::Reverse(self.df(x)));
            out.extend(f.into_iter().take(2));
        }
        out
    }

    /// Russian words that a word in Latin letters is the transliteration of, the most common first: voyna -> война.
    pub fn cyrillic(&self, w: &str) -> Vec<String> {
        if w.len() < 3 || !w.bytes().all(|b| b.is_ascii_lowercase()) { return vec![]; }
        fn walk(f: &Fst<memmap2::Mmap>, n: Node, rest: &str, cur: &mut String, out: &mut Vec<String>) {
            if rest.is_empty() && n.is_final() { out.push(cur.clone()); }
            for c in 'а'..='я' {
                let mut t = [0u8; 4];
                let l = crate::common::cyr(c).unwrap_or("");
                let Some(rest) = rest.strip_prefix(l) else { continue };
                // letters without a sound of their own do not follow each other
                if l.is_empty() && cur.ends_with(['ь', 'ъ']) { continue; }
                let mut m = n;
                if c.encode_utf8(&mut t).bytes().all(|b| m.find_input(b).map(|i| m = f.node(m.transition(i).addr)).is_some()) {
                    cur.push(c);
                    walk(f, m, rest, cur, out);
                    cur.pop();
                }
            }
        }
        let mut out = vec![];
        walk(self.fst.as_fst(), self.fst.as_fst().root(), w, &mut String::new(), &mut out);
        out.sort_by_key(|x| std::cmp::Reverse(self.df(x)));
        out.truncate(3);
        out
    }

    /// Other forms of a Russian word, the most common first.
    pub fn forms(&self, w: &str) -> Vec<String> {
        if !w.chars().all(|c| ('а'..='я').contains(&c)) || w.chars().count() < 4 { return vec![]; }
        let s = stem_ru(w);
        let max = s.chars().count() + 5;
        let mut v = self.range(s, |k| k != w && k.chars().count() <= max && same_word_ru(k, w));
        v.retain(|x| x.1 >= MIN_DF);
        v.truncate(4);
        v.into_iter().map(|x| x.0).collect()
    }

    /// Words that begin with p, the most common first.
    pub fn complete(&self, p: &str, top: usize) -> Vec<String> {
        let mut v = self.range(p, |k| k != p);
        v.truncate(top);
        v.into_iter().map(|x| x.0).collect()
    }

    fn range(&self, p: &str, keep: impl Fn(&str) -> bool) -> Vec<(String, u64)> {
        let mut v = vec![];
        let mut st = self.fst.range().ge(p).into_stream();
        while let Some((k, x)) = st.next() {
            if !k.starts_with(p.as_bytes()) { break; }
            if let Ok(k) = std::str::from_utf8(k) { if keep(k) { v.push((k.to_string(), df_of(x))); } }
        }
        v.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        v
    }

    /// Words written together: bigbuckbunny -> big buck bunny; None when the word is likelier as it is.
    /// force: also a word that people do write.
    pub fn split(&self, w: &str, force: bool) -> Option<Vec<String>> {
        let c: Vec<(usize, char)> = w.char_indices().collect();
        let n = c.len();
        if !(5..=30).contains(&n) || c.iter().any(|x| x.1.is_numeric()) { return None; }
        let at = |i: usize| if i < n { c[i].0 } else { w.len() };
        let bits = |df: u64| (self.total / (df as f64 + 0.3)).log2();
        // best[i]: (bits, start of the last part, parts) for the first i letters
        let mut best: Vec<Option<(f64, usize, usize)>> = vec![None; n + 1];
        best[0] = Some((0.0, 0, 0));
        for i in 2..=n {
            for j in 0..i - 1 {
                if (j, i) == (0, n) { continue; }
                let Some((b, _, k)) = best[j] else { continue };
                if k >= 4 { continue; }
                let df = self.df(&w[at(j)..at(i)]);
                if df < 200 { continue; }
                // two letters stand together by chance too easily
                let x = b + bits(df) + if i - j == 2 { 9.0 } else if i - j == 3 { 1.5 } else { 0.0 };
                if best[i].is_none_or(|y| x < y.0) { best[i] = Some((x, j, k + 1)); }
            }
        }
        let (x, _, k) = best[n]?;
        // a word nobody writes is anyhow not one; a known one must be rarer than its parts are together
        let own = self.df(w);
        if own < MIN_DF || force { if x > 21.0 * k as f64 { return None; } } else if x > bits(own) + SPLIT_BITS { return None; }
        let (mut i, mut out) = (n, vec![]);
        while i > 0 { let j = best[i].unwrap().1; out.push(w[at(j)..at(i)].to_string()); i = j; }
        out.reverse();
        Some(out)
    }

    /// The query in the other keyboard layout, if only that makes words of it.
    pub fn layout(&self, q: &str) -> Option<String> {
        if q.chars().any(crate::common::is_quote) { return None; }
        let o = other_layout(q);
        let long = |s: &str| -> Vec<String> { words(&norm(s)).into_iter().filter(|w| w.chars().count() >= 3 && !w.chars().all(|c| c.is_numeric())).collect() };
        let (a, b) = (long(q), long(&o));
        if b.is_empty() || o == q { return None; }
        let bits = |v: &[String]| if v.is_empty() { 0.0 } else { v.iter().map(|w| (self.df(w) as f64 + 1.0).log2()).sum::<f64>() / v.len() as f64 };
        if b.iter().any(|w| self.df(w) < MIN_DF) { return None; }
        // short words are words in both layouts by chance
        let n = b.iter().map(|w| w.chars().count()).max().unwrap();
        (bits(&b) - bits(&a) >= if n >= 5 { 3.3 } else { 6.6 }).then_some(o)
    }
}

const TYPO_COST: f64 = 7.0;
const JW: f64 = 20.0;
const SPLIT_BITS: f64 = 4.0;

/// A word's own transliteration, if it has one: what the index keeps next to it.
pub fn index_translit(w: &str) -> Option<String> { if is_cyr(w) { translit(w) } else { None } }

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    pub(crate) fn dict(v: &[(&str, u64)]) -> Words {
        static N: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let mut m = std::collections::BTreeMap::new();
        for (w, n) in v {
            let x = ((*n as f64).log2() * 4.0).round() as u64;
            *m.entry(w.to_string()).or_insert(0) |= 2 * x;
            if let Some(t) = index_translit(w) { let e = m.entry(t).or_insert(0); *e = (*e).max(2 * x) | 1; }
        }
        let mut b = fst::MapBuilder::memory();
        for (k, x) in m { b.insert(k, x).unwrap(); }
        let p = std::env::temp_dir().join(format!("bdx-words-{}-{}", std::process::id(), N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)));
        std::fs::write(&p, b.into_inner().unwrap()).unwrap();
        let w = Words::open(&p).unwrap();
        let _ = std::fs::remove_file(&p);
        w
    }

    #[test]
    fn corrections() {
        let d = dict(&[("debian", 90000), ("ubuntu", 80000), ("big", 900000), ("buck", 40000), ("bunny", 70000), ("pokemon", 90000), ("pokémon", 30000), ("война", 50000), ("войны", 30000),
            ("мир", 90000), ("мира", 40000), ("мария", 9000), ("привет", 9000), ("something", 90000), ("some", 900000), ("thing", 90000), ("strasse", 900), ("straße", 900)]);
        assert_eq!(d.typos("debina", 3)[0], ("debian".into(), 1));
        assert_eq!(d.typos("ubunut", 3)[0].0, "ubuntu");
        assert!(d.typos("s01e05", 3).is_empty() && d.typos("big", 3).is_empty() && d.typos("debian", 3).is_empty());
        assert_eq!(d.split("buckbunny", false).unwrap(), ["buck", "bunny"]);
        assert_eq!(d.split("bigbuckbunny", false).unwrap(), ["big", "buck", "bunny"]);
        assert_eq!(d.split("something", false), None);
        assert_eq!(d.spellings("pokemon"), ["pokémon"]);
        assert_eq!(d.spellings("pokémon"), ["pokemon"]);
        assert_eq!(d.spellings("strasse"), ["straße"]);
        for w in ["voina", "vojna"] { assert_eq!(d.translits(w, 4), ["voyna"], "{w}"); }
        assert_eq!(d.translits("maria", 4), ["mariya"]);
        assert_eq!(d.forms("войны"), ["война"]);
        assert_eq!(d.forms("мира"), ["мир"]);
        assert_eq!(d.layout("вуишфт").as_deref(), Some("debian"));
        assert_eq!(d.layout("ghbdtn").as_deref(), Some("привет"));
        for q in ["debian", "привет мир", "\"ghbdtn\"", "ghbdtn xqzkw"] { assert_eq!(d.layout(q), None, "{q}"); }
        assert_eq!(d.complete("poke", 5), ["pokemon"]);
    }

    #[test]
    fn similar() {
        let s = |a: &str, b: &str| jaro_winkler(&a.chars().collect::<Vec<_>>(), &b.chars().collect::<Vec<_>>());
        assert!((s("martha", "marhta") - 0.961).abs() < 1e-3 && (s("dixon", "dicksonx") - 0.813).abs() < 1e-3);
        assert_eq!(han_variants("东京"), ["東京"]);
        assert_eq!(han_variants("東京"), ["东京"]);
        assert_eq!(fold_latin("žluťoučký й"), "zlutoucky й");
    }
}
