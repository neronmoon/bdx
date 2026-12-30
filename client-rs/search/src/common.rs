//! Words of queries and names as the dictionary has them, and what a query says.
//!
//! Lengths, slices and edits count code points, not bytes.

pub use bdx_index::text::is_alnum;

pub fn norm(s: &str) -> String {
    s.to_lowercase().replace('ё', "е")
}

fn is_cyr_lower(c: char) -> bool {
    ('а'..='я').contains(&c)
}

pub(crate) fn cyr(c: char) -> Option<&'static str> {
    const T: [&str; 32] = [
        "a", "b", "v", "g", "d", "e", "zh", "z", "i", "y", "k", "l", "m", "n", "o", "p", "r", "s", "t", "u", "f",
        "h", "ts", "ch", "sh", "sch", "", "y", "", "e", "yu", "ya",
    ];
    if is_cyr_lower(c) {
        Some(T[(c as u32 - 'а' as u32) as usize])
    } else {
        None
    }
}

/// Latin transliteration of a word with cyrillic letters, if it differs and has 2+ characters.
pub fn translit(w: &str) -> Option<String> {
    if !w.chars().any(is_cyr_lower) {
        return None;
    }
    let mut t = String::new();
    for c in w.chars() {
        match cyr(c) {
            Some(s) => t.push_str(s),
            None => t.push(c),
        }
    }
    if t.chars().count() >= 2 && t != w {
        Some(t)
    } else {
        None
    }
}

fn is_cjk(c: char) -> bool {
    matches!(c as u32, 0x3040..=0x30ff | 0x3400..=0x4dbf | 0x4e00..=0x9fff | 0xac00..=0xd7af | 0xf900..=0xfaff)
}

/// Words of a string; CJK runs (written without spaces) become overlapping character bigrams.
pub fn words(s: &str) -> Vec<String> { words_of(s, 2) }

/// min: 1 keeps single letters and digits, which the index does not have.
pub(crate) fn words_of(s: &str, min: usize) -> Vec<String> {
    let n = norm(s);
    let mut out = Vec::new();
    let mut cur: Vec<char> = Vec::new();
    let flush = |w: &mut Vec<char>, out: &mut Vec<String>| {
        if !w.is_empty() {
            split_word(w, min, out);
            w.clear();
        }
    };
    for c in n.chars() {
        if is_alnum(c) {
            cur.push(c);
        } else {
            flush(&mut cur, &mut out);
        }
    }
    flush(&mut cur, &mut out);
    out
}

/// A parsed query. Words in quotes are a phrase: they must stand next to each other, in this order, spelled as given.
#[derive(Clone, Debug, Default)]
pub struct Query {
    /// Distinct words in the order given, and whether each is quoted.
    pub words: Vec<(String, bool)>,
    /// The same with single letters and digits, which are not in the index.
    pub all: Vec<(String, bool)>,
    pub phrases: Vec<Vec<String>>,
    /// Index in `words` of the word typed last, and whether it ends the last phrase.
    pub last: usize,
    pub last_quoted: bool,
    /// The query ends with '*': its last word is a prefix.
    pub star: bool,
}

/// s01, s12, s2026 (a season by the year)
pub fn is_season(w: &str) -> bool {
    w.strip_prefix('s').is_some_and(|n| matches!(n.len(), 2 | 4) && n.bytes().all(|b| b.is_ascii_digit()))
}

/// "season 1", "сезон 1", "1 сезон", "s1" -> the same query with s01; None if there is no such thing outside quotes.
pub fn with_season(q: &str) -> Option<String> {
    let ws: Vec<&str> = q.split_whitespace().collect();
    let num = |w: &str| w.trim_end_matches(',').parse::<u32>().ok().filter(|n| (1..100).contains(n) && !w.starts_with('+'));
    let word = |w: &str| matches!(norm(w).as_str(), "season" | "сезон");
    let mut quoted = false;
    for i in 0..ws.len() {
        let here = quoted || ws[i].contains(is_quote);
        if ws[i].chars().filter(|&c| is_quote(c)).count() % 2 == 1 { quoted = !quoted; }
        if here { continue; }
        let two = |a: usize, b: usize| if word(ws[a]) { num(ws[b]) } else { None };
        let (n, len) = if let Some(n) = ws[i].strip_prefix(['s', 'S']).filter(|x| x.len() == 1).and_then(num) { (n, 1) }
            else if i + 1 < ws.len() { match two(i, i + 1).or_else(|| two(i + 1, i)) { Some(n) => (n, 2), None => continue } }
            else { continue };
        let s = format!("s{n:02}");
        return Some(ws[..i].iter().copied().chain([s.as_str()]).chain(ws[i + len..].iter().copied()).collect::<Vec<_>>().join(" "));
    }
    None
}

pub fn is_quote(c: char) -> bool {
    matches!(c, '"' | '“' | '”' | '„' | '«' | '»')
}

impl Query {
    pub fn parse(q: &str) -> Query {
        let mut o = Query { star: q.trim_end_matches(|c: char| is_quote(c) || c.is_whitespace()).ends_with('*'), ..Default::default() };
        let (mut cur, mut quoted, mut prev) = (String::new(), false, ' ');
        for c in q.chars() {
            // a quote right after a letter or digit opens nothing: 12" vinyl
            if is_quote(c) && (quoted || !is_alnum(prev)) {
                o.add(&cur, quoted);
                cur.clear();
                quoted = !quoted;
            } else {
                cur.push(c);
            }
            prev = c;
        }
        o.add(&cur, quoted);
        o
    }

    fn add(&mut self, s: &str, quoted: bool) {
        let ws = words(s);
        for w in words_of(s, 1) {
            match self.all.iter_mut().find(|x| x.0 == w) {
                Some(x) => x.1 |= quoted,
                None => self.all.push((w, quoted)),
            }
        }
        for w in &ws {
            self.last_quoted = quoted;
            match self.words.iter().position(|(x, _)| x == w) {
                Some(i) => {
                    self.words[i].1 |= quoted;
                    self.last = i;
                }
                None => {
                    self.last = self.words.len();
                    self.words.push((w.clone(), quoted));
                }
            }
        }
        if quoted && !ws.is_empty() {
            self.phrases.push(ws);
        }
    }

    /// Every phrase stands in the file name or in the torrent name; with `prefix` the word typed last may go on.
    pub fn phrases_in(&self, fname: &str, tname: &str, prefix: bool) -> bool {
        if self.phrases.is_empty() {
            return true;
        }
        let texts = [words(fname), words(tname)];
        self.phrases.iter().enumerate().all(|(n, p)| {
            let open = prefix && self.last_quoted && n == self.phrases.len() - 1;
            let same = |i: usize, w: &String| if open && i == p.len() - 1 { w.starts_with(p[i].as_str()) } else { *w == p[i] };
            texts.iter().any(|t| t.windows(p.len()).any(|s| s.iter().enumerate().all(|(i, w)| same(i, w))))
        })
    }
}

#[cfg(test)]
mod query_tests {
    use super::Query;

    #[test]
    fn seasons() {
        use super::{is_season, with_season};
        assert!(is_season("s01") && is_season("s2026") && !is_season("s1") && !is_season("s01e01") && !is_season("sun"));
        for (q, want) in [("dark season 2 1080p", Some("dark s02 1080p")), ("тьма 1 сезон", Some("тьма s01")), ("Тьма Сезон 10", Some("Тьма s10")), ("dark S3", Some("dark s03")),
            ("dark s01", None), ("season of the witch", None), ("season", None), ("\"dark season 1\"", None), ("s 1", None)] {
            assert_eq!(with_season(q).as_deref(), want, "{q}");
        }
    }
    #[test]
    fn quotes() {
        let q = Query::parse("bluray \"Harry Potter and the Philo\"");
        assert_eq!(q.words[0], ("bluray".to_string(), false));
        assert!(q.words[1..].iter().all(|w| w.1) && q.last_quoted && !q.star);
        let f = "Harry.Potter.and.the.Philosophers.Stone.mkv";
        assert!(q.phrases_in(f, "", true) && !q.phrases_in(f, "", false));
        assert!(!q.phrases_in("Potter Harry and the Philosophers Stone", "", true));
        assert!(!q.phrases_in("Harry Potter", "and the Philosophers Stone", true));
        assert!(Query::parse("«гарри поттер»").phrases_in("x", "Гарри Поттер 1", false));
        assert!(Query::parse("12\" vinyl").phrases.is_empty());
        assert!(Query::parse("\"harry pot*\"").star && Query::parse("harry pot*").star);
        assert_eq!(Query::parse("\"harry potter").phrases.len(), 1);
    }
}

fn split_word(w: &[char], min: usize, out: &mut Vec<String>) {
    if !w.iter().any(|&c| is_cjk(c)) {
        if w.len() >= min {
            out.push(w.iter().collect());
        }
        return;
    }
    let mut pos = 0;
    let mut i = 0;
    while i < w.len() {
        if !is_cjk(w[i]) {
            i += 1;
            continue;
        }
        let start = i;
        while i < w.len() && is_cjk(w[i]) {
            i += 1;
        }
        if start - pos >= 2 {
            out.push(w[pos..start].iter().collect());
        }
        let r = &w[start..i];
        if r.len() <= 2 {
            out.push(r.iter().collect());
        } else {
            for j in 0..r.len() - 1 {
                out.push(r[j..j + 2].iter().collect());
            }
        }
        pos = i;
    }
    if w.len() - pos >= 2 {
        out.push(w[pos..].iter().collect());
    }
}

/// Optimal-string-alignment (Damerau) distance, cut off above maxd.
pub fn osa(a: &[char], b: &[char], maxd: usize) -> usize {
    if a.len().abs_diff(b.len()) > maxd {
        return maxd + 1;
    }
    let mut prev2: Vec<usize> = Vec::new();
    let mut prev: Vec<usize> = (0..=b.len()).collect();
    for i in 1..=a.len() {
        let mut cur = vec![0usize; b.len() + 1];
        cur[0] = i;
        let mut best = i;
        for j in 1..=b.len() {
            let mut v = (prev[j] + 1).min(cur[j - 1] + 1).min(prev[j - 1] + (a[i - 1] != b[j - 1]) as usize);
            if i > 1 && j > 1 && a[i - 1] == b[j - 2] && a[i - 2] == b[j - 1] {
                v = v.min(prev2[j - 2] + 1);
            }
            cur[j] = v;
            best = best.min(v);
        }
        if best > maxd {
            return maxd + 1;
        }
        prev2 = std::mem::replace(&mut prev, cur);
    }
    prev[b.len()]
}

pub fn osa_str(a: &str, b: &str, maxd: usize) -> usize {
    let a: Vec<char> = a.chars().collect();
    let b: Vec<char> = b.chars().collect();
    osa(&a, &b, maxd)
}

/// A file as a search places it: its own name, and the torrent's with the folder it lies in.
#[derive(Clone, Debug)]
pub struct Rec { pub score: u64, pub size: u64, pub fname: String, pub tname: String }

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn basics() {
        assert_eq!(words("Pink Floyd - The_Wall (1979) [FLAC]"), ["pink", "floyd", "the", "wall", "1979", "flac"]);
        assert_eq!(translit("кино").as_deref(), Some("kino"));
        assert_eq!(words("東京事変abc"), ["東京", "京事", "事変", "abc"]);
        assert_eq!(osa_str("zepelin", "zeppelin", 2), 1);
        assert_eq!(osa_str("ab", "ba", 2), 1);
    }
}
