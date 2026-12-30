//! Other ways to write a query: transliteration, the wrong keyboard layout, typos.
use crate::search::{Query, Term};
use crate::text;
use anyhow::Result;

const EN: &str = "qwertyuiop[]asdfghjkl;'zxcvbnm,.`QWERTYUIOP{}ASDFGHJKL:\"ZXCVBNM<>~";
const RU: &str = "йцукенгшщзхъфывапролджэячсмитьбюёЙЦУКЕНГШЩЗХЪФЫВАПРОЛДЖЭЯЧСМИТЬБЮЁ";
/// Below this many rows other ways to write the query are tried.
pub const FEW: usize = 20;
/// A word so much commoner one letter away is likely what was meant.
const FAR: u32 = 100;
const FIXES: usize = 3;

/// A word of the index near the one asked for: how many groups have it, how many letters differ (0: the word itself).
pub type Near = (String, u32, usize);

/// The text as the same keys give it in the other layout (English <-> Russian).
pub fn other_layout(s: &str) -> String {
    let ru = s.chars().filter(|c| RU.contains(*c)).count() > s.chars().filter(|c| c.is_ascii_alphabetic()).count();
    let (a, b) = if ru { (RU, EN) } else { (EN, RU) };
    let turn = |s: &str| -> String { s.chars().map(|c| a.chars().position(|x| x == c).and_then(|i| b.chars().nth(i)).unwrap_or(c)).collect() };
    s.split(' ').map(|w| if plain(w) { turn(w) } else { w.to_string() }).collect::<Vec<_>>().join(" ")
}

/// A Latin word as it is likeliest written in Cyrillic; the index says whether there is such a word.
pub fn cyrillic(w: &str) -> Option<String> {
    if w.len() < 4 || !w.bytes().all(|b| b.is_ascii_lowercase()) { return None; }
    const T: [(&str, &str); 38] = [("shch", "щ"), ("sch", "щ"), ("zh", "ж"), ("kh", "х"), ("ch", "ч"), ("sh", "ш"), ("ts", "ц"), ("yu", "ю"), ("ju", "ю"), ("ya", "я"), ("ja", "я"), ("yo", "ё"),
        ("iy", "ий"), ("yy", "ый"), ("a", "а"), ("b", "б"), ("c", "ц"), ("d", "д"), ("e", "е"), ("f", "ф"), ("g", "г"), ("h", "х"), ("i", "и"), ("j", "й"), ("k", "к"), ("l", "л"), ("m", "м"), ("n", "н"), ("o", "о"),
        ("p", "п"), ("r", "р"), ("s", "с"), ("t", "т"), ("u", "у"), ("v", "в"), ("w", "в"), ("y", "ы"), ("z", "з")];
    let (mut o, mut s) = (String::new(), w);
    while !s.is_empty() {
        let (a, b) = T.iter().find(|t| s.starts_with(t.0))?;
        // y after a vowel is й
        o.push_str(if *a == "y" && o.ends_with(['а', 'е', 'и', 'о', 'у', 'ы', 'э', 'ю', 'я']) { "й" } else { b });
        s = &s[a.len()..];
    }
    Some(text::words(&o).into_iter().next().unwrap_or(o))
}

fn plain(w: &str) -> bool { !w.starts_with("kind:") && !w.starts_with("size:") }
fn long(w: &str) -> bool { plain(w) && w.chars().count() >= 4 && !w.chars().all(|c| c.is_numeric()) }

/// The first question: the words as typed, Cyrillic ones in Latin letters too.
pub fn written(text: &str) -> Query {
    let mut q = Query::parse(text);
    let held: Vec<String> = q.phrases.iter().flatten().map(|w| text::key(w).to_string()).collect();
    for t in &mut q.terms {
        if held.contains(&t.any[0]) || !plain(&t.any[0]) { continue; }
        if let Some(l) = text::translit(&t.any[0]) { t.any.push(l); }
    }
    q
}

/// The same with single digits kept: "rocky 4" asks for "rocky_4" or "rocky4". None when there is nothing to keep.
pub fn numbered(text: &str) -> Option<Query> {
    let mut q = written(text);
    // what is not a word of a name parts its neighbours
    let kept: String = text.split(['"', '“', '”', '„', '«', '»']).flat_map(|s| s.split_whitespace().map(|w| if plain(w) && !w.starts_with('-') { w } else { "/" }).chain(["/"])).collect::<Vec<_>>().join(" ");
    let mut some = false;
    for p in text::pairs(&kept) {
        let (w, d) = p.split_once('_').expect("a pair");
        let any: Vec<String> = std::iter::once(w.to_string()).chain(text::translit(w)).flat_map(|w| [format!("{w}_{d}"), format!("{w}{d}")]).collect();
        q.terms.retain(|t| t.any[0] != w);
        if !q.terms.iter().any(|t| t.any == any) { q.terms.push(Term { any }); }
        some = true;
    }
    some.then_some(q)
}

/// Words that the index has to be asked about before second().
pub fn doubts(text: &str) -> Vec<String> {
    let mut v = vec![];
    let mut add = |w: String| if long(&w) && !v.contains(&w) { v.push(w) };
    for t in Query::parse(text).terms { if let Some(c) = cyrillic(&t.any[0]) { add(c); } add(t.any[0].clone()); }
    if !text.contains(['"', '“', '”', '„', '«', '»']) { for t in Query::parse(&other_layout(text)).terms { add(t.any[0].clone()); } }
    v
}

/// The second question, when the first found little: what else could be meant, and that in words. near: for each of doubts().
pub fn second(text: &str, doubts: &[String], near: &[Vec<Near>]) -> Option<(Query, String)> {
    let get = |w: &str| doubts.iter().position(|d| d == w).and_then(|i| near.get(i)).map_or(&[][..], |v| &v[..]);
    let own = |w: &str| get(w).iter().find(|n| n.2 == 0).map_or(0, |n| n.1);
    // the other layout: all its long words exist, and of the typed ones none
    let o = other_layout(text);
    let (a, b): (Vec<Term>, Vec<Term>) = (Query::parse(text).terms, Query::parse(&o).terms);
    let l: Vec<&str> = b.iter().map(|t| t.any[0].as_str()).filter(|w| long(w)).collect();
    if !l.is_empty() && l.iter().all(|w| own(w) > 0) && a.iter().all(|t| !long(&t.any[0]) || own(&t.any[0]) == 0) && doubts.iter().any(|d| l.contains(&d.as_str())) { return Some((written(&o), o)); }
    let mut q = written(text);
    let held: Vec<String> = q.phrases.iter().flatten().map(|w| text::key(w).to_string()).collect();
    let mut said = vec![];
    for t in &mut q.terms {
        let w = t.any[0].clone();
        if !long(&w) || held.contains(&w) { continue; }
        let n = own(&w);
        let mut add: Vec<String> = cyrillic(&w).filter(|c| own(c) > 0).into_iter().collect();
        let mut fix: Vec<&Near> = get(&w).iter().filter(|x| x.2 > 0 && (n == 0 || x.2 == 1 && x.1 / FAR >= n)).collect();
        fix.sort_by_key(|x| (x.2, std::cmp::Reverse(x.1)));
        add.extend(fix.into_iter().take(if n == 0 { FIXES } else { 1 }).map(|x| x.0.clone()));
        add.retain(|x| !t.any.contains(x));
        if let Some(x) = add.first() { said.push(x.clone()); }
        t.any.extend(add);
    }
    (!said.is_empty()).then(|| (q, said.join(" ")))
}

/// What was typed and the index does not know as such: single letters and digits, words that were given a second spelling.
fn typed(text: &str) -> Vec<String> {
    let q = Query::parse(text);
    if !q.phrases.is_empty() || text.contains(':') { return vec![]; }
    let kept: String = text.split_whitespace().filter(|w| !w.starts_with('-')).collect::<Vec<_>>().join(" ");
    let all = text::words_of(&kept, 1);
    if all.iter().all(|w| w.chars().count() > 1 && text::translit(w).is_none()) { return vec![]; }
    all
}

/// How many rows to ask for so that enough good ones are among them.
pub fn wider(text: &str, limit: usize) -> usize { if typed(text).is_empty() { limit } else { limit.max(100) } }

/// Rows with everything that was typed go first, a part number too: "brat 2" is not just any "brat".
pub fn order(text: &str, hits: &mut [crate::search::Hit]) {
    let all = typed(text);
    if all.is_empty() { return; }
    hits.sort_by_cached_key(|h| {
        let name = text::words_of(&h.name, 1);
        let lacks = |ws: &[String]| all.iter().filter(|w| !ws.contains(w)).count();
        // a file deep in a collection may have it all by chance, so the name of the torrent is asked first
        let in_name = lacks(&name);
        if in_name == 0 { return (0, 0); }
        let best = h.files.iter().take(8).map(|f| { let mut v = name.clone(); v.extend(text::words_of(f.path.rsplit('/').next().unwrap_or(""), 1)); lacks(&v) }).min().unwrap_or(in_name);
        (best, 1)
    });
}

/// All questions one after the other; ask and near go to whatever index there is, join puts the second answer after the first.
/// pairs: the index has them; an old one would have to look through all records of the word.
pub fn both<F>(text: &str, limit: usize, pairs: bool, mut ask: impl FnMut(&Query) -> Result<F>, rows: impl Fn(&F) -> usize, join: impl Fn(F, F) -> F, near: impl FnOnce(&[&str]) -> Result<Vec<Vec<Near>>>) -> Result<(F, Option<(F, String)>)> {
    let mut first = None;
    if let Some(q) = numbered(text).filter(|_| pairs) {
        let f = ask(&q)?;
        if rows(&f) >= FEW.min(limit) { return Ok((f, None)); }
        first = Some(f);
    }
    let one = ask(&written(text))?;
    let one = match first { Some(f) => join(f, one), None => one };
    if rows(&one) >= FEW.min(limit) { return Ok((one, None)); }
    let d = doubts(text);
    if d.is_empty() { return Ok((one, None)); }
    let n = near(&d.iter().map(|w| w.as_str()).collect::<Vec<_>>())?;
    let Some((q, said)) = second(text, &d, &n) else { return Ok((one, None)) };
    let two = ask(&q)?;
    Ok((one, Some((two, said))))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn try_with(text: &str, have: &[(&str, u32)]) -> Option<(Vec<Vec<String>>, String)> {
        let d = doubts(text);
        let near: Vec<Vec<Near>> = d.iter().map(|w| have.iter().filter_map(|(h, n)| { let k = text::osa_str(w, h, 2); (k <= if w.chars().count() >= 8 { 2 } else { 1 }).then(|| (h.to_string(), *n, k)) }).collect()).collect();
        second(text, &d, &near).map(|(q, s)| (q.terms.into_iter().map(|t| t.any).collect(), s))
    }

    #[test]
    fn ways() {
        let have = [("война", 5000), ("interstellar", 9000), ("ubuntu", 700), ("брат", 800), ("ghbdtn", 0), ("chernobyl", 4000), ("чернобыль", 3000)];
        assert_eq!(written("Брат 2").terms[0].any, ["брат", "brat"]);
        let n = |t: &str| numbered(t).map(|q| q.terms.into_iter().map(|t| t.any.join("|")).collect::<Vec<_>>());
        assert_eq!(n("Rocky 4 1080p").unwrap(), ["1080p", "rocky_4|rocky4"]);
        assert_eq!(n("брат 2").unwrap(), ["брат_2|брат2|brat_2|brat2"]);
        assert_eq!((n("rocky -4"), n("rocky kind:video 4"), n("rocky 12"), n("4")), (None, None, None, None));
        assert_eq!(try_with("ds,jq djqyf", &[("война", 5), ("выбой", 7)]).unwrap().1, "выбой война");
        assert_eq!(try_with("штеуку", &have), None);
        assert_eq!(other_layout("ds,jq kind:video"), "выбой kind:video");
        assert_eq!(try_with("гигтег 2004", &have).unwrap().1, "ubuntu 2004");
        assert_eq!(try_with("interstelar 1080p", &have).unwrap(), (vec![vec!["interstelar".into(), "interstellar".into()], vec!["1080p".into()]], "interstellar".into()));
        assert_eq!(try_with("voyna", &have).unwrap().1, "война");
        assert_eq!(try_with("interstellar", &have), None);
        assert_eq!(try_with("\"interstelar one\"", &have), None);
        assert_eq!(cyrillic("shchuka").unwrap(), "щука");
        let h = |n: &str| crate::search::Hit { ih: [0; 20], tid: 0, name: n.into(), plen: 0, size: 0, time: 0, total: 1, peers: 1, files: vec![] };
        let mut v = [h("Brat MegaPack 1080p"), h("Брат (1997) 1080p"), h("Брат 2 (2000) 1080p"), h("Brat 2 1080p")];
        order("брат 2 1080p", &mut v);
        assert_eq!(v.iter().map(|h| h.name.as_str()).collect::<Vec<_>>(), ["Брат 2 (2000) 1080p", "Брат (1997) 1080p", "Brat 2 1080p", "Brat MegaPack 1080p"]);
    }
}
