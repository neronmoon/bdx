//! A card to begin with, out of one number or link: Wikidata knows the other numbers of the same work, its year, authors and names.
use anyhow::{bail, ensure, Context, Result};
use bdx_index::bencode::B;
use serde_json::Value;
use std::collections::BTreeMap;
use std::time::Duration;

/// Catalogue, property of Wikidata, kind of a work that has it.
const IDS: [(&str, &str, &str); 26] = [("imdb", "P345", ""), ("tmdb-movie", "P4947", "movie"), ("tmdb-tv", "P4983", "series"), ("tvdb", "P4835", "series"), ("tvdb-movie", "P12196", "movie"), ("kinopoisk", "P2603", ""),
    ("mal", "P4086", ""), ("anidb", "P5646", ""), ("anilist", "P8729", ""), ("mb-group", "P436", "music"), ("mb-release", "P5813", "music"), ("mb-artist", "P434", ""), ("discogs-master", "P1954", "music"), ("isrc", "P1243", "music"),
    ("isbn", "P212", "book"), ("openlibrary", "P648", "book"), ("goodreads", "P8383", "book"), ("asin", "P5749", ""), ("steam", "P1733", "game"), ("gog", "P2725", "game"), ("igdb", "P5794", "game"),
    ("winget", "", "app"), ("flathub", "", "app"), ("android", "", "app"), ("shikimori", "", ""), ("barcode", "", "")];

/// Pages of catalogues: what stands before the number.
const PAGES: [(&str, &str); 24] = [("imdb.com/title/", "imdb"), ("themoviedb.org/movie/", "tmdb-movie"), ("themoviedb.org/tv/", "tmdb-tv"), ("kinopoisk.ru/film/", "kinopoisk"), ("kinopoisk.ru/series/", "kinopoisk"), ("myanimelist.net/anime/", "mal"),
    ("anidb.net/anime/", "anidb"), ("anilist.co/anime/", "anilist"), ("shikimori.one/animes/", "shikimori"), ("musicbrainz.org/release-group/", "mb-group"), ("musicbrainz.org/release/", "mb-release"), ("musicbrainz.org/artist/", "mb-artist"), ("discogs.com/master/", "discogs-master"),
    ("openlibrary.org/works/", "openlibrary"), ("openlibrary.org/books/", "openlibrary"), ("goodreads.com/work/editions/", "goodreads"), ("store.steampowered.com/app/", "steam"), ("play.google.com/store/apps/details?id=", "android"), ("flathub.org/apps/", "flathub"),
    ("wikidata.org/wiki/", "wikidata"), ("wikidata.org/entity/", "wikidata"), ("m.imdb.com/title/", "imdb"), ("thetvdb.com/?tab=series&id=", "tvdb"), ("anidb.net/a", "anidb")];

/// ISBN-13 with or without dashes, from an ISBN-10 too; None: a digit is wrong.
fn isbn(s: &str) -> Option<String> {
    let d: Vec<u8> = s.bytes().filter(|c| !matches!(c, b'-' | b' ')).collect();
    let n = |c: u8| match c { b'0'..=b'9' => Some((c - b'0') as u32), _ => None };
    let end = |d: &[u8]| -> Option<u32> { Some((10 - d.iter().enumerate().map(|(i, c)| n(*c).map(|x| x * if i % 2 == 0 { 1 } else { 3 })).sum::<Option<u32>>()? % 10) % 10) };
    match d.len() {
        13 if d.starts_with(b"97") && end(&d[..12])? == n(d[12])? => String::from_utf8(d).ok(),
        10 => {
            let sum: u32 = d.iter().enumerate().map(|(i, c)| if i == 9 && matches!(c, b'X' | b'x') { Some(10) } else { n(*c).map(|x| x * (10 - i as u32)) }).sum::<Option<u32>>()?;
            if sum % 11 != 0 { return None; }
            let mut o = [b"978", &d[..9]].concat();
            o.push(b'0' + end(&o)? as u8);
            String::from_utf8(o).ok()
        }
        _ => None,
    }
}

/// A link, "catalogue:number", or a number that cannot be mistaken for another.
pub fn number(s: &str) -> Result<(String, String)> {
    let s = s.trim();
    let bare = s.trim_start_matches("https://").trim_start_matches("http://").trim_start_matches("www.");
    for (page, cat) in PAGES {
        let Some(r) = bare.strip_prefix(page) else { continue };
        let r = r.split(['/', '?', '&', '#']).next().unwrap_or("");
        // 603-the-matrix, z5114-fullmetal: the number is in front
        let r = if matches!(cat, "tmdb-movie" | "tmdb-tv" | "discogs-master" | "shikimori" | "mal" | "anilist") { let r = r.trim_start_matches(|c: char| c.is_ascii_lowercase()); r.split('-').next().unwrap_or(r) } else { r };
        ensure!(!r.is_empty() && r.len() <= 100, "no number in this link");
        return Ok((cat.into(), r.into()));
    }
    ensure!(!s.contains("://"), "this site is not known");
    if let Some(n) = isbn(s) { return Ok(("isbn".into(), n)); }
    if s.strip_prefix("tt").is_some_and(|n| (7..=9).contains(&n.len()) && n.bytes().all(|c| c.is_ascii_digit())) { return Ok(("imdb".into(), s.into())); }
    if s.strip_prefix('Q').is_some_and(|n| !n.is_empty() && n.bytes().all(|c| c.is_ascii_digit())) { return Ok(("wikidata".into(), s.into())); }
    let Some((c, n)) = s.split_once(':') else { bail!("a link, or catalogue:number") };
    let (c, n) = (c.trim().to_lowercase(), n.trim());
    ensure!(!n.is_empty() && n.len() <= 100 && !c.is_empty() && c.len() <= 40, "a link, or catalogue:number");
    Ok((c.clone(), if c == "isbn" { isbn(n).context("a wrong digit in the ISBN")? } else { n.into() }))
}

async fn ask(http: &reqwest::Client, q: &[(&str, &str)]) -> Result<Value> {
    // the tests have their own
    let base = std::env::var("BDX_WIKIDATA").unwrap_or("https://www.wikidata.org/w/api.php".into());
    let r = http.get(base).query(&[("format", "json")]).query(q).send().await?.error_for_status()?;
    ensure!(r.content_length().is_none_or(|n| n < 32 << 20), "too long an answer");
    Ok(serde_json::from_slice(&r.bytes().await?)?)
}

/// Values of a property, the preferred ones first; those marked as wrong are left out.
fn values<'a>(e: &'a Value, p: &str) -> Vec<&'a Value> {
    let mut v: Vec<&Value> = e["claims"][p].as_array().into_iter().flatten().filter(|c| c["rank"] != "deprecated" && !c["mainsnak"]["datavalue"].is_null()).collect();
    v.sort_by_key(|c| c["rank"] != "preferred");
    v.into_iter().map(|c| &c["mainsnak"]["datavalue"]["value"]).collect()
}

fn label(e: &Value, lang: &str) -> Option<String> { [lang, "en", "mul"].iter().find_map(|l| e["labels"][l]["value"].as_str()).map(String::from) }

/// Fields of the work that has this number. Only the number leaves the computer.
pub async fn draft(way: &bdx_net::way::Way, from: &str, lang: &str) -> Result<B> {
    let (cat, no) = number(from)?;
    ensure!((2..=8).contains(&lang.len()) && lang.bytes().all(|c| c.is_ascii_lowercase() || c == b'-'), "a bad lang");
    let mut ids = B::dict([(&cat[..], B::str(&no))]);
    let alone = |ids: B| B::dict([("ids", ids)]);
    let http = bdx_cdn::client(way)?.user_agent("bdx").connect_timeout(Duration::from_secs(5)).timeout(Duration::from_secs(15)).build()?;
    let q = if cat == "wikidata" { no.clone() } else {
        let Some(p) = IDS.iter().find(|i| i.0 == cat && !i.1.is_empty()).map(|i| i.1) else { return Ok(alone(ids)) };
        // ISBN is written with dashes there, and nobody knows where they stand
        let r = ask(&http, &[("action", "query"), ("list", "search"), ("srlimit", "2"), ("srsearch", &if cat == "isbn" { format!("\"{no}\"") } else { format!("haswbstatement:{p}={no}") })]).await?;
        match r["query"]["search"][0]["title"].as_str() { Some(t) => t.to_string(), None => return Ok(alone(ids)) }
    };
    let langs = format!("{lang}|en|mul");
    let r = ask(&http, &[("action", "wbgetentities"), ("props", "labels|claims"), ("languages", &langs), ("ids", &q)]).await?;
    let e = &r["entities"][&q];
    ensure!(e["claims"].is_object(), "Wikidata has no such page");
    ids.set("wikidata", B::str(&q));
    let mut b = B::dict([]);
    let mut kinds: BTreeMap<&str, usize> = BTreeMap::new();
    for (c, p, kind) in IDS {
        if p.is_empty() { continue; }
        let Some(v) = values(e, p).first().and_then(|v| v.as_str()) else { continue };
        if ids.get(c).is_none() { ids.set(c, B::str(if c == "isbn" { isbn(v).unwrap_or(v.into()) } else { v.into() })); }
        if !kind.is_empty() { *kinds.entry(kind).or_default() += 1; }
    }
    if let Some(k) = kinds.iter().max_by_key(|k| k.1) { b.set("kind", B::str(k.0)); }
    b.set("ids", ids);
    if let Some(t) = label(e, lang) { b.set("title", B::str(&t)); if let Some(o) = values(e, "P1476").first().and_then(|v| v["text"].as_str()).filter(|o| *o != t) { b.set("title_orig", B::str(o)); } }
    // the first time it was shown or printed
    if let Some(y) = ["P577", "P580", "P571"].iter().find_map(|p| values(e, p).iter().filter_map(|v| v["time"].as_str()?.get(1..5)?.parse::<i64>().ok()).min()) { b.set("year", B::Int(y)); }
    if let Some(n) = values(e, "P1113").first().and_then(|v| v["amount"].as_str()?.trim_start_matches('+').parse().ok()) { b.set("episodes_total", B::Int(n)); }
    // these are pages too: their names are asked for together
    let lists = [("director", "P57", 5), ("cast", "P161", 10), ("author", "P50", 5), ("artist", "P175", 5), ("developer", "P178", 5), ("genre", "P136", 6), ("country", "P495", 5)];
    let of = |p: &str, n: usize| -> Vec<String> { values(e, p).iter().filter_map(|v| v["id"].as_str().map(String::from)).take(n).collect() };
    let mut all: Vec<String> = lists.iter().flat_map(|l| of(l.1, l.2)).collect();
    all.sort();
    all.dedup();
    if !all.is_empty() {
        let r = ask(&http, &[("action", "wbgetentities"), ("props", "labels|claims"), ("languages", &langs), ("ids", &all[..all.len().min(50)].join("|"))]).await?;
        for (field, p, n) in lists {
            let v: Vec<B> = of(p, n).iter().filter_map(|q| { let e = &r["entities"][q]; match field { "country" => values(e, "P297").first()?.as_str().map(B::str), "genre" => label(e, "en").map(|l| { let l = l.to_lowercase(); B::str([" film", " television series", " video game", " music"].iter().find_map(|x| l.strip_suffix(x)).unwrap_or(&l)) }), _ => label(e, lang).map(B::str) } }).collect();
            if !v.is_empty() { b.set(field, B::List(v)); }
        }
    }
    Ok(b)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn numbers() {
        let n = |s: &str| number(s).map(|x| format!("{}:{}", x.0, x.1)).unwrap_or("-".into());
        for (s, want) in [("https://www.imdb.com/title/tt0133093/?ref_=x", "imdb:tt0133093"), ("tt0133093", "imdb:tt0133093"), ("https://www.themoviedb.org/movie/603-the-matrix", "tmdb-movie:603"), ("https://shikimori.one/animes/z5114-fullmetal-alchemist", "shikimori:5114"),
            ("https://www.kinopoisk.ru/film/301/", "kinopoisk:301"), ("0-306-40615-2", "isbn:9780306406157"), ("978-0-306-40615-7", "isbn:9780306406157"), ("0-306-40615-3", "-"), ("isbn:1", "-"), ("Q83495", "wikidata:Q83495"), ("steam: 620", "steam:620"),
            ("https://store.steampowered.com/app/620/Portal_2/", "steam:620"), ("https://evil.example/title/tt0133093", "-"), ("matrix", "-"), ("", "-")] { assert_eq!(n(s), want, "{s}"); }
    }
}
