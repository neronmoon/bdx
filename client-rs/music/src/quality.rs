//! Audio quality from file and torrent names, and grouping of search results into songs and albums
//! (a port of client/quality.py; the regexes emulate its look-arounds with explicit boundary groups).

use regex::Regex;
use std::collections::HashMap;
use std::sync::LazyLock;

pub const HIRES: u8 = 5;
pub const LOSSLESS: u8 = 4;
pub const HIGH: u8 = 3;
pub const MID: u8 = 2;
pub const LOW: u8 = 1;

/// Quality modes: name and tier preference order (None = most peers, any quality).
pub const MODES: &[(&str, Option<[u8; 5]>)] = &[
    ("Макс", Some([HIRES, LOSSLESS, HIGH, MID, LOW])),
    ("CD", Some([LOSSLESS, HIRES, HIGH, MID, LOW])),
    ("MP3", Some([HIGH, MID, LOW, LOSSLESS, HIRES])),
    ("Быстро", None),
];

const AUDIO: &[&str] = &["mp3", "flac", "wav", "ape", "wv", "m4a", "aac", "ogg", "oga", "opus", "alac", "aif", "aiff",
                         "dsf", "dff", "wma", "mka", "tak", "mpc"];
const LOSSLESS_EXT: &[&str] = &["flac", "wav", "ape", "wv", "alac", "aif", "aiff", "tak"];

macro_rules! re { ($name:ident, $p:expr) => { static $name: LazyLock<Regex> = LazyLock::new(|| Regex::new($p).unwrap()); }; }
re!(RES, r"(?i)(?:^|[^\d.])(16|24|32)\s*(?:-?\s*bits?|b)?\s*[-_/ ,]*\s*(44(?:[.,]1)?|48|88[.,]2|96|176[.,]4|192|352[.,]8|384)(?:[.,]0)?\s*(?:k(?:hz)?)?(?:$|\D)");
re!(BITS, r"(?i)(?:^|\D)(24|32)[\s-]*bits?(?:$|[^a-z])");
re!(KHZ, r"(?i)(?:^|[^\d.])(88[.,]2|96|176[.,]4|192|352[.,]8|384)\s*k(?:hz)?(?:$|[^a-z])");
re!(HIRES_WORD, r"(?i)hi[\s-]?res|hdtracks|qobuz\s*24|sacd|\bdsd");
re!(KBPS, r"(?i)(?:^|\D)(96|128|160|192|224|256|320)\s*(?:kbps|kbit|k\b|cbr)");
re!(V0, r"(?i)\bv0\b");
re!(ALAC, r"(?i)\balac\b");
re!(NUM, r"(?i)^\s*(?:(?:cd|disc)\s*\d+\s*[-._ ]*)?[\[(]?(?:\d{1,2}[.-]\d{1,3}|\d{1,3}|[a-d]\d{1,2})[\])]?(?:\s*[-._)]\s*|\s+)");
re!(BRACKET, r"\s*[\[(][^\])]*[\])]");
re!(KEEP, r"(?i)live|cover|remix|\bmix\b|demo|acoustic|instrumental|karaoke|\bdub\b|черновик|концерт|акуст");
re!(HYPHEN, r"^([^\d-][^-]{1,40}?)-([^-]{2,})$");
re!(DIGITS, r"^\d{1,3}$");
re!(TART, r"^\s*(?:\[[^\]]*\]\s*)?([^\[\](]+?)\s+[-–—]\s+");
re!(NONWORD, r"[^\w]+");
re!(YEAR, r"^(?:19|20)\d\d\s*[.)\-]?\s+");

pub fn ext_of(name: &str) -> String {
    match name.rsplit_once('.') { Some((_, e)) => e.to_lowercase(), None => String::new() }
}

pub fn is_audio(name: &str) -> bool { AUDIO.contains(&ext_of(name).as_str()) }

/// (tier, label) of one file, e.g. (5, "FLAC 24/96"), (3, "MP3 320").
pub fn classify(fname: &str, tname: &str) -> (u8, String) {
    let ext = ext_of(fname);
    let text = format!("{fname} {tname}");
    if ext == "dsf" || ext == "dff" { return (HIRES, "DSD".into()); }
    if LOSSLESS_EXT.contains(&ext.as_str()) || (ext == "m4a" && ALAC.is_match(&text)) {
        let fmt = if ext == "m4a" || ext == "alac" { "ALAC".to_string() } else { ext.to_uppercase() };
        if let Some(c) = RES.captures(&text) {
            if &c[1] == "24" || &c[1] == "32" { return (HIRES, format!("{fmt} {}/{}", &c[1], c[2].replace(',', "."))); }
        }
        let b = BITS.captures(&text);
        let k = KHZ.captures(&text);
        if b.is_some() || k.is_some() || HIRES_WORD.is_match(&text) {
            let bits = b.map(|c| c[1].to_string()).unwrap_or_else(|| "24".into());
            return (HIRES, format!("{fmt} {bits}") + &k.map(|c| format!("/{}", c[1].replace(',', "."))).unwrap_or_default());
        }
        return (LOSSLESS, fmt);
    }
    if ["opus", "ogg", "oga", "m4a", "aac", "mpc"].contains(&ext.as_str()) {
        let fmt = match ext.as_str() { "m4a" => "AAC".to_string(), "oga" => "OGG".into(), e => e.to_uppercase() };
        if let Some(c) = KBPS.captures(&text) {
            let kb: u32 = c[1].parse().unwrap();
            return (if kb < 192 { MID } else { HIGH }, format!("{fmt} {kb}"));
        }
        return (HIGH, fmt);
    }
    if ext == "mp3" {
        if let Some(c) = KBPS.captures(&text) {
            let kb: u32 = c[1].parse().unwrap();
            return (if kb >= 256 { HIGH } else if kb >= 160 { MID } else { LOW }, format!("MP3 {kb}"));
        }
        if V0.is_match(&text) { return (HIGH, "MP3 V0".into()); }
        return (MID, "MP3".into());
    }
    (LOW, ext.to_uppercase())
}

/// "049. Dire Straits - Sultans Of Swing (2022 Remaster).mp3" -> ("Dire Straits", "Sultans Of Swing").
pub fn split_title(fname: &str) -> (String, String) {
    let mut s = match fname.rsplit_once('.') { Some((a, _)) => a.to_string(), None => fname.to_string() };
    if let Some(m) = NUM.find(&s) {
        // the number must be followed by a non-digit (the Python pattern's look-ahead)
        if s[m.end()..].chars().next().map_or(false, |c| !c.is_ascii_digit()) { s = s[m.end()..].to_string(); }
    }
    let s = s.replace('_', " ");
    let s = BRACKET.replace_all(&s, |c: &regex::Captures| if KEEP.is_match(&c[0]) { c[0].to_string() } else { String::new() }).trim().to_string();
    for sep in [" - ", " – ", " — "] {
        if let Some((a, t)) = split_outside_brackets(&s, sep) {
            if DIGITS.is_match(a.trim()) { return (String::new(), t.trim().into()); }
            return (a.trim().into(), t.trim().into());
        }
    }
    if s.contains(' ') {
        if let Some(c) = HYPHEN.captures(&s) { return (c[1].trim().into(), c[2].trim().into()); }
    }
    (String::new(), s)
}

/// The first sep that is not inside (...) or [...].
fn split_outside_brackets<'a>(s: &'a str, sep: &str) -> Option<(&'a str, &'a str)> {
    let mut depth = 0i32;
    for (i, c) in s.char_indices() {
        match c {
            '(' | '[' => depth += 1,
            ')' | ']' => depth = (depth - 1).max(0),
            _ if depth == 0 && s[i..].starts_with(sep) => return Some((&s[..i], &s[i + sep.len()..])),
            _ => {}
        }
    }
    None
}

pub fn norm(s: &str) -> String { NONWORD.replace_all(&s.to_lowercase(), " ").trim().to_string() }

pub fn artist_of(fname: &str, tname: &str) -> String {
    let (a, _) = split_title(fname);
    if !a.is_empty() { return a; }
    let a = TART.captures(tname).map(|c| c[1].trim().to_string()).unwrap_or_default();
    YEAR.replace(&a, "").trim().to_string()
}

#[derive(Clone, Debug)]
pub struct Version {
    pub name: String,
    pub size: u64,
    pub peers: u32,
    pub torrent: String,
    pub ih: String,
    pub fi: usize,
    pub tier: u8,
    pub label: String,
    pub artist: String,
    pub title: String,
    pub key: String,
    /// the same file in other torrents (the index merges identical name and size)
    pub more: Vec<(String, usize)>,
}

pub fn annotate(hits: &[bdx_search::Hit]) -> Vec<Version> {
    hits.iter().filter(|h| is_audio(&h.name) && !h.torrents.is_empty()).map(|h| {
        let (tier, label) = classify(&h.name, &h.torrent);
        let (a, mut t) = split_title(&h.name);
        if tier == LOSSLESS && h.size > 180 << 20 { t += " [образ CD]"; }
        Version { more: h.torrents[1..].iter().map(|(a, b)| (a.clone(), *b as usize)).collect(), name: h.name.clone(), size: h.size, peers: h.peers, torrent: h.torrent.clone(), ih: h.torrents[0].0.clone(),
                  fi: h.torrents[0].1 as usize, tier, label, artist: if a.is_empty() { artist_of(&h.name, &h.torrent) } else { a },
                  key: norm(&t), title: t }
    }).collect()
}

/// Tier preference order of a mode (None = most peers, any quality).
pub type Order = Option<[u8; 5]>;

/// Versions best first for a mode's order.
pub fn ranked(vs: &[Version], order: Order) -> Vec<Version> {
    let mut v = vs.to_vec();
    match order {
        None => v.sort_by(|a, b| b.peers.cmp(&a.peers).then(b.tier.cmp(&a.tier))),
        Some(order) => {
            let rank = |t: u8| order.iter().position(|x| *x == t).unwrap_or(9);
            // a file over 40 GB (a whole disc) goes last in its tier: too heavy to stream
            let heavy = |v: &Version| v.size > 40 << 30;
            v.sort_by(|a, b| rank(a.tier).cmp(&rank(b.tier)).then(heavy(a).cmp(&heavy(b))).then(b.peers.cmp(&a.peers)).then(b.size.cmp(&a.size)));
        }
    }
    v
}

#[derive(Clone, Debug)]
pub struct Song { #[allow(dead_code)] pub key: (String, String), pub versions: Vec<Version>, pub best: Version }

/// Files grouped by (title, artist) in the search order of first appearance; a file without an artist in
/// its name joins the same-title song whose artist is in its torrent name, or the biggest one.
fn add<'a>(sub: &mut Vec<(String, Vec<(usize, &'a Version)>)>, a: String, x: (usize, &'a Version)) {
    match sub.iter_mut().find(|s| s.0 == a) { Some(s) => s.1.push(x), None => sub.push((a, vec![x])) }
}

pub fn songs(files: &[Version], order: Order) -> Vec<Song> {
    let mut by_title: Vec<(String, Vec<(usize, &Version)>)> = vec![];
    let mut idx: HashMap<String, usize> = HashMap::new();
    for (i, f) in files.iter().enumerate() {
        let j = *idx.entry(f.key.clone()).or_insert_with(|| { by_title.push((f.key.clone(), vec![])); by_title.len() - 1 });
        by_title[j].1.push((i, f));
    }
    let mut out: Vec<(usize, Song)> = vec![];
    for (key, fs) in by_title {
        let named = |f: &Version| !f.artist.is_empty() && norm(&f.name).contains(&norm(&f.artist));
        let mut sub: Vec<(String, Vec<(usize, &Version)>)> = vec![];
        for &(i, f) in &fs {
            if named(f) { add(&mut sub, norm(&f.artist), (i, f)); }
        }
        // second pass borrows sub immutably to choose, so collect choices first
        for &(i, f) in &fs {
            if named(f) { continue; }
            let tn = norm(&f.torrent);
            let a = sub.iter().find(|s| !s.0.is_empty() && tn.contains(&s.0)).map(|s| s.0.clone())
                .or_else(|| sub.iter().max_by_key(|s| s.1.len()).map(|s| s.0.clone())).unwrap_or_default();
            add(&mut sub, a, (i, f));
        }
        for (a, mut vs) in sub {
            vs.sort_by_key(|x| x.0);
            let first = vs[0].0;
            let versions: Vec<Version> = vs.into_iter().map(|x| x.1.clone()).collect();
            let best = ranked(&versions, order)[0].clone();
            out.push((first, Song { key: (key.clone(), a), versions, best }));
        }
    }
    out.sort_by_key(|x| x.0);
    out.into_iter().map(|x| x.1).collect()
}

#[derive(Clone, Debug)]
pub struct Album { pub ih: String, pub name: String, pub tracks: Vec<Version>, pub tier: u8, pub label: String, pub peers: u32, pub size: u64 }

pub fn albums(files: &[Version], order: Order) -> Vec<Album> {
    let mut out: Vec<Album> = vec![];
    for f in files {
        match out.iter_mut().find(|a| a.ih == f.ih) {
            Some(a) => {
                a.size += f.size;
                a.peers = a.peers.max(f.peers);
                if f.tier > a.tier { a.tier = f.tier; a.label = f.label.clone(); }
                a.tracks.push(f.clone());
            }
            None => out.push(Album { ih: f.ih.clone(), name: f.torrent.clone(), tracks: vec![f.clone()], tier: f.tier,
                                     label: f.label.clone(), peers: f.peers, size: f.size }),
        }
    }
    if let Some(order) = order {
        out.sort_by_key(|a| if a.tier == order[0] { 0 } else { 1 });
    }
    out
}
