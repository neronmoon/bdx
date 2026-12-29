//! Video quality from file and torrent names (resolution, HDR, remux, codec, source) and titles:
//! a series episode groups as "title S01E02", a film as "title (year)".

use crate::quality::{norm, Version, HIGH, HIRES, LOSSLESS, LOW, MID};
use regex::Regex;
use std::sync::LazyLock;

/// Video modes; tiers: 5 = 2160p, 4 = 1080p, 3 = 720p, 2 = SD, 1 = unknown.
pub const VMODES: &[(&str, Option<[u8; 5]>)] = &[
    ("Макс", Some([HIRES, LOSSLESS, HIGH, MID, LOW])),
    ("1080p", Some([LOSSLESS, HIGH, HIRES, MID, LOW])),
    ("720p", Some([HIGH, MID, LOSSLESS, LOW, HIRES])),
    ("Быстро", None),
];

const VIDEO: &[&str] = &["mkv", "mp4", "avi", "m4v", "mov", "webm", "ts", "m2ts", "wmv", "mpg", "mpeg", "vob"];
pub const SUBS: &[&str] = &["srt", "ass", "ssa", "vtt", "sub"];
pub const MIN_SIZE: u64 = 40 << 20;

macro_rules! re { ($name:ident, $p:expr) => { static $name: LazyLock<Regex> = LazyLock::new(|| Regex::new($p).unwrap()); }; }
re!(RES, r"(?i)\b(2160p|4k|uhd|3840x2160|1080p|1080i|1920x1080|720p|1280x720|576p|480p|dvdrip|dvd5|dvd9|xvid|divx)\b");
re!(REMUX, r"(?i)\bremux\b");
re!(HDR, r"(?i)\b(hdr10\+?|hdr|dolby[ .]?vision|dv|dovi)\b");
re!(CODEC, r"(?i)\b(x265|h\.?265|hevc|av1|x264|h\.?264|avc|xvid|divx)\b");
re!(SOURCE, r"(?i)\b(blu-?ray|bdrip|brrip|bdremux|web-?dl|webrip|web|hdtv|hdrip|dvdrip)\b");
re!(EP, r"(?i)\bs(\d{1,2})[ .]?e(\d{1,3})\b|\b(\d{1,2})x(\d{2})\b");
re!(YEAR, r"\b(19[2-9]\d|20[0-4]\d)\b");
re!(TECH, r"(?i)\b(2160p|1080p|1080i|720p|576p|480p|4k|uhd|blu-?ray|bdrip|brrip|web-?dl|webrip|web|hdtv|hdrip|dvdrip|x26[45]|h\.?26[45]|hevc|av1|remux|hdr|season|сезон)\b|[\[(]");
re!(LEADTAG, r"^\s*\[[^\]]*\]\s*");
re!(SAMPLE, r"(?i)\bsample\b|\btrailer\b");

pub fn ext_of(name: &str) -> String {
    match name.rsplit_once('.') { Some((_, e)) => e.to_lowercase(), None => String::new() }
}

pub fn is_video(name: &str) -> bool { VIDEO.contains(&ext_of(name).as_str()) && !SAMPLE.is_match(name) }

/// (tier, label), e.g. (5, "2160p HDR HEVC"), (4, "1080p REMUX").
pub fn classify(fname: &str, tname: &str) -> (u8, String) {
    let text = format!("{fname} {tname}");
    let res = RES.captures(&text).map(|c| c[1].to_lowercase());
    let (tier, rl) = match res.as_deref() {
        Some("2160p" | "4k" | "uhd" | "3840x2160") => (HIRES, "2160p"),
        Some("1080p" | "1080i" | "1920x1080") => (LOSSLESS, "1080p"),
        Some("720p" | "1280x720") => (HIGH, "720p"),
        Some(_) => (MID, "SD"),
        None => (LOW, ""),
    };
    let mut l = vec![if rl.is_empty() { ext_of(fname).to_uppercase() } else { rl.to_string() }];
    if REMUX.is_match(&text) { l.push("REMUX".into()); }
    if let Some(c) = HDR.captures(&text) {
        let h = c[1].to_lowercase();
        l.push(if h.starts_with("dolby") || h == "dv" || h == "dovi" { "DV".into() } else { "HDR".into() });
    }
    if let Some(c) = CODEC.captures(&text) {
        let x = c[1].to_lowercase().replace('.', "");
        l.push(match x.as_str() { "x265" | "h265" | "hevc" => "HEVC", "av1" => "AV1", "x264" | "h264" | "avc" => "H264", _ => "XviD" }.into());
    } else if let Some(c) = SOURCE.captures(&text) {
        l.push(c[1].to_uppercase().replace("-", ""));
    }
    (tier, l.join(" "))
}

fn clean(s: &str) -> String {
    let s = LEADTAG.replace(s, "");
    let s = s.replace(['.', '_'], " ");
    s.split_whitespace().collect::<Vec<_>>().join(" ")
}

/// Season and episode, when the name has them.
#[allow(dead_code)] // for the desktop client
pub fn episode(name: &str) -> Option<(u32, u32)> {
    let s = clean(name);
    let c = EP.captures(&s)?;
    let n = |a: usize, b: usize| c.get(a).or_else(|| c.get(b)).and_then(|m| m.as_str().parse().ok());
    Some((n(1, 3)?, n(2, 4)?))
}

/// (title, episode "S01E02" or year "2014" or "").
pub fn title(fname: &str, tname: &str) -> (String, String) {
    let stem = fname.rsplit_once('.').map(|x| x.0).unwrap_or(fname);
    let s = clean(stem);
    let cut = |s: &str| -> String {
        let end = TECH.find(s).map(|m| m.start()).unwrap_or(s.len());
        s[..end].trim().trim_end_matches(['-', ' ', '(']).trim().to_string()
    };
    if let Some(c) = EP.captures(&s) {
        let (se, ep) = match (c.get(1), c.get(2)) { (Some(a), Some(b)) => (a.as_str(), b.as_str()), _ => (&c[3], &c[4]) };
        let tag = format!("S{:02}E{:02}", se.parse::<u32>().unwrap_or(0), ep.parse::<u32>().unwrap_or(0));
        let mut t = cut(&s[..c.get(0).unwrap().start()]);
        if t.chars().filter(|c| c.is_alphabetic()).count() < 2 {
            // "E01.mkv" or "01. Pilot.mkv": the show name is in the torrent name
            let ts = clean(tname);
            let end = EP.find(&ts).map(|m| m.start()).or_else(|| TECH.find(&ts).map(|m| m.start())).unwrap_or(ts.len());
            t = cut(&ts[..end]);
        }
        let t = YEAR.replace_all(&t, "").trim().trim_end_matches(['-', ' ']).to_string();
        return (t, tag);
    }
    if let Some(m) = YEAR.find_iter(&s).find(|m| m.start() > 0) {
        return (cut(&s[..m.start()]), m.as_str().to_string());
    }
    let t = cut(&s);
    if t.chars().filter(|c| c.is_alphabetic()).count() < 2 {
        let ts = clean(tname);
        let y = YEAR.find_iter(&ts).find(|m| m.start() > 0);
        return (cut(&ts[..y.map(|m| m.start()).unwrap_or(ts.len())]), y.map(|m| m.as_str().to_string()).unwrap_or_default());
    }
    (t, String::new())
}

pub fn annotate(hits: &[bdx_search::Hit]) -> Vec<Version> {
    hits.iter().filter(|h| is_video(&h.name) && h.size >= MIN_SIZE && !h.torrents.is_empty() && !bd_clip(&h.name, h.size)).map(|h| {
        let (tier, label) = classify(&h.name, &h.torrent);
        let (t, sub) = title(&h.name, &h.torrent);
        // the "artist" column holds the episode or year; the key groups versions of one film or episode
        Version { more: h.torrents[1..].iter().map(|(a, b)| (a.clone(), *b as usize)).collect(), name: h.name.clone(), size: h.size, peers: h.peers, torrent: h.torrent.clone(), ih: h.torrents[0].0.clone(),
                  fi: h.torrents[0].1 as usize, tier, label, key: format!("{} {}", norm(&t), sub.to_lowercase()), artist: sub, title: t }
    }).collect()
}

/// A Blu-ray stream file ("00083.m2ts") short of a whole film: extras and pieces of a disc, not a version.
fn bd_clip(name: &str, size: u64) -> bool {
    let n = name.rsplit('/').next().unwrap_or(name).to_lowercase();
    n.len() == 10 && n.ends_with(".m2ts") && n[..5].bytes().all(|b| b.is_ascii_digit()) && size < (8 << 30)
}
