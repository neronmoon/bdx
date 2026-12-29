//! What the side panel tells about the selected file besides the index: what its name says about the picture and the sound,
//! the other versions of the same film or episode among the results, and what else is in its torrent.

use crate::common::clean;
use crate::kind::Kind;
use crate::video;
use bdx_search::Hit;
use regex::Regex;
use std::sync::LazyLock;
use std::time::Instant;

/// Results looked through for other versions.
const AMONG: usize = 3000;
const MOST: usize = 12;

/// Another version: what it is ("2160p HDR HEVC") and the result.
#[derive(Clone)]
pub struct Version { pub label: String, tier: u8, pub hit: Hit }

pub struct Detail {
    pub key: (String, u32),
    /// Name and value, in the order they are shown.
    pub facts: Vec<(&'static str, String)>,
    pub versions: Vec<Version>,
    /// When the file was selected, and whether its torrent was asked what is in it.
    pub since: Instant,
    pub asked: bool,
    /// No peer told what is in the torrent.
    pub silent: bool,
}

impl Detail {
    pub fn new(h: &Hit, key: (String, u32)) -> Detail {
        Detail { key, facts: facts(&h.name, &h.torrent), versions: vec![], since: Instant::now(), asked: false, silent: false }
    }
}

macro_rules! table { ($name:ident, $($re:literal => $what:literal),+ $(,)?) => {
    static $name: LazyLock<Vec<(Regex, &'static str)>> = LazyLock::new(|| vec![$((Regex::new(concat!("(?i)", $re)).unwrap(), $what)),+]);
} }
// "UHD BDRip 1080p" is 1080p made from a 2160p disc: the words come after the numbers
table!(PICTURE, r"\b(2160p|3840x2160)\b" => "2160p", r"\b(1080[pi]|1920x1080)\b" => "1080p", r"\b(720p|1280x720)\b" => "720p", r"\b(576p|480p)\b" => "SD", r"\b(4k|uhd)\b" => "2160p",
    r"\bremux\b" => "Remux", r"\b(3d|h-?sbs|half-?sbs|h-?ou|half-?ou)\b" => "3D", r"\b(dolby vision|dv|dovi)\b" => "Dolby Vision", r"\bhdr10\+" => "HDR10+", r"\bhdr(10)?\b" => "HDR", r"\b(10 ?bit|hi10p)\b" => "10 bit",
    r"\b(x265|h ?265|hevc)\b" => "HEVC", r"\b(x264|h ?264|avc)\b" => "H.264", r"\bav1\b" => "AV1", r"\b(xvid|divx)\b" => "XviD");
table!(SOURCE, r"\b(blu-?ray|bd-?remux|bd-?rip|br-?rip)\b" => "Blu-ray", r"\bweb-?dl\b" => "WEB-DL", r"\bweb-?(dl)?rip\b" => "WEBRip", r"\bhd-?rip\b" => "HDRip", r"\bhdtv(rip)?\b" => "HDTV",
    r"\b(dvd-?rip|dvd[59]?)\b" => "DVD", r"\b(cam-?rip|hdcam|telesync|hdts)\b" => "Filmed in a cinema");
table!(SOUND, r"\batmos\b" => "Atmos", r"\btruehd\b" => "TrueHD", r"\bdts[ -]?(hd|x)\b" => "DTS-HD", r"\bdts\b" => "DTS", r"\b(e-?ac-?3|ddp|dd\+)" => "E-AC3", r"\b(ac-?3|dd ?[25] ?[01])\b" => "AC3",
    r"\baac" => "AAC", r"\bflac\b" => "FLAC", r"\bopus\b" => "Opus", r"\b7 1\b" => "7.1", r"(\b|aac|ddp?|ac3)5 1\b" => "5.1");
table!(TONGUES, r"\b(rus?|russian|дубляж|дублированный|дб|лицензия)\b" => "Russian", r"\b(eng?|english)\b" => "English", r"\b(ukr?|ukrainian)\b" => "Ukrainian", r"\b(jpn?|jap|japanese)\b" => "Japanese",
    r"\b(ger|german|deutsch)\b" => "German", r"\b(fre?|french|vff|truefrench)\b" => "French", r"\b(ita|italian)\b" => "Italian", r"\b(spa|spanish|castellano|latino)\b" => "Spanish", r"\b(hin|hindi)\b" => "Hindi",
    r"\b(multi|dual audio)\b" => "several");
table!(VOICE, r"\b(dub|dubbed|дубляж|дублированный|дб)\b" => "dubbed", r"\b(mvo|dvo|avo|vo|многоголосый|одноголосый)\b" => "voice-over", r"\b(sub|subs|subbed|esub|субтитры)\b" => "subtitles");
table!(CUT, r"\bopen matte\b" => "Open Matte", r"\bimax\b" => "IMAX", r"\bextended\b" => "Extended", r"\bdirector'?s cut\b" => "Director's cut", r"\bunrated\b" => "Unrated", r"\bremastered\b" => "Remastered");

/// How many of PICTURE are sizes.
const SIZES: usize = 5;

/// The first `one` finds stand for alternatives: only one of them is true.
fn find(t: &[(Regex, &'static str)], text: &str, one: usize) -> Vec<&'static str> {
    let mut v = vec![];
    for (n, (r, what)) in t.iter().enumerate() {
        if n < one && !v.is_empty() { continue; }
        if r.is_match(text) { v.push(*what); }
    }
    v
}

fn words(name: &str, torrent: &str) -> String { format!("{} | {}", clean(name), clean(torrent)).replace(['.', '_'], " ") }

fn picture(text: &str) -> Vec<&'static str> {
    let mut p = find(&PICTURE, text, SIZES);
    if p.contains(&"HDR10+") { p.retain(|x| *x != "HDR"); }
    p
}

/// The short marks beside a name in the list, the most telling first.
pub fn tags(h: &Hit) -> Vec<String> {
    match Kind::of(&h.name) {
        Kind::Video => {
            let text = words(&h.name, &h.torrent);
            let short = |x: &'static str| match x { "2160p" => "4K", "Dolby Vision" => "DV", "Blu-ray" => "BluRay", "Filmed in a cinema" => "CAM", x => x };
            let picture = picture(&text);
            let mut v: Vec<&str> = picture.iter().copied().filter(|x| !matches!(*x, "HEVC" | "H.264" | "AV1" | "XviD" | "10 bit" | "Remux")).collect();
            // a remux is a Blu-ray already
            if picture.contains(&"Remux") { v.push("Remux") } else { v.extend(find(&SOURCE, &text, usize::MAX)) }
            v.extend(find(&CUT, &text, 0));
            v.into_iter().map(|x| short(x).to_string()).collect()
        }
        // the format itself is on the left of the row
        Kind::Audio => crate::quality::classify(&h.name, &h.torrent).1.split_once(' ').map(|(_, q)| if q.parse::<u32>().is_ok_and(|n| n > 32) { format!("{q} kbps") } else if q.parse::<u32>().is_ok() { format!("{q} bit") } else { q.to_string() }).into_iter().collect(),
        _ => vec![],
    }
}

/// What a version is in a few words, and how good its picture is.
fn label(h: &Hit) -> (String, u8) {
    let text = words(&h.name, &h.torrent);
    let mut v = picture(&text);
    let tier = match v.first() { Some(&"2160p") => 4, Some(&"1080p") => 3, Some(&"720p") => 2, _ => 1 };
    v.extend(find(&SOURCE, &text, usize::MAX));
    // a name that tells nothing about the picture is shown itself
    (if v.is_empty() { clean(&h.name) } else { v.join(" ") }, tier)
}

fn facts(name: &str, torrent: &str) -> Vec<(&'static str, String)> {
    let kind = Kind::of(name);
    if !kind.playable() { return vec![]; }
    let text = words(name, torrent);
    let mut out = vec![];
    let mut put = |k: &'static str, v: Vec<&str>| if !v.is_empty() { out.push((k, v.join(", "))) };
    if kind == Kind::Video {
        let (title, tag) = video::title(name, torrent);
        if !title.is_empty() && !tag.is_empty() { put(if tag.starts_with('S') { "Episode" } else { "Year" }, vec![&tag]); }
        put("Picture", picture(&text));
        put("Source", find(&SOURCE, &text, usize::MAX));
        put("Cut", find(&CUT, &text, 0));
    }
    let mut s = find(&SOUND, &text, 0);
    for (best, less) in [("DTS-HD", "DTS"), ("E-AC3", "AC3")] { if s.contains(&best) { s.retain(|x| *x != less); } }
    put("Sound", s);
    if kind == Kind::Video {
        let mut l = find(&TONGUES, &text, 0);
        l.extend(find(&VOICE, &text, 0));
        put("Language", l);
    }
    out
}

/// Other versions of the film or episode, the best picture first, as many as are shown. Slow: not for the UI thread.
pub fn versions(h: &Hit, among: &[Hit]) -> Vec<Version> {
    let mut v = same_film(h, among);
    v.truncate(MOST);
    v
}

/// All of them.
pub fn same_film(h: &Hit, among: &[Hit]) -> Vec<Version> {
    if !video::is_video(&h.name) { return vec![]; }
    let Some(me) = video::annotate(std::slice::from_ref(h)).pop() else { return vec![] };
    if me.title.is_empty() { return vec![]; }
    let mut v: Vec<Version> = vec![];
    for o in among.iter().take(AMONG).filter(|o| (&o.name, o.size) != (&h.name, h.size)) {
        let Some(x) = video::annotate(std::slice::from_ref(o)).pop() else { continue };
        if x.key == me.key { let (label, tier) = label(o); v.push(Version { label, tier, hit: o.clone() }); }
    }
    v.sort_by_key(|x| std::cmp::Reverse((x.tier, x.hit.peers)));
    v
}

#[cfg(test)]
mod tests {
    use super::*;
    fn hit(name: &str, size: u64) -> Hit { Hit { name: name.into(), size, peers: 1, torrent: name.into(), fuzzy: false, torrents: vec![("ab".repeat(20), 0)] } }

    #[test]
    fn a_name_tells_about_the_file() {
        let f = |n: &str| facts(n, "").into_iter().map(|(k, v)| format!("{k}: {v}")).collect::<Vec<_>>().join("; ");
        assert_eq!(f("Dune.2021.2160p.BluRay.REMUX.HDR.HEVC.TrueHD.7.1.Atmos.mkv"), "Year: 2021; Picture: 2160p, Remux, HDR, HEVC; Source: Blu-ray; Sound: Atmos, TrueHD, 7.1");
        assert_eq!(f("Матрица (1999) Open Matte [Дубляж, Rus, Eng] WEB-DL 1080p DTS-HD.mkv"), "Year: 1999; Picture: 1080p; Source: WEB-DL; Cut: Open Matte; Sound: DTS-HD; Language: Russian, English, dubbed");
        assert_eq!(f("Show.S02E05.720p.x264.AAC5.1.mkv"), "Episode: S02E05; Picture: 720p, H.264; Sound: AAC, 5.1");
        assert_eq!(f("ubuntu-24.04.iso"), "");
    }

    #[test]
    fn tags_are_short_and_the_best_first() {
        let t = |n: &str| tags(&hit(n, 1)).join(" ");
        assert_eq!(t("Dune.2021.2160p.UHD.BluRay.REMUX.DV.HDR.HEVC.mkv"), "4K DV HDR Remux");
        assert_eq!(t("Аватар (2009) 3D Half-SBS BDRip 1080p Extended.mkv"), "1080p 3D BluRay Extended");
        assert_eq!(t("Movie.2024.CAMRip.avi"), "CAM");
        assert_eq!(t("Movie.mkv"), "");
        assert_eq!((t("Song [320 kbps].mp3"), t("Song 24bit 96kHz.flac"), t("Song.flac")), ("320 kbps".into(), "24/96".into(), String::new()));
        assert_eq!(t("book 1080p.pdf"), "");
    }

    #[test]
    fn versions_are_the_same_film_only() {
        let g = 1 << 30;
        let all = [hit("Dune.2021.1080p.mkv", g), hit("Dune.2021.2160p.HDR.mkv", 9 * g), hit("Dune.1984.1080p.mkv", g), hit("Dune Part Two.2024.2160p.mkv", g), hit("Dune 2021.jpg", g)];
        assert_eq!(versions(&all[0], &all).iter().map(|v| v.hit.name.as_str()).collect::<Vec<_>>(), ["Dune.2021.2160p.HDR.mkv"]);
        assert_eq!(label(&hit("Dune.2021.UHD.BDRip.1080p.HDR.mkv", g)), ("1080p HDR Blu-ray".to_string(), 3));
        assert_eq!(label(&hit("Dune 2021 HDRip.avi", g)), ("HDRip".to_string(), 1));
        assert_eq!(label(&hit("Dune 2021.avi", g)), ("Dune 2021.avi".to_string(), 1));
        assert!(versions(&all[4], &all).is_empty());
    }
}
