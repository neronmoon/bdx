//! What a name says: year, quality, season and so on, under the same names and codes as in the card of a release.
//! Everyone computes it from the name and the files, so nobody can forge it, and nothing of it goes over the network.
use crate::bencode::B;
use crate::text::{self, is_alnum};

/// Goes up whenever the rules change.
pub const VERSION: u32 = 1;

/// field, code, how it is written: words of a name, one after another. The first that fits wins within a field.
const CODES: &[(&str, &str, &[&str])] = &[
    ("res", "4320p", &["4320p", "8k"]), ("res", "2160p", &["2160p", "4k", "uhd", "2160"]), ("res", "1440p", &["1440p"]), ("res", "1080p", &["1080p", "1080i", "fullhd", "1920x1080", "1080"]), ("res", "720p", &["720p", "1280x720"]), ("res", "576p", &["576p", "576i"]), ("res", "480p", &["480p", "480i"]),
    ("source", "bluray", &["bluray", "blu ray", "bdrip", "brrip", "bdremux", "bd", "uhdrip"]), ("source", "web-dl", &["web dl", "webdl"]), ("source", "webrip", &["webrip", "web rip", "webdlrip", "web dlrip"]), ("source", "hdtv", &["hdtv", "hdtvrip", "satrip", "tvrip", "dvb"]),
    ("source", "dvd", &["dvdrip", "dvd", "dvd5", "dvd9", "dvdscr"]), ("source", "vhs", &["vhsrip", "vhs"]), ("source", "cam", &["camrip", "hdcam", "telesync", "hdts", "telecine"]), ("source", "web-dl", &["web"]),
    ("processing", "remux", &["remux", "bdremux"]), ("processing", "disc", &["bdmv", "dvd5", "dvd9"]), ("processing", "upscale", &["upscale", "upscaled", "aiupscale"]), ("processing", "encode", &["bdrip", "brrip", "dvdrip", "webrip", "webdlrip", "hdrip", "x264", "x265"]),
    ("vcodec", "hevc", &["hevc", "x265", "h265", "h 265"]), ("vcodec", "h264", &["h264", "x264", "avc", "h 264"]), ("vcodec", "av1", &["av1"]), ("vcodec", "vp9", &["vp9"]), ("vcodec", "mpeg4", &["xvid", "divx"]), ("vcodec", "vc1", &["vc1", "vc 1"]), ("vcodec", "mpeg2", &["mpeg2"]),
    ("hdr", "dv", &["dv", "dovi", "dolby vision"]), ("hdr", "hdr10+", &["hdr10plus", "hdr10p"]), ("hdr", "hdr10", &["hdr10", "hdr"]), ("hdr", "hlg", &["hlg"]),
    ("stereo3d", "sbs", &["hsbs", "h sbs", "half sbs", "sbs"]), ("stereo3d", "ou", &["half ou", "h ou"]),
    ("cut", "extended", &["extended"]), ("cut", "directors", &["directors cut", "director s cut"]), ("cut", "unrated", &["unrated"]), ("cut", "remastered", &["remastered"]), ("cut", "open-matte", &["open matte"]), ("cut", "imax", &["imax"]),
    ("format", "flac", &["flac"]), ("format", "alac", &["alac"]), ("format", "ape", &["ape"]), ("format", "dsd", &["dsd", "dsd64", "dsd128", "dsf"]), ("format", "mp3", &["mp3"]), ("format", "aac", &["aac"]), ("format", "opus", &["opus"]),
    ("platform", "windows", &["windows", "win", "win64", "win32"]), ("platform", "macos", &["macos", "mac os", "osx"]), ("platform", "linux", &["linux"]), ("platform", "android", &["android", "apk"]), ("platform", "ios", &["ios", "ipa"]), ("platform", "switch", &["nsw", "switch", "nsp"]), ("platform", "ps4", &["ps4"]), ("platform", "ps5", &["ps5"]), ("platform", "ps3", &["ps3"]), ("platform", "ps2", &["ps2"]),
    ("arch", "x64", &["x64", "win64", "amd64", "x86 64", "64bit"]), ("arch", "x86", &["x86", "win32", "32bit", "x32"]), ("arch", "arm64", &["arm64"]),
    ("package", "portable", &["portable"]), ("package", "repack", &["repack", "fitgirl", "dodi"]),
];
/// Fields that may have several codes at once.
const MANY: [&str; 5] = ["hdr", "cut", "format", "platform", "arch"];
/// Which fields make sense for what kind.
fn fits(field: &str, kind: &str) -> bool {
    match field {
        "res" | "vcodec" | "hdr" | "stereo3d" | "cut" | "processing" => matches!(kind, "movie" | "series"),
        "source" => matches!(kind, "movie" | "series" | "music"),
        "format" => kind == "music",
        "platform" | "arch" | "package" | "version" => matches!(kind, "app" | "game"),
        _ => true,
    }
}

/// 1080p, 24: things that have an order.
pub fn number(b: &B) -> Option<i64> { b.int().or_else(|| { let t = b.text()?; t.strip_suffix('p').unwrap_or(t).parse().ok() }) }

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Op { Is, Least, Most }

/// A condition on a field.
#[derive(Clone, Debug, PartialEq)]
pub struct Cond { pub field: String, pub op: Op, pub value: B }

impl Cond {
    pub fn holds(&self, have: &B) -> bool {
        match self.op {
            Op::Is => match (have.text(), self.value.text()) { (Some(a), Some(b)) => text::norm(a) == text::norm(b), _ => number(have).is_some() && number(have) == number(&self.value) || *have == self.value },
            Op::Least => number(have).zip(number(&self.value)).is_some_and(|(a, b)| a >= b),
            Op::Most => number(have).zip(number(&self.value)).is_some_and(|(a, b)| a <= b),
        }
    }
    pub fn encode(&self) -> B { B::List(vec![B::str(&self.field), B::str(match self.op { Op::Is => "is", Op::Least => "least", Op::Most => "most" }), self.value.clone()]) }
    pub fn read(b: &B) -> Option<Cond> {
        let [f, op, v] = b.list()? else { return None };
        Some(Cond { field: f.text().filter(|f| f.len() <= 200)?.into(), op: match op.text()? { "is" => Op::Is, "least" => Op::Least, "most" => Op::Most, _ => return None }, value: v.clone() })
    }
    /// Some value in there holds. ids.imdb goes into a dictionary, or into every one of a list.
    pub fn among(&self, fields: &B) -> bool {
        let (top, sub) = self.field.split_once('.').map_or((&self.field[..], None), |(a, b)| (a, Some(b)));
        fn any(b: &B, sub: Option<&str>, f: &dyn Fn(&B) -> bool) -> bool { match (b, sub) { (B::List(l), _) => l.iter().any(|x| any(x, sub, f)), (b, Some(s)) => b.get(s).is_some_and(|x| any(x, None, f)), (b, None) => f(b) } }
        fields.get(top).is_some_and(|v| any(v, sub, &|x| self.holds(x)))
    }
    /// Words of which a torrent that answers has at least one; None: the condition does not say. With them an index is asked.
    pub fn words(&self) -> Option<Vec<String>> {
        match (&self.field[..], self.op) {
            ("year", Op::Is) => return Some(vec![number(&self.value)?.to_string()]),
            ("ids.imdb", Op::Is) => return Some(vec![self.value.text()?.to_lowercase()]),
            _ => {}
        }
        let mut v: Vec<String> = CODES.iter().filter(|c| c.0 == self.field && self.holds(&B::str(c.1))).flat_map(|c| c.2).map(|a| a.split(' ').find(|w| w.len() > 1).unwrap().to_string()).collect();
        v.sort();
        v.dedup();
        (!v.is_empty()).then_some(v)
    }
}

/// Words of a name as they are written, and where each begins and ends.
fn tokens(s: &str) -> Vec<(String, usize, usize)> {
    let mut v = vec![];
    let mut from = None;
    for (i, c) in s.char_indices().chain([(s.len(), ' ')]) {
        match (is_alnum(c), from) { (true, None) => from = Some(i), (false, Some(f)) => { v.push((text::norm(&s[f..i]), f, i)); from = None; } _ => {} }
    }
    v
}

fn digits(w: &str) -> Option<i64> { (!w.is_empty() && w.len() <= 4 && w.bytes().all(|c| c.is_ascii_digit())).then(|| w.parse().ok())? }

/// s01e02, s01, 1x02, e05: a season and the first and last episode.
fn episode(w: &str) -> Option<(Option<i64>, Option<(i64, i64)>)> {
    if let Some(r) = w.strip_prefix('s') {
        let n = r.bytes().take_while(|c| c.is_ascii_digit()).count();
        if !(1..=2).contains(&n) { return None; }
        let (s, rest) = (digits(&r[..n])?, &r[n..]);
        if rest.is_empty() { return (n == 2).then_some((Some(s), None)); }
        let e: Vec<i64> = rest.strip_prefix('e')?.split('e').map(digits).collect::<Option<_>>()?;
        return Some((Some(s), Some((e[0], *e.last()?))));
    }
    if let Some(e) = w.strip_prefix('e').filter(|e| e.len() >= 2).and_then(digits) { return Some((None, Some((e, e)))); }
    let (s, e) = w.split_once('x')?;
    (s.len() <= 2 && e.len() == 2).then(|| Some((Some(digits(s)?), Some((digits(e)?, digits(e)?)))))?
}

/// Everything that one name says by itself. The second: where in it the title ends.
fn read(name: &str) -> (Vec<(&'static str, B)>, usize) {
    let t = tokens(name);
    let mut out: Vec<(&'static str, B)> = vec![];
    // the title ends where the first thing that is surely not a title begins
    let mut end = name.len();
    let cut = |end: &mut usize, i: usize| if i > 0 { *end = (*end).min(t[i].1) };
    let words: Vec<&str> = t.iter().map(|w| &w.0[..]).collect();
    for (field, code, ways) in CODES {
        if !MANY.contains(field) && out.iter().any(|o| o.0 == *field) { continue; }
        let at = ways.iter().filter_map(|way| { let w: Vec<&str> = way.split(' ').collect(); words.windows(w.len()).position(|x| x == w) }).min();
        let Some(at) = at else { continue };
        // words of the language: they end a title only together with others
        if matches!(*field, "package") { cut(&mut end, at); }
        if matches!(*field, "res" | "source" | "vcodec" | "processing") && !matches!(*code, "cam") || *field == "format" { cut(&mut end, at); }
        if MANY.contains(field) { match out.iter_mut().find(|o| o.0 == *field) { Some((_, B::List(l))) => { if !l.contains(&B::str(code)) { l.push(B::str(code)); } } _ => out.push((field, B::List(vec![B::str(code)]))) } } else { out.push((field, B::str(code))); }
    }
    // a year in brackets is surer than a bare one, a later one than an earlier: "2012 (2009)"; "1080" is not one
    let mut year: Option<(i64, bool, usize)> = None;
    for (i, w) in t.iter().enumerate().filter(|w| w.1.0.len() == 4) {
        let Some(y) = digits(&w.0).filter(|y| (1900..=2035).contains(y)) else { continue };
        let braced = name[..w.1].ends_with(['(', '[']);
        if i == 0 && t.len() > 1 && !braced { continue; }
        if year.is_none_or(|(_, b, _)| braced || !b) { year = Some((y, braced, i)); }
    }
    if let Some((y, _, i)) = year { out.push(("year", B::Int(y))); cut(&mut end, i); }
    let (mut season, mut eps): (Option<i64>, Option<(i64, i64)>) = (None, None);
    for (i, w) in t.iter().enumerate() {
        if let Some((s, e)) = episode(&w.0) {
            // "e05" alone may be anything
            if s.is_none() && season.is_none() && e.is_some_and(|e| e.0 > 99) { continue; }
            cut(&mut end, i);
            season = season.or(s);
            // s01e01-22, s01e01-e22
            let e = e.map(|e| (e.0, t.get(i + 1).filter(|n| name[w.2..n.1].trim() == "-").and_then(|n| digits(n.0.strip_prefix('e').unwrap_or(&n.0))).filter(|l| *l > e.1 && *l < 1000).unwrap_or(e.1)));
            if let Some(e) = e { eps = Some(eps.map_or(e, |x| (x.0.min(e.0), x.1.max(e.1)))); }
            continue;
        }
        let near = |j: usize| t.get(j).and_then(|w| digits(&w.0)).filter(|n| *n < 100);
        match &w.0[..] {
            "season" | "сезон" | "temporada" | "staffel" | "saison" if season.is_none() => if let Some(n) = near(i + 1).or(if i > 0 { near(i - 1) } else { None }) { season = Some(n); cut(&mut end, if near(i + 1).is_some() { i } else { i - 1 }); },
            "episode" | "серия" if eps.is_none() => if let Some(n) = near(i + 1).or(if i > 0 { near(i - 1) } else { None }) { eps = Some((n, n)); cut(&mut end, i); },
            _ => {}
        }
    }
    if let Some(s) = season { out.push(("season", B::Int(s))); }
    if let Some((a, b)) = eps { out.push(("episodes", B::List(if b - a < 100 { (a..=b).map(B::Int).collect() } else { vec![B::Int(a), B::Int(b)] }))); }
    // tt0903747
    if let Some(w) = words.iter().find(|w| w.strip_prefix("tt").is_some_and(|n| (7..=9).contains(&n.len()) && n.bytes().all(|c| c.is_ascii_digit()))) { out.push(("ids", B::dict([("imdb", B::str(w))]))); }
    // 24bit, 24-96, 44.1 kHz, 320 kbps
    let next = |i: usize| words.get(i + 1).copied().unwrap_or("");
    for (i, w) in words.iter().enumerate() {
        if let Some(n) = w.strip_suffix("bit").and_then(digits).or(if matches!(next(i), "bit" | "bits") { digits(w) } else { None }) { if matches!(n, 16 | 24 | 32) { out.push(("bits", B::Int(n))); } }
        if let Some(n) = w.strip_suffix("khz").and_then(digits).or(if next(i) == "khz" { digits(w) } else { None }) {
            // 44.1: the point splits it
            let n = if n < 10 && i > 0 { digits(words[i - 1]) } else { Some(n) };
            if let Some(n) = n.filter(|n| (32..=768).contains(n)) { out.push(("khz", B::Int(n))); }
        }
        if let (Some(b @ (16 | 24)), Some(k)) = (digits(w), digits(next(i))) { if matches!(k, 44 | 48 | 88 | 96 | 176 | 192) { out.push(("bits", B::Int(b))); out.push(("khz", B::Int(k))); } }
        if let Some(n) = w.strip_suffix("kbps").or(w.strip_suffix("kbs")).and_then(digits).or(if matches!(next(i), "kbps" | "kbs" | "kb" | "kbits") { digits(w) } else { None }) { if (32..=2000).contains(&n) { out.push(("kbps", B::Int(n))); } }
        // v1.4.2: as it is written
        if let Some(r) = w.strip_prefix('v').filter(|r| digits(r).is_some()) {
            let from = t[i].2 - r.len();
            let len = name[from..].bytes().take_while(|c| c.is_ascii_digit() || *c == b'.').count();
            let v = name[from..from + len].trim_end_matches('.');
            if v.contains('.') { out.push(("version", B::str(v))); cut(&mut end, i); }
        }
    }
    let mut had = std::collections::HashSet::new();
    out.retain(|o| had.insert(o.0));
    (out, end)
}

/// Dots and underscores for spaces, brackets and dashes at the ends.
fn tidy(s: &str) -> String {
    let mut s = s.trim();
    // who made it: [group] name, www.site.org - name
    if let Some((_, r)) = s.strip_prefix(['[', '【']).and_then(|r| r.split_once([']', '】'])) { if r.contains(is_alnum) { s = r.trim(); } }
    if let Some((_, r)) = s.strip_prefix("www.").and_then(|r| r.split_once(" - ").or(r.split_once("    -    "))) { s = r.trim(); }
    // a bracket that was cut in two
    for (a, b) in [('[', ']'), ('(', ')'), ('{', '}')] { if let Some(i) = s.rfind(a) { if i > 0 && !s[i..].contains(b) { s = &s[..i]; } } }
    let s = if s.contains(' ') { s.replace('_', " ") } else { s.replace(['.', '_'], " ") };
    s.split_whitespace().collect::<Vec<_>>().join(" ").trim_matches(|c: char| !is_alnum(c) && !"!?)]}".contains(c)).trim_start_matches(')').to_string()
}

fn ending(p: &str) -> &str { p.rsplit('/').next().unwrap_or("").rsplit_once('.').map_or("", |x| x.1) }
/// A name without the ending of a file, if it has one.
fn bare(p: &str) -> &str { let n = p.rsplit('/').next().unwrap_or(p); match n.rsplit_once('.') { Some((a, _)) if text::kind(n).is_some() => a, _ => n } }

/// Fields of a torrent.
pub fn of(name: &str, files: &[(&str, u64)]) -> B {
    let (mut said, end) = read(bare(name));
    let mut sizes = std::collections::BTreeMap::new();
    for f in files { if let Some(k) = text::kind(f.0) { *sizes.entry(k).or_insert(0u64) += f.1.max(1); } }
    let most = sizes.iter().filter(|s| !matches!(*s.0, "subs" | "archive")).max_by_key(|s| s.1).map(|s| *s.0);
    let low = text::norm(name);
    let has = |w: &[&str]| w.iter().any(|w| low.contains(w));
    let videos = files.iter().filter(|f| text::kind(f.0) == Some("video") && f.1 > 20 << 20).count();
    let numbered = said.iter().any(|s| matches!(s.0, "season" | "episodes")) || videos > 1 && files.iter().filter(|f| text::kind(f.0) == Some("video") && read(bare(f.0)).0.iter().any(|s| s.0 == "episodes")).count() * 2 > videos;
    let kind = match most {
        Some("video") => if numbered { "series" } else { "movie" },
        Some("audio") => if files.iter().any(|f| ending(f.0).eq_ignore_ascii_case("m4b")) || has(&["audiobook", "аудиокнига", "читает "]) { "audiobook" } else { "music" },
        Some("book") => "book",
        Some("app") => if has(&["fitgirl", "dodi", "kaos", "gog", "nsw", "ps4", "ps5", "codex", "skidrow"]) || files.iter().any(|f| matches!(ending(f.0), "nsp" | "xci")) { "game" } else { "app" },
        _ => "other",
    };
    // several long videos without a number: a collection, of which nothing more is known
    let mut b = B::dict([("kind", B::str(kind))]);
    said.retain(|s| fits(s.0, kind));
    for (k, v) in said { b.set(k, v); }
    let mut title = tidy(&bare(name)[..end]);
    if matches!(kind, "music" | "book" | "audiobook") {
        if let Some((a, t)) = title.clone().split_once(" - ") { if !a.is_empty() && !t.is_empty() { b.set(if kind == "music" { "artist" } else { "author" }, B::List(vec![B::str(tidy(a))])); title = tidy(t); } }
    }
    if !title.is_empty() { b.set("title", B::str(title)); }
    let largest = |k: &str| files.iter().filter(|f| text::kind(f.0) == Some(k)).max_by_key(|f| f.1).map(|f| ending(f.0).to_ascii_lowercase());
    match kind {
        "movie" | "series" => {
            if let Some(e) = largest("video") { let e = match &e[..] { "m4v" => "mp4", "mpg" => "mpeg", e => e }; b.set("container", B::str(e)); }
            let mut s: Vec<String> = files.iter().filter(|f| text::kind(f.0) == Some("subs")).map(|f| match &ending(f.0).to_ascii_lowercase()[..] { "sup" => "pgs".into(), "sub" | "idx" => "vobsub".into(), "vtt" => "webvtt".into(), e => e.to_string() }).collect();
            s.sort();
            s.dedup();
            if !s.is_empty() { b.set("subs", B::List(s.iter().map(|f| B::dict([("format", B::str(f)), ("place", B::str("file"))])).collect())); }
        }
        "music" | "book" | "audiobook" => {
            let e = largest(if kind == "book" { "book" } else { "audio" });
            if let Some(e) = e.map(|e| match &e[..] { "wv" => "wavpack".into(), "dsf" | "dff" => "dsd".into(), _ => e }).filter(|e| e != "m4a") { b.set("format", B::List(vec![B::str(e)])); }
        }
        _ => {}
    }
    b
}

/// Fields of one file: those of its torrent, except for what its own name says.
pub fn of_file(torrent: &B, path: &str) -> B {
    let mut b = torrent.clone();
    let kind = torrent.get("kind").and_then(|k| k.text()).unwrap_or("other").to_string();
    // the year of a file is often that of something else
    for (k, v) in read(bare(path)).0 { if fits(k, &kind) && !matches!(k, "year" | "version" | "ids") { b.set(k, v); } }
    b
}

/// Fields that a torrent does not say, when nothing else keeps it from answering the conditions; empty: it answers, or it says otherwise.
pub fn unsaid(name: &str, files: &[(&str, u64)], conds: &[Cond]) -> Vec<String> {
    let whole = of(name, files);
    let kind = whole.get("kind").and_then(|k| k.text()).unwrap_or("other").to_string();
    let mut out = vec![];
    for path in files.iter().map(|f| f.0).chain(files.is_empty().then_some("")) {
        let b = of_file(&whole, path);
        let mut lacks = vec![];
        let fine = conds.iter().all(|c| {
            if c.among(&b) { return true; }
            let top = c.field.split('.').next().unwrap();
            let there = b.get(top).is_some_and(|v| match c.field.split_once('.') { Some((_, s)) => v.get(s).is_some(), None => *v != B::List(vec![]) });
            // a song has no season and no resolution: that is known
            if there || !fits(top, &kind) || matches!(top, "season" | "episodes") && !matches!(&kind[..], "movie" | "series") { return false; }
            lacks.push(c.field.clone());
            true
        });
        if fine && lacks.is_empty() { return vec![]; }
        if fine && out.is_empty() { out = lacks; }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    fn show(b: &B) -> String { match b { B::Int(n) => n.to_string(), B::Bytes(_) => b.text().unwrap().into(), B::List(l) => format!("[{}]", l.iter().map(show).collect::<Vec<_>>().join(" ")), B::Dict(d) => d.iter().map(|(k, v)| format!("{}={}", String::from_utf8_lossy(k), show(v))).collect::<Vec<_>>().join(", ") } }
    #[test]
    fn names() {
        let t = |n: &str, f: &[&str]| show(&of(n, &f.iter().map(|f| (*f, 1 << 30)).collect::<Vec<_>>()));
        assert_eq!(t("The.Matrix.1999.2160p.UHD.BluRay.REMUX.HDR.DV.HEVC-FraMeSToR.mkv", &["The.Matrix.1999.mkv"]), "container=mkv, hdr=[dv hdr10], kind=movie, processing=remux, res=2160p, source=bluray, title=The Matrix, vcodec=hevc, year=1999");
        assert_eq!(t("Breaking Bad S01-S02 1080p WEB-DL H.264", &["a/Breaking.Bad.S01E01.mkv", "a/x.srt"]), "container=mkv, kind=series, res=1080p, season=1, source=web-dl, subs=[format=srt, place=file], title=Breaking Bad, vcodec=h264");
        assert_eq!(t("2012 (2009) BDRip 720p", &["2012.avi"]), "container=avi, kind=movie, processing=encode, res=720p, source=bluray, title=2012, year=2009");
        assert_eq!(t("Pink Floyd - The Wall (1979) [24-96] FLAC", &["01.flac"]), "artist=[Pink Floyd], bits=24, format=[flac], khz=96, kind=music, title=The Wall, year=1979");
        assert_eq!(t("Чернобыль (1 сезон) 2019 WEBRip", &["01.mkv"]), "container=mkv, kind=series, processing=encode, season=1, source=webrip, title=Чернобыль, year=2019");
        assert_eq!(t("Some Tool v1.4.2 x64 Portable", &["setup.exe"]), "arch=[x64], kind=app, package=portable, title=Some Tool, version=1.4.2");
        assert_eq!(t("Толстой Л.Н. - Война и мир.fb2", &["Толстой Л.Н. - Война и мир.fb2"]), "author=[Толстой Л.Н], format=[fb2], kind=book, title=Война и мир");
        assert_eq!(t("www.site.org - Show S01e01-03 1080p", &["a.mkv"]), "container=mkv, episodes=[1 2 3], kind=series, res=1080p, season=1, title=Show");
        assert_eq!(t("[Group] Show E07 (720p)", &["a.mkv"]), "container=mkv, episodes=[7], kind=series, res=720p, title=Show");
        assert_eq!(t("Good Game [FitGirl Repack]", &["setup.exe"]), "kind=game, package=repack, title=Good Game");
        assert_eq!(t("1917", &["1917.mkv"]), "container=mkv, kind=movie, title=1917, year=1917");
        let s = of("Show S02 720p", &[("Show.S02E05E06.mkv", 1 << 30)]);
        assert_eq!(show(&of_file(&s, "x/Show.S02E05E06.1080p.mkv")), "container=mkv, episodes=[5 6], kind=series, res=1080p, season=2, title=Show");
    }
    #[test]
    fn says_nothing() {
        let c = |f: &str, op, v: B| Cond { field: f.into(), op, value: v };
        let hd = [c("res", Op::Least, B::str("1080p"))];
        let f = |n: &str, c: &[Cond]| unsaid(n, &[(n, 3 << 30)], c).join(" ");
        assert_eq!(f("Big Buck Bunny 2008.mkv", &hd), "res");
        assert_eq!(f("Big Buck Bunny 2008 1080p.mkv", &hd), "");
        assert_eq!(f("Big Buck Bunny 2008 720p.mkv", &hd), "");
        // one thing is not said, but another is wrong
        assert_eq!(f("Big Buck Bunny 2008.mkv", &[hd[0].clone(), c("year", Op::Is, B::Int(2010))]), "");
        assert_eq!(f("Big Buck Bunny.mkv", &[hd[0].clone(), c("year", Op::Is, B::Int(2010))]), "res year");
        // without a number a series looks like a film
        let first = [c("season", Op::Is, B::Int(1))];
        assert_eq!((f("Big Buck Bunny 2008.mkv", &first), f("Some show S02E01.mkv", &first), f("Some song.flac", &first), f("Some song.flac", &hd)), ("season".into(), "".into(), "".into(), "".into()));
    }

    #[test]
    fn conditions() {
        let c = |f: &str, op, v: B| Cond { field: f.into(), op, value: v };
        let w = c("res", Op::Least, B::str("1440p")).words().unwrap();
        assert_eq!(w, ["1440p", "2160", "2160p", "4320p", "4k", "8k", "uhd"]);
        assert_eq!(c("season", Op::Is, B::Int(1)).words(), None);
        let f = of("Film 2010 tt1234567 1080p", &[("a.mkv", 9)]);
        assert!(c("ids.imdb", Op::Is, B::str("tt1234567")).among(&f) && c("year", Op::Most, B::Int(2010)).among(&f) && !c("hdr", Op::Is, B::str("dv")).among(&f));
        assert_eq!(Cond::read(&c("res", Op::Most, B::Int(720)).encode()), Some(c("res", Op::Most, B::Int(720))));
    }
}
