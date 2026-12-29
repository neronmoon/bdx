//! Subtitles for a film out of torrents: those that lie beside it, and those beside its other versions. The index does not have
//! them (it leaves small files out), so the swarms are asked for their file lists. What is found goes to the player, and into
//! the folder next to a downloaded film.

use crate::app::App;
use crate::common::clean;
use crate::downloads::{key, Dl, St};
use crate::fetch::{safe_name, Net};
use crate::kind::Kind;
use crate::video;
use bdx_search::Hit;
use gpui_kit::Context;
use std::collections::HashSet;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Torrents of the file itself and other versions that are asked.
const OWN: usize = 12;
const VERSIONS: usize = 12;
/// Fetched without being asked for: from the film's own torrents, and from other versions when those have none.
const TAKE: usize = 3;
const TAKE_OTHER: usize = 2;
const BIG: u64 = 20 << 20;
/// Torrents asked at the same time: a home router has room for only so many connections, and the search needs them too.
static ASKING: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(3);
/// A search runs: it goes first.
pub static HOLD: AtomicBool = AtomicBool::new(false);
const ANSWER: Duration = Duration::from_secs(15);

/// Name, code for the player and the file name, and how the names of files put it.
const LANGS: &[(&str, &str, &[&str])] = &[
    ("Russian", "rus", &["rus", "ru", "russian", "русские", "русский", "рус"]), ("English", "eng", &["eng", "en", "english", "английские", "английский", "англ"]),
    ("Ukrainian", "ukr", &["ukr", "uk", "ua", "ukrainian", "українські", "українська", "укр"]), ("German", "ger", &["ger", "deu", "de", "german", "deutsch"]),
    ("French", "fre", &["fre", "fra", "fr", "french", "français", "francais"]), ("Spanish", "spa", &["spa", "es", "spanish", "español", "castellano", "latino", "latinoamericano"]),
    ("Italian", "ita", &["ita", "it", "italian", "italiano"]), ("Portuguese", "por", &["por", "pt", "pob", "portuguese", "português", "brazilian"]), ("Polish", "pol", &["pol", "pl", "polish"]),
    ("Turkish", "tur", &["tur", "tr", "turkish"]), ("Chinese", "chi", &["chi", "zho", "zh", "chs", "cht", "chinese"]), ("Japanese", "jpn", &["jpn", "ja", "jap", "japanese"]),
    ("Korean", "kor", &["kor", "ko", "korean"]), ("Arabic", "ara", &["ara", "ar", "arabic"]), ("Dutch", "dut", &["dut", "nld", "nl", "dutch"]), ("Swedish", "swe", &["swe", "sv", "swedish"]),
    ("Danish", "dan", &["dan", "da", "danish"]), ("Norwegian", "nor", &["nor", "nob", "norwegian"]), ("Finnish", "fin", &["fin", "fi", "finnish"]), ("Czech", "cze", &["cze", "ces", "cs", "czech"]),
    ("Hungarian", "hun", &["hun", "hu", "hungarian"]), ("Greek", "gre", &["gre", "ell", "greek"]), ("Romanian", "rum", &["rum", "ron", "ro", "romanian"]), ("Hebrew", "heb", &["heb", "he", "hebrew"]),
    ("Hindi", "hin", &["hin", "hindi"]), ("Thai", "tha", &["tha", "th", "thai"]), ("Vietnamese", "vie", &["vie", "vi", "vietnamese"]), ("Indonesian", "ind", &["ind", "id", "indonesian"]),
];

/// The languages of the setting, after "Auto".
pub const CHOICE: [&str; 6] = ["rus", "eng", "ukr", "ger", "fre", "spa"];

#[derive(Clone, PartialEq, Debug)]
pub enum Got { No, Coming, Here(PathBuf), Failed(String) }

#[derive(Clone, Debug)]
pub struct Sub {
    pub ih: String,
    pub fi: u32,
    pub len: u64,
    pub name: String,
    /// Its place in LANGS.
    lang: Option<usize>,
    forced: bool,
    deaf: bool,
    /// From a torrent that has this very file; otherwise it was made for another version and may be out of step.
    pub own: bool,
    pub got: Got,
    /// Clicked: switch it on in the player, or put it into the folder.
    show: bool,
    keep: bool,
    placed: bool,
}

impl Sub {
    pub fn label(&self) -> String {
        let mut s = self.lang.map_or_else(|| clean(&self.name), |l| LANGS[l].0.to_string());
        if self.forced { s += ", forced"; }
        if self.deaf { s += ", for the deaf"; }
        if !self.own { s += ", from another version"; }
        s
    }
    fn code(&self) -> &'static str { self.lang.map_or("und", |l| LANGS[l].1) }

    /// The best first: the wanted language, English, one that is not named, the others.
    fn rank(&self, want: &str) -> (u8, bool, bool, bool, usize) {
        let l = match self.code() { c if c == want => 0, "eng" => 1, "und" => 2, _ => 3 };
        (l, !self.own, self.forced, self.deaf, self.lang.unwrap_or(0))
    }
}

/// What is known about the subtitles of one film.
#[derive(Default)]
pub struct Film {
    pub subs: Vec<Sub>,
    /// Torrents asked so far, and how many of them have not answered yet.
    asked: HashSet<String>,
    pub open: usize,
    /// Good ones were found: those not asked yet need not be.
    enough: Arc<AtomicBool>,
    /// All torrents were asked, not only the first.
    pub wide: bool,
}


impl Film {
    pub fn torrents(&self) -> usize { self.asked.len() }
    pub fn coming(&self) -> bool { self.subs.iter().any(|s| s.got == Got::Coming) }

    fn add(&mut self, new: Vec<Sub>, want: &str) {
        for s in new { if !self.subs.iter().any(|x| x.len == s.len && x.lang == s.lang && x.name == s.name) { self.subs.push(s); } }
        self.subs.sort_by_key(|s| s.rank(want));
        let n = |own: bool| self.subs.iter().filter(|s| s.own == own && s.code() == want && !s.forced).count();
        if n(true) > 0 || n(false) >= 3 { self.enough.store(true, Relaxed); }
    }

    /// Which to fetch now without being asked.
    fn next(&self, want: &str) -> Vec<usize> {
        if !self.wide { return vec![]; }
        let fit = |s: &Sub| s.rank(want).0 < 3 && !matches!(s.got, Got::Failed(_));
        let pick = |own: bool, most: usize| {
            let had = self.subs.iter().filter(|s| s.own == own && matches!(s.got, Got::Coming | Got::Here(_))).count();
            self.subs.iter().enumerate().filter(|(_, s)| s.own == own && s.got == Got::No && fit(s)).map(|x| x.0).take(most.saturating_sub(had)).collect::<Vec<_>>()
        };
        if self.subs.iter().any(|s| s.own && fit(s)) { pick(true, TAKE) } else if self.open == 0 { pick(false, TAKE_OTHER) } else { vec![] }
    }
}

/// Only a torrent with several files can have subtitles; those with one are named like the file. The liveliest first.
fn with_more_files(mut v: Vec<Hit>) -> Vec<Hit> {
    v.retain(|h| h.torrent != h.name);
    v.sort_by_key(|h| std::cmp::Reverse(h.peers));
    v
}

/// Names a film: its first torrent may change while more results come in.
pub fn film_key(h: &Hit) -> (String, u64) { (h.name.clone(), h.size) }

fn split(p: &str) -> (&str, &str) { p.rsplit_once('/').unwrap_or(("", p)) }
fn stem(name: &str) -> String { name.rsplit_once('.').map_or(name, |x| x.0).to_lowercase() }
fn is_sub(p: &str) -> bool { matches!(video::ext_of(p).as_str(), "srt" | "ass" | "ssa" | "vtt") }

/// The files of a torrent (path, size) that are subtitles of the film at `at`.
fn beside(files: &[(&str, u64)], at: usize) -> Vec<usize> {
    let Some((film, size)) = files.get(at) else { return vec![] };
    let (dir, name) = split(film);
    let (me, ep) = (stem(name), video::episode(name));
    let under = |p: &str| dir.is_empty() || p.strip_prefix(dir).is_some_and(|r| r.starts_with('/'));
    // alone in its folder: all subtitles there are its own
    let alone = !files.iter().enumerate().any(|(i, f)| i != at && under(f.0) && video::is_video(f.0) && f.1 > size / 10);
    files.iter().enumerate().filter(|(_, f)| is_sub(f.0) && f.1 > 200 && f.1 < BIG).filter(|(_, f)| {
        let (d, n) = split(f.0);
        stem(n).starts_with(&me) || d.rsplit('/').any(|x| x.to_lowercase() == me) || ep.is_some() && video::episode(n) == ep || alone && under(f.0)
    }).map(|x| x.0).collect()
}

/// Language, forced, for the deaf: from the path of the subtitles, without what they share with the film.
fn read_name(path: &str, film: &str) -> (Option<usize>, bool, bool) {
    let (dir, name) = split(path);
    let (me, all) = (stem(split(film).1), stem(name));
    let rest = all.strip_prefix(&me);
    let words = |s: &str| s.to_lowercase().split(|c: char| !c.is_alphanumeric()).filter(|w| !w.is_empty()).map(str::to_string).collect::<Vec<_>>();
    let ws = words(rest.unwrap_or(&all));
    // two letters may be a word of the title
    let short = rest.is_some() || ws.len() <= 3;
    let find = |ws: &[String], short: bool| ws.iter().rev().find_map(|w| LANGS.iter().position(|l| l.2.contains(&w.as_str())).filter(|_| short || w.chars().count() > 2));
    let lang = find(&ws, short).or_else(|| find(&words(split(dir).1), false).filter(|_| !dir.is_empty() && dir != split(film).0));
    let has = |v: &[&str]| ws.iter().any(|w| v.contains(&w.as_str()));
    (lang, has(&["forced", "форсированные", "форс", "надписи"]), has(&["sdh", "cc", "hi"]))
}

/// The language of a text nobody named, when it is Russian, Ukrainian or English.
fn guess(b: &[u8]) -> Option<usize> {
    let (ru, en, uk) = (Some(0), Some(1), Some(2));
    let words: Vec<&[u8]> = b.split(|c| !c.is_ascii_alphabetic() && *c < 0x80).filter(|w| w.len() > 1).collect();
    if words.iter().filter(|w| ["the", "you", "and", "that", "what", "is"].iter().any(|e| w.eq_ignore_ascii_case(e.as_bytes()))).count() > words.len().max(100) / 14 { return en; }
    match std::str::from_utf8(b) {
        Ok(t) => {
            let n = |f: fn(char) -> bool| t.chars().filter(|c| f(*c)).count();
            let cyr = n(|c| ('\u{400}'..'\u{500}').contains(&c));
            if cyr < 50 || cyr < n(|c| c.is_ascii_alphabetic()) { None } else if n(|c| "іїєґІЇЄҐ".contains(c)) > cyr / 50 { uk } else { ru }
        }
        // windows-1251: letters are the upper half
        Err(_) => (b.iter().filter(|c| **c >= 0xc0).count() > b.iter().filter(|c| c.is_ascii_alphabetic()).count().max(50)).then_some(0),
    }
}

/// Reads the file from its swarm. Not for the UI thread.
fn fetch(net: &Net, s: &Sub) -> Result<(PathBuf, Option<usize>), String> {
    let ih = bt::unhex(&s.ih).ok_or("bad infohash")?;
    let r = (|| {
        let e = |e: std::io::Error| if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut) { "nobody has sent them".to_string() } else { e.to_string() };
        let host = format!("127.0.0.1:{}", net.port);
        let mut c = std::net::TcpStream::connect(&host).map_err(e)?;
        c.set_read_timeout(Some(Duration::from_secs(60))).map_err(e)?;
        write!(c, "GET /stream/{}/{} HTTP/1.1\r\nHost: {host}\r\nRange: bytes=0-{}\r\nConnection: close\r\n\r\n", s.ih, s.fi, s.len - 1).map_err(e)?;
        let (mut b, mut x, t) = (vec![], vec![0u8; 64 << 10], Instant::now());
        // the connection may stay open after the last byte
        let body = loop {
            if let Some(i) = b.windows(4).position(|w| w == b"\r\n\r\n") {
                if !b.starts_with(b"HTTP/1.1 2") { return Err("the torrent did not give them".into()); }
                if b.len() as u64 >= i as u64 + 4 + s.len { break b.split_off(i + 4); }
            }
            let n = c.read(&mut x).map_err(e)?;
            if n == 0 || t.elapsed() > Duration::from_secs(120) { return Err("nobody has sent all of them".into()); }
            b.extend_from_slice(&x[..n]);
        };
        // UTF-16 has a zero in every other byte
        let text: Vec<u8> = body.iter().take(200_000).copied().filter(|c| *c != 0).collect();
        if !["-->", "[Script Info]", "[Events]", "WEBVTT"].iter().any(|m| text.windows(m.len()).any(|w| w == m.as_bytes())) { return Err("the file is not subtitles".into()); }
        let dir = net.cache.join("subs");
        std::fs::create_dir_all(&dir).map_err(e)?;
        let to = dir.join(format!("{}-{}.{}", s.ih, s.fi, video::ext_of(&s.name)));
        std::fs::write(&to, &body).map_err(e)?;
        Ok((to, s.lang.or_else(|| guess(&body))))
    })();
    net.bt.release(&ih, s.fi as usize);
    r
}

/// dir/film.rus.srt, or film.rus.2.srt when there is one already.
fn beside_film(film: &Path, s: &Sub) -> PathBuf {
    let name = film.file_stem().unwrap_or_default().to_string_lossy();
    let tag = format!("{}{}", if s.lang.is_some() { format!(".{}", s.code()) } else { String::new() }, if s.forced { ".forced" } else { "" });
    let ext = video::ext_of(&s.name);
    (1..).map(|i| film.with_file_name(if i == 1 { format!("{name}{tag}.{ext}") } else { format!("{name}{tag}.{i}.{ext}") })).find(|p| !p.exists()).unwrap()
}

impl App {
    /// The language wanted most, for a film of this name.
    fn tongue(&self, h: &Hit) -> &'static str {
        match self.set.get("sub-lang") as usize {
            0 if h.name.chars().chain(h.torrent.chars()).any(|c| ('\u{400}'..'\u{500}').contains(&c)) => "rus",
            0 => "eng",
            n => CHOICE[n - 1],
        }
    }

    pub fn film(&self, h: &Hit) -> Option<&Film> { self.films.get(&film_key(h)) }
    pub fn wants_subs(&self, h: &Hit) -> bool { self.set.on("subs") && Kind::of(&h.name) == Kind::Video }

    /// Asks one torrent what subtitles it has for its file `fi`.
    fn ask_subs(&mut self, h: &Hit, ih: String, fi: u32, own: bool, cx: &mut Context<Self>) {
        let (k, want, net) = (film_key(h), self.tongue(h), self.net.clone());
        let film = self.films.entry(k).or_default();
        if !film.asked.insert(ih.clone()) { return; }
        film.open += 1;
        let (h, enough) = (h.clone(), film.enough.clone());
        self.job(cx, move || {
            let Some(id) = bt::unhex(&ih) else { return vec![] };
            let info = net.rt.block_on(async {
                let _turn = ASKING.acquire().await.ok()?;
                for _ in 0..150 { if !HOLD.load(Relaxed) { break; } tokio::time::sleep(Duration::from_millis(200)).await; }
                if enough.load(Relaxed) { return None; }
                net.bt.peek(id).wait_info(ANSWER).await
            });
            let Some(i) = info else { return vec![] };
            let files: Vec<(&str, u64)> = i.files.iter().map(|f| (f.path.as_str(), f.len)).collect();
            beside(&files, fi as usize).into_iter().map(|n| {
                let (path, len) = files[n];
                let (lang, forced, deaf) = read_name(path, files[fi as usize].0);
                // too short for a whole film: only what is written on the screen
                let forced = forced || len < 12_000 && files[fi as usize].1 > 600 << 20;
                Sub { ih: ih.clone(), fi: n as u32, len, name: split(path).1.to_string(), lang, forced, deaf, own, got: Got::No, show: false, keep: false, placed: false }
            }).collect()
        }, move |me, new, cx| {
            if let Some(f) = me.films.get_mut(&film_key(&h)) { f.open -= 1; f.add(new, want); }
            me.take_subs(&h, cx);
        });
    }

    /// The first torrent of the selected film: its file list is asked for anyway.
    pub fn glance_subs(&mut self, h: &Hit, cx: &mut Context<Self>) {
        if !self.wants_subs(h) { return; }
        if let Some((ih, fi)) = key(h).cloned() { self.ask_subs(h, ih, fi, true, cx); }
    }

    /// All torrents of the film and of its other versions.
    pub fn find_subs(&mut self, h: &Hit, cx: &mut Context<Self>) {
        let f = self.films.entry(film_key(h)).or_default();
        if std::mem::replace(&mut f.wide, true) { return; }
        f.open += 1;
        for (ih, fi) in h.torrents.iter().take(OWN).cloned() { self.ask_subs(h, ih, fi, true, cx); }
        let (h, among) = (h.clone(), self.shown.iter().take(3000).cloned().collect::<Vec<_>>());
        let h2 = h.clone();
        self.job(cx, move || with_more_files(crate::detail::same_film(&h2, &among).into_iter().map(|v| v.hit).collect()), move |me, v, cx| {
            for (ih, fi) in v.iter().filter_map(|h| key(h).cloned()).take(VERSIONS) { me.ask_subs(&h, ih, fi, false, cx); }
            if let Some(f) = me.films.get_mut(&film_key(&h)) { f.open -= 1; }
            me.take_subs(&h, cx);
        });
    }

    fn take_subs(&mut self, h: &Hit, cx: &mut Context<Self>) {
        let want = self.tongue(h);
        for i in self.film(h).map_or(vec![], |f| f.next(want)) { self.fetch_sub(h, i, cx); }
    }

    fn fetch_sub(&mut self, h: &Hit, i: usize, cx: &mut Context<Self>) {
        let Some(s) = self.films.get_mut(&film_key(h)).and_then(|f| f.subs.get_mut(i)) else { return };
        s.got = Got::Coming;
        let (s, h, net) = (s.clone(), h.clone(), self.net.clone());
        let id = (s.ih.clone(), s.fi);
        self.job(cx, move || fetch(&net, &s), move |me, r, cx| {
            let want = me.tongue(&h);
            let Some(f) = me.films.get_mut(&film_key(&h)) else { return };
            if let Some(s) = f.subs.iter_mut().find(|s| (&s.ih, s.fi) == (&id.0, id.1)) {
                match r { Ok((p, lang)) => { s.got = Got::Here(p); s.lang = lang; } Err(e) => { if s.show || s.keep { me.msg = format!("no subtitles: {e}"); } s.got = Got::Failed(e); } }
            }
            f.subs.sort_by_key(|s| s.rank(want));
            me.hand_subs(&h);
            // another one instead of what failed
            me.take_subs(&h, cx);
        });
    }

    /// A click on a line of the list: on or off in the player; without a player, into the folder.
    pub fn click_sub(&mut self, h: &Hit, i: usize, cx: &mut Context<Self>) {
        let playing = self.streams.iter().find(|s| key(&s.hit) == key(h) && s.player().end.is_none());
        let Some(s) = self.films.get_mut(&film_key(h)).and_then(|f| f.subs.get_mut(i)) else { return };
        if let (Some(p), Got::Here(f)) = (playing, &s.got) { if p.player().sub.as_deref() == f.to_str() { p.hide_sub(); return; } }
        if playing.is_some() { s.show = true; } else { s.keep = true; }
        match s.got { Got::Here(_) => self.hand_subs(h), Got::Coming => {} _ => self.fetch_sub(h, i, cx) }
        cx.notify();
    }

    /// Gives the subtitles that are here to the player and to the folder.
    pub fn hand_subs(&mut self, h: &Hit) {
        let Some(k) = key(h) else { return };
        let (by_itself, want) = (self.set.get("subs") == 2, self.tongue(h));
        let Some(film) = self.films.get_mut(&film_key(h)) else { return };
        let mut wrote = false;
        for s in &mut film.subs {
            let Got::Here(from) = &s.got else { continue };
            for p in self.streams.iter().filter(|p| key(&p.hit) == Some(k)) {
                let first = by_itself && p.no_subs() && s.own && !s.forced && (s.code() == want || s.lang.is_none());
                p.give_sub(from, &s.label(), s.code(), s.show || first);
            }
            s.show = false;
            let done = self.dls.iter_mut().find(|d| key(&d.hit) == Some(k));
            let film = match done.as_ref().map(|d| &d.st) { Some(St::Done(p)) if !s.placed || s.keep => Some(p.clone()), _ if s.keep => Some(self.dir.join(safe_name(&h.name))), _ => None };
            let Some(film) = film else { continue };
            let to = beside_film(&film, s);
            let asked = std::mem::take(&mut s.keep);
            if s.placed && !asked { continue; }
            match std::fs::create_dir_all(film.parent().unwrap_or(Path::new("."))).and_then(|_| std::fs::copy(from, &to)) {
                Ok(_) => { s.placed = true; wrote = true; if asked { self.msg = format!("saved {}", to.display()); } if let Some(d) = done { d.subs.push(to); } }
                Err(e) => self.msg = format!("subtitles were not saved: {e}"),
            }
        }
        if wrote { self.save(); }
    }

    /// Looks for subtitles of everything that plays or downloads, and gives new players what is here.
    pub fn tick_subs(&mut self, cx: &mut Context<Self>) {
        if !self.set.on("subs") { return; }
        let hits: Vec<Hit> = self.streams.iter().map(|s| &s.hit).chain(self.dls.iter().filter(|d| Dl::active(d)).map(|d| &d.hit)).filter(|h| Kind::of(&h.name) == Kind::Video).cloned().collect();
        for h in hits { self.find_subs(&h, cx); self.hand_subs(&h); }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(files: &[(&str, u64)], at: usize) -> Vec<String> { beside(files, at).into_iter().map(|i| files[i].0.to_string()).collect() }

    #[test]
    fn the_right_files_belong_to_a_film() {
        let g = 1 << 30;
        // alone in the torrent
        let one = [("Dune/Dune.2021.mkv", g), ("Dune/Subs/2_English.srt", 90_000), ("Dune/Subs/3_Rus.forced.srt", 9_000), ("Dune/poster.jpg", 9_000), ("Dune/Sample/sample.mkv", 1 << 20)];
        assert_eq!(names(&one, 0), ["Dune/Subs/2_English.srt", "Dune/Subs/3_Rus.forced.srt"]);
        // a season
        let s = [("S/Show.S01E01.mkv", g), ("S/Show.S01E02.mkv", g), ("S/Subs/Show.S01E01/2_English.srt", 9_000), ("S/Subs/Show.S01E02/2_English.srt", 9_000), ("S/rus/1x02 name.srt", 9_000), ("S/Show.S01E02.en.srt", 9_000)];
        assert_eq!(names(&s, 1), ["S/Subs/Show.S01E02/2_English.srt", "S/rus/1x02 name.srt", "S/Show.S01E02.en.srt"]);
        // a collection: only the folder of the film
        let c = [("All/1/Alien.mkv", g), ("All/1/Alien.srt", 9_000), ("All/2/Aliens.mkv", g), ("All/2/ru.srt", 9_000), ("All/readme.srt", 9_000)];
        assert_eq!((names(&c, 0), names(&c, 2)), (vec!["All/1/Alien.srt".to_string()], vec!["All/2/ru.srt".to_string()]));
        assert_eq!(names(&[("a.mkv", g), ("a.srt", 9_000), ("a.sub", 9_000), ("b.srt", 100)], 0), ["a.srt"]);
        assert!(names(&one, 9).is_empty());
    }

    #[test]
    fn torrents_of_one_file_are_not_asked() {
        let h = |name: &str, torrent: &str, peers| Hit { name: name.into(), size: 1, peers, torrent: torrent.into(), fuzzy: false, torrents: vec![] };
        let v = with_more_files(vec![h("a.mkv", "a.mkv", 9), h("b.mkv", "b", 2), h("c.mkv", "c", 5)]);
        assert_eq!(v.iter().map(|h| h.name.as_str()).collect::<Vec<_>>(), ["c.mkv", "b.mkv"]);
    }

    #[test]
    fn a_name_tells_the_language() {
        let f = |p: &str| { let (l, forced, deaf) = read_name(p, "F/El Camino.2019.mkv"); (l.map_or("-", |l| LANGS[l].1), forced, deaf) };
        assert_eq!(f("F/El Camino.2019.ru.forced.srt"), ("rus", true, false));
        assert_eq!(f("F/El Camino.2019.eng.SDH.srt"), ("eng", false, true));
        assert_eq!(f("F/Subs/2_English.srt"), ("eng", false, false));
        assert_eq!(f("F/Subs/Rus/El Camino.2019.srt"), ("rus", false, false));
        assert_eq!(f("F/El Camino.2019.srt"), ("-", false, false));
        assert_eq!(f("F/it was the de facto end of all that.srt"), ("-", false, false));
        for l in LANGS { assert!(CHOICE.iter().all(|c| LANGS.iter().any(|l| l.1 == *c)) && l.2.contains(&l.1)); }
        assert_eq!((LANGS[0].1, LANGS[2].1), ("rus", "ukr"));
    }

    #[test]
    fn a_text_tells_the_language() {
        let ru = "Привет, как дела? Всё хорошо. ".repeat(9);
        let cp1251: Vec<u8> = ru.chars().map(|c| match c { 'А'..='я' => (c as u32 - 0x410 + 0xc0) as u8, 'ё' => 0xb8, c => c as u8 }).collect();
        assert_eq!((guess(ru.as_bytes()), guess(&cp1251)), (Some(0), Some(0)));
        assert_eq!(guess("Привіт, як справи? Її немає. ".repeat(9).as_bytes()), Some(2));
        assert_eq!(guess("I know what you did, and that is the end of it. ".repeat(9).as_bytes()), Some(1));
        assert_eq!(guess("Hallo, wie geht es dir? Das ist alles, was ich weiß. ".repeat(9).as_bytes()), None);
    }

    #[test]
    fn a_few_are_fetched_by_themselves() {
        let s = |code: &str, own: bool| Sub { ih: String::new(), fi: 0, len: 1, name: format!("{code}{own}"), lang: LANGS.iter().position(|l| l.1 == code), forced: false, deaf: false, own, got: Got::No, show: false, keep: false, placed: false };
        let mut f = Film { open: 1, ..Film::default() };
        f.add(vec![s("ita", true), s("eng", true), s("rus", false), s("rus", true)], "rus");
        assert_eq!(f.subs.iter().map(|s| (s.code(), s.own)).collect::<Vec<_>>(), [("rus", true), ("rus", false), ("eng", true), ("ita", true)]);
        assert!(f.next("rus").is_empty());
        f.wide = true;
        assert_eq!(f.next("rus"), [0, 2]);
        // none of its own: one from another version, once all have answered
        f.subs.retain(|s| !s.own);
        assert!(f.next("rus").is_empty());
        f.open = 0;
        assert_eq!(f.next("rus"), [0]);
        f.subs[0].got = Got::Coming;
        assert!(f.next("rus").is_empty() && f.coming());
    }
}
