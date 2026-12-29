//! What the files of an author say about themselves: tracks, sizes of the picture, tags. Only headers are read.
use crate::make::walk;
use anyhow::{ensure, Context, Result};
use bdx_index::bencode::B;
use bdx_index::text;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

/// A header larger than this is not read.
const MOST: u64 = 64 << 20;
/// Music files that are opened.
const TRACKS: usize = 200;

type Pairs = Vec<(&'static str, B)>;

fn take(f: &mut File, at: u64, n: u64) -> Option<Vec<u8>> {
    if n > MOST { return None; }
    f.seek(SeekFrom::Start(at)).ok()?;
    let mut b = vec![];
    f.take(n).read_to_end(&mut b).ok()?;
    (b.len() as u64 == n).then_some(b)
}

fn uint(b: &[u8]) -> u64 { b.iter().take(8).fold(0, |a, x| a << 8 | *x as u64) }
fn float(b: &[u8]) -> f64 { match b.len() { 4 => f32::from_be_bytes(b.try_into().unwrap()) as f64, 8 => f64::from_be_bytes(b.try_into().unwrap()), _ => 0.0 } }

/// ISO 639: two letters where there are two.
fn lang(l: &str) -> Option<String> {
    const L: &str = "rus ru eng en ukr uk bel be fre fr fra fr ger de deu de spa es ita it por pt pol pl jpn ja chi zh zho zh kor ko tur tr ara ar heb he hin hi cze cs ces cs slo sk slk sk hun hu rum ro ron ro bul bg srp sr hrv hr gre el ell el swe sv nor no nob nb dan da fin fi dut nl nld nl est et lav lv lit lt kaz kk geo ka kat ka arm hy hye hy tha th vie vi ind id per fa fas fa";
    let l = l.trim_matches('\0').split('-').next()?.to_ascii_lowercase();
    if l.is_empty() || l == "und" || l.len() > 3 { return None; }
    let v: Vec<&str> = L.split(' ').collect();
    Some(v.chunks(2).find(|c| c[0] == l).map_or(l, |c| c[1].into()))
}

/// The name of a size: films are cut from above and below, so the width counts too.
fn res(w: u64, h: u64) -> &'static str {
    let (w, h) = (w.max(h), w.min(h));
    match (w, h) { _ if w > 5000 || h > 2400 => "4320p", _ if w > 2900 || h > 1500 => "2160p", _ if w > 2000 || h > 1100 => "1440p", _ if w > 1400 || h > 760 => "1080p", _ if w > 1100 || h > 600 => "720p", _ if h > 500 => "576p", _ => "480p" }
}

#[derive(Default)]
struct Track { kind: u8, codec: &'static str, lang: Option<String>, name: String, w: u64, h: u64, channels: u64, bits: u64, transfer: u64, dv: bool, forced: bool, sdh: bool, frame: u64, atmos: bool }

/// Fields of a film out of its tracks.
fn film(tracks: &[Track], minutes: f64) -> Pairs {
    let mut o: Pairs = vec![];
    if let Some(v) = tracks.iter().filter(|t| t.kind == 1 && t.w > 0).max_by_key(|t| t.w * t.h) {
        o.push(("res", B::str(res(v.w, v.h))));
        if !v.codec.is_empty() { o.push(("vcodec", B::str(v.codec))); }
        if v.bits > 0 { o.push(("bitdepth", B::Int(v.bits as i64))); }
        if v.frame > 0 { let f = 1e9 / v.frame as f64; if (1.0..1000.0).contains(&f) { let r = (f * 1000.0).round() as i64; o.push(("fps", if r % 1000 == 0 { B::Int(r / 1000) } else { B::str(format!("{:.3}", f).trim_end_matches('0')) })); } }
        let mut h = vec![];
        if v.dv { h.push(B::str("dv")); }
        match v.transfer { 16 => h.push(B::str("hdr10")), 18 => h.push(B::str("hlg")), _ => {} }
        if !h.is_empty() { o.push(("hdr", B::List(h))); }
    }
    if minutes >= 1.0 { o.push(("duration", B::Int(minutes.round() as i64))); }
    let common = |t: &Track| { let mut b = B::dict([]); if let Some(l) = &t.lang { b.set("lang", B::str(l)); } if !t.name.is_empty() { b.set("title", B::str(t.name.chars().take(200).collect::<String>())); } b };
    let a: Vec<B> = tracks.iter().filter(|t| t.kind == 2).take(40).map(|t| {
        let mut b = common(t);
        if !t.codec.is_empty() { b.set("codec", B::str(t.codec)); }
        match t.channels { 0 => {} 1 => b.set("channels", B::str("1.0")), 2 => b.set("channels", B::str("2.0")), 3..=5 => b.set("channels", B::str(format!("{}.0", t.channels))), n => b.set("channels", B::str(format!("{}.1", n - 1))) }
        if t.atmos { b.set("atmos", B::Int(1)); }
        b
    }).collect();
    if !a.is_empty() { o.push(("audio", B::List(a))); }
    let s: Vec<B> = tracks.iter().filter(|t| t.kind == 17).take(80).map(|t| {
        let mut b = common(t);
        b.set("place", B::str("inside"));
        if !t.codec.is_empty() { b.set("format", B::str(t.codec)); }
        if t.forced { b.set("type", B::str("forced")); } else if t.sdh { b.set("type", B::str("sdh")); }
        b
    }).collect();
    if !s.is_empty() { o.push(("subs", B::List(s))); }
    o
}

/// Bits of a sample, from the setup data of the codec.
fn depth(codec: &str, b: &[u8]) -> u64 {
    match codec {
        "hevc" if b.len() > 17 => 8 + (b[17] & 7) as u64,
        "h264" if b.len() > 1 => if b[1] == 110 { 10 } else { 8 },
        "av1" if b.len() > 2 => if b[2] & 0x40 != 0 { 10 } else { 8 },
        _ => 0,
    }
}

// ---- Matroska

/// The number and the length of an element, and how many bytes they take. An unknown length is u64::MAX.
fn head(b: &[u8]) -> Option<(u32, u64, usize)> {
    let n = b.first()?.leading_zeros() as usize + 1;
    if n > 4 || b.len() <= n { return None; }
    let id = uint(&b[..n]) as u32;
    let k = b[n].leading_zeros() as usize + 1;
    if k > 8 || b.len() < n + k { return None; }
    let raw = uint(&b[n..n + k]) & ((1u64 << (7 * k)) - 1);
    Some((id, if raw == (1u64 << (7 * k)) - 1 { u64::MAX } else { raw }, n + k))
}

fn elements(b: &[u8]) -> Vec<(u32, &[u8])> {
    let (mut v, mut b) = (vec![], b);
    while let Some((id, len, n)) = head(b) {
        let Some(x) = usize::try_from(len).ok().and_then(|l| b[n..].get(..l)) else { break };
        v.push((id, x));
        b = &b[n + x.len()..];
    }
    v
}

fn matroska(f: &mut File, size: u64) -> Option<Pairs> {
    let next = |f: &mut File, at: u64| -> Option<(u32, u64, u64)> { let b = take(f, at, 12.min(size.checked_sub(at)?))?; let (id, len, n) = head(&b)?; Some((id, len, at + n as u64)) };
    let (id, len, at) = next(f, 0)?;
    if id != 0x1A45DFA3 { return None; }
    let (id, _, mut at) = next(f, at.checked_add(len)?)?;
    if id != 0x18538067 { return None; }
    let (mut tracks, mut minutes) = (vec![], 0.0);
    for _ in 0..200 {
        let Some((id, len, body)) = next(f, at) else { break };
        // what follows the first cluster is the film itself
        if id == 0x1F43B675 { break; }
        if id == 0x1549A966 {
            let b = take(f, body, len)?;
            let (mut scale, mut long) = (1_000_000, 0.0);
            for (i, x) in elements(&b) { match i { 0x2AD7B1 => scale = uint(x), 0x4489 => long = float(x), _ => {} } }
            minutes = long * scale as f64 / 6e10;
        }
        if id == 0x1654AE6B {
            let b = take(f, body, len)?;
            for (i, x) in elements(&b) { if i == 0xAE { tracks.push(entry(x)); } }
        }
        at = body.checked_add(len)?;
    }
    Some(film(&tracks, minutes))
}

fn entry(b: &[u8]) -> Track {
    // English is what the format means by silence
    let mut t = Track { lang: Some("en".into()), ..Default::default() };
    let (mut codec, mut private) = (String::new(), &b[..0]);
    let s = |x: &[u8]| String::from_utf8_lossy(x).trim_end_matches('\0').to_string();
    let mut better = false;
    for (i, x) in elements(b) {
        match i {
            0x83 => t.kind = uint(x) as u8,
            0x86 => codec = s(x),
            0x22B59C if !better => t.lang = lang(&s(x)),
            0x22B59D => { t.lang = lang(&s(x)); better = true; }
            0x536E => t.name = s(x),
            0x55AA => t.forced = uint(x) == 1,
            0x55AB => t.sdh = uint(x) == 1,
            0x23E383 => t.frame = uint(x),
            0x63A2 => private = x,
            0x41E4 => t.dv |= elements(x).iter().any(|e| e.0 == 0x41E7 && matches!(&uint(e.1).to_be_bytes()[4..], b"dvcC" | b"dvvC" | b"dvwC")),
            0xE0 => for (i, x) in elements(x) { match i { 0xB0 => t.w = uint(x), 0xBA => t.h = uint(x), 0x55B0 => for (i, x) in elements(x) { if i == 0x55BA { t.transfer = uint(x); } }, _ => {} } },
            0xE1 => for (i, x) in elements(x) { if i == 0x9F { t.channels = uint(x); } },
            _ => {}
        }
    }
    if t.kind == 2 && t.channels == 0 { t.channels = 1; }
    t.codec = match &codec[..] {
        "V_MPEGH/ISO/HEVC" => "hevc", "V_MPEG4/ISO/AVC" => "h264", "V_AV1" => "av1", "V_VP9" => "vp9", "V_MPEG2" => "mpeg2", c if c.starts_with("V_MPEG4") => "mpeg4",
        "V_MS/VFW/FOURCC" => match private.get(16..20) { Some(b"WVC1") => "vc1", Some(b"XVID" | b"DIVX" | b"DX50") => "mpeg4", Some(b"H264" | b"avc1") => "h264", _ => "" },
        "A_AC3" => "ac3", "A_EAC3" => "eac3", "A_TRUEHD" => "truehd", "A_FLAC" => "flac", "A_OPUS" => "opus", "A_MPEG/L3" => "mp3", c if c.starts_with("A_AAC") => "aac", c if c.starts_with("A_DTS") => if t.name.contains("MA") || t.name.contains("HD") || c.len() > 5 { "dts-hd" } else { "dts" }, c if c.starts_with("A_PCM") => "pcm",
        "S_TEXT/UTF8" => "srt", "S_TEXT/ASS" | "S_TEXT/SSA" | "S_ASS" | "S_SSA" => "ass", "S_HDMV/PGS" => "pgs", "S_VOBSUB" => "vobsub", "S_TEXT/WEBVTT" | "D_WEBVTT/SUBTITLES" => "webvtt",
        _ => "",
    };
    // nothing in the header says it surely; those who made the file usually do
    t.atmos = t.kind == 2 && t.name.to_lowercase().contains("atmos");
    t.bits = depth(t.codec, private);
    t
}

// ---- MP4

fn boxes(b: &[u8]) -> Vec<(&[u8], &[u8])> {
    let (mut v, mut b) = (vec![], b);
    while b.len() >= 8 {
        let (n, h) = match uint(&b[..4]) { 1 if b.len() >= 16 => (uint(&b[8..16]), 16), 0 => (b.len() as u64, 8), n => (n, 8) };
        let Some(x) = usize::try_from(n).ok().filter(|n| *n >= h).and_then(|n| b.get(h..n)) else { break };
        v.push((&b[4..8], x));
        b = &b[h + x.len()..];
    }
    v
}
fn inner<'a>(b: &'a [u8], path: &[&[u8; 4]]) -> Option<&'a [u8]> { path.iter().try_fold(b, |b, p| boxes(b).into_iter().find(|x| x.0 == &p[..]).map(|x| x.1)) }

fn mp4(f: &mut File, size: u64) -> Option<Pairs> {
    let (mut at, mut moov, mut ok) = (0, None, false);
    // the table may stand after the film
    for _ in 0..1000 {
        if at + 8 > size { break; }
        let b = take(f, at, 16.min(size - at))?;
        let n = match uint(&b[..4]) { 1 if b.len() == 16 => uint(&b[8..]), 0 => size - at, n => n };
        if n < 8 { break; }
        ok |= &b[4..8] == b"ftyp";
        if &b[4..8] == b"moov" { moov = take(f, at + 8, n - 8); break; }
        at = at.checked_add(n)?;
    }
    if !ok { return None; }
    let moov = moov?;
    // scale and length of a header, which has two sizes
    let time = |b: &[u8]| -> Option<(u64, u64)> { if *b.first()? == 1 { Some((uint(b.get(20..24)?), uint(b.get(24..32)?))) } else { Some((uint(b.get(12..16)?), uint(b.get(16..20)?))) } };
    let minutes = inner(&moov, &[b"mvhd"]).and_then(time).filter(|t| t.0 > 0).map_or(0.0, |(s, d)| d as f64 / s as f64 / 60.0);
    let mut tracks = vec![];
    for (n, trak) in boxes(&moov) { if n == b"trak" { if let Some(t) = trak_of(trak) { tracks.push(t); } } }
    Some(film(&tracks, minutes))
}

fn trak_of(b: &[u8]) -> Option<Track> {
    let mut t = Track::default();
    let mdia = inner(b, &[b"mdia"])?;
    let h = inner(mdia, &[b"mdhd"])?;
    let at = if h[0] == 1 { 32 } else { 20 };
    let l = uint(h.get(at..at + 2)?);
    t.lang = lang(&[10, 5, 0].iter().map(|s| ((l >> s & 31) as u8 + 0x60) as char).collect::<String>());
    t.kind = match inner(mdia, &[b"hdlr"])?.get(8..12)? { b"vide" => 1, b"soun" => 2, b"sbtl" | b"subt" | b"text" => 17, _ => return None };
    let stbl = inner(mdia, &[b"minf", b"stbl"])?;
    let (name, e) = *boxes(inner(stbl, &[b"stsd"])?.get(8..)?).first()?;
    t.codec = match name { b"avc1" | b"avc3" => "h264", b"hvc1" | b"hev1" | b"dvh1" | b"dvhe" => "hevc", b"av01" => "av1", b"vp09" => "vp9", b"mp4v" => "mpeg4", b"mp4a" => "aac", b"ac-3" => "ac3", b"ec-3" => "eac3", b"Opus" => "opus", b"fLaC" => "flac", b"dtsc" => "dts", b"wvtt" => "webvtt", _ => "" };
    if t.kind == 1 {
        (t.w, t.h) = (uint(e.get(24..26)?), uint(e.get(26..28)?));
        for (n, x) in boxes(e.get(78..).unwrap_or(b"")) {
            match n { b"hvcC" | b"avcC" | b"av1C" => t.bits = depth(t.codec, x), b"dvcC" | b"dvvC" => t.dv = true, b"colr" if x.starts_with(b"nclx") => t.transfer = uint(x.get(6..8).unwrap_or(b"")), _ => {} }
        }
        // how long one frame is shown, when all are the same
        if let (Some(s), Some(x)) = (inner(stbl, &[b"stts"]), Some(uint(h.get(if h[0] == 1 { 20..24 } else { 12..16 })?)).filter(|x| *x > 0)) {
            // [count, length] each; the last frame may differ
            if let Some(d) = s.get(8..).unwrap_or(b"").chunks_exact(8).max_by_key(|c| uint(&c[..4])).map(|c| uint(&c[4..])) { t.frame = (d as f64 * 1e9 / x as f64).round() as u64; }
        }
    } else if t.kind == 2 { t.channels = uint(e.get(16..18)?); }
    Some(t)
}

// ---- music

#[derive(Default)]
struct Song { title: String, artist: String, album: String, of: String, year: Option<i64>, no: i64, genre: String, secs: f64, bits: u64, rate: u64, kbps: u64 }

impl Song {
    fn tag(&mut self, k: &str, v: &str) {
        let v = v.trim_matches(['\0', ' ']).to_string();
        if v.is_empty() { return; }
        match k {
            "title" | "TIT2" => self.title = v, "artist" | "TPE1" => self.artist = v, "album" | "TALB" => self.album = v, "albumartist" | "TPE2" => self.of = v,
            "date" | "year" | "TDRC" | "TYER" => self.year = v.get(..4).and_then(|y| y.parse().ok()).filter(|y| (1800..2100).contains(y)),
            "tracknumber" | "TRCK" => self.no = v.split('/').next().and_then(|n| n.parse().ok()).unwrap_or(0),
            "genre" | "TCON" => self.genre = v,
            _ => {}
        }
    }
}

fn flac(f: &mut File, size: u64) -> Option<Song> {
    if take(f, 0, 4)? != b"fLaC" { return None; }
    let (mut s, mut at) = (Song::default(), 4);
    for _ in 0..100 {
        let h = take(f, at, 4)?;
        let n = uint(&h[1..]);
        match h[0] & 127 {
            0 => { let x = uint(&take(f, at + 4, n)?.get(10..18)?.to_vec()); s.rate = x >> 44; s.bits = (x >> 36 & 31) + 1; if s.rate > 0 { s.secs = (x & 0xF_FFFF_FFFF) as f64 / s.rate as f64; } }
            4 => {
                let b = take(f, at + 4, n)?;
                let le = |at: usize| b.get(at..at + 4).map(|x| u32::from_le_bytes(x.try_into().unwrap()) as usize);
                let mut p = 4 + le(0)?;
                let count = le(p)?;
                p += 4;
                for _ in 0..count.min(1000) { let k = le(p)?; let t = String::from_utf8_lossy(b.get(p + 4..p + 4 + k)?).into_owned(); if let Some((a, v)) = t.split_once('=') { s.tag(&a.to_lowercase(), v); } p += 4 + k; }
            }
            _ => {}
        }
        at += 4 + n;
        if h[0] & 128 != 0 || at >= size { break; }
    }
    Some(s)
}

fn mp3(f: &mut File, size: u64) -> Option<Song> {
    let mut s = Song::default();
    let h = take(f, 0, 10)?;
    let mut at = 0;
    if &h[..3] == b"ID3" {
        let seven = |b: &[u8]| b.iter().fold(0u64, |a, x| a << 7 | (*x & 127) as u64);
        let n = seven(&h[6..10]);
        let b = take(f, 10, n.min(size - 10))?;
        let mut p = 0;
        // frames of version 2.2 have other names and are rare
        while h[3] >= 3 && p + 10 <= b.len() && b[p] != 0 {
            let k = if h[3] == 4 { seven(&b[p + 4..p + 8]) } else { uint(&b[p + 4..p + 8]) } as usize;
            let Some(x) = b.get(p + 10..).and_then(|x| x.get(..k)) else { break };
            if b[p] == b'T' && !x.is_empty() {
                let wide = |le: bool, x: &[u8]| String::from_utf16_lossy(&x.chunks_exact(2).map(|c| if le { u16::from_le_bytes([c[0], c[1]]) } else { u16::from_be_bytes([c[0], c[1]]) }).collect::<Vec<_>>());
                let v = match x[0] { 1 => match x.get(1..3) { Some([0xff, 0xfe]) => wide(true, &x[3..]), Some([0xfe, 0xff]) => wide(false, &x[3..]), _ => String::new() }, 2 => wide(false, &x[1..]), 3 => String::from_utf8_lossy(&x[1..]).into_owned(), _ => x[1..].iter().map(|c| *c as char).collect() };
                s.tag(&String::from_utf8_lossy(&b[p..p + 4]), &v);
            }
            p += 10 + k;
        }
        at = 10 + n;
    }
    let b = take(f, at, 4096.min(size.checked_sub(at)?))?;
    let i = b.windows(4).position(|w| w[0] == 0xff && w[1] & 0xe6 == 0xe2 && w[2] >> 4 != 15 && w[2] >> 4 != 0 && w[2] >> 2 & 3 != 3)?;
    let x = &b[i..];
    let first = x[1] >> 3 & 3 == 3;
    let kbps = (if first { [0, 32, 40, 48, 56, 64, 80, 96, 112, 128, 160, 192, 224, 256, 320] } else { [0, 8, 16, 24, 32, 40, 48, 56, 64, 80, 96, 112, 128, 144, 160] })[(x[2] >> 4) as usize];
    s.rate = [44100, 48000, 32000][(x[2] >> 2 & 3) as usize] >> match x[1] >> 3 & 3 { 3 => 0, 2 => 1, _ => 2 };
    // a table with the number of frames stands in the first one when the bitrate changes
    let at = x.windows(4).take(200).position(|w| w == b"Xing" || w == b"Info");
    match at.and_then(|p| Some((&x[p..p + 4] == b"Xing", x.get(p + 7)? & 1 == 1, uint(x.get(p + 8..p + 12)?)))) {
        Some((vbr, true, frames)) => { s.secs = frames as f64 * if first { 1152.0 } else { 576.0 } / s.rate as f64; s.kbps = if vbr { 0 } else { kbps } }
        _ => { s.kbps = kbps; s.secs = size as f64 * 8.0 / (kbps as f64 * 1000.0); }
    }
    Some(s)
}

/// The same in every file, or nothing.
fn all<T: PartialEq + Clone>(v: &[Song], f: impl Fn(&Song) -> T) -> Option<T> { let a = f(v.first()?); v.iter().all(|s| f(s) == a).then_some(a) }

fn album(v: &[Song], book: bool) -> Pairs {
    let mut o: Pairs = vec![];
    let who = if book { "author" } else { "artist" };
    if let Some(t) = all(v, |s| s.album.clone()).filter(|t| !t.is_empty()) { o.push(("title", B::str(t))); }
    if let Some(a) = all(v, |s| if s.of.is_empty() { s.artist.clone() } else { s.of.clone() }).filter(|t| !t.is_empty()) { o.push((who, B::List(vec![B::str(a)]))); }
    if let Some(Some(y)) = all(v, |s| s.year) { o.push(("year", B::Int(y))); }
    if let Some(b) = all(v, |s| s.kbps).filter(|b| *b > 0) { o.push(("kbps", B::Int(b as i64))); } else if v.iter().any(|s| s.bits == 0) { o.push(("kbps", B::str("vbr"))); }
    if book { o.push(("duration", B::Int((v.iter().map(|s| s.secs).sum::<f64>() / 60.0).round() as i64))); return o; }
    if let Some(b) = all(v, |s| s.bits).filter(|b| *b > 0) { o.push(("bits", B::Int(b as i64))); o.push(("khz", B::Int(v.iter().map(|s| s.rate).max().unwrap_or(0) as i64 / 1000))); }
    if let Some(g) = all(v, |s| s.genre.to_lowercase()).filter(|t| !t.is_empty()) { o.push(("genre", B::List(vec![B::str(g)]))); }
    let one = all(v, |s| s.artist.clone()).is_some();
    if v.iter().all(|s| !s.title.is_empty()) {
        o.push(("tracks", B::List(v.iter().enumerate().map(|(i, s)| {
            let mut b = B::dict([("no", B::Int(if s.no > 0 { s.no } else { i as i64 + 1 })), ("title", B::str(&s.title)), ("duration", B::Int(s.secs.round() as i64))]);
            if !one && !s.artist.is_empty() { b.set("artist", B::str(&s.artist)); }
            b
        }).collect())));
    }
    o
}

/// The name of a torrent made of this, its files, and the fields that they and the names give.
pub fn inspect(path: &Path) -> Result<(String, Vec<(String, u64)>, B)> {
    let name = path.canonicalize()?.file_name().and_then(|n| n.to_str()).context("no name")?.to_string();
    let mut files = vec![];
    if path.is_file() { files.push((path.to_path_buf(), vec![name.clone()])); } else { walk(path, &[], &mut files)?; }
    ensure!(!files.is_empty(), "no files");
    let list = files.iter().map(|f| Ok((f.1.join("/"), std::fs::metadata(&f.0)?.len()))).collect::<Result<Vec<_>>>()?;
    let mut b = bdx_index::fields::of(&name, &list.iter().map(|f| (&f.0[..], f.1)).collect::<Vec<_>>());
    let kind = b.get("kind").and_then(|k| k.text()).unwrap_or("other").to_string();
    let end = |p: &str| p.rsplit_once('.').map_or(String::new(), |x| x.1.to_ascii_lowercase());
    let open = |i: usize| Some((File::open(&files[i].0).ok()?, list[i].1));
    let found = match &kind[..] {
        "movie" | "series" => {
            let i = (0..list.len()).filter(|i| text::kind(&list[*i].0) == Some("video")).max_by_key(|i| list[*i].1);
            i.and_then(open).and_then(|(mut f, n)| matroska(&mut f, n).or_else(|| mp4(&mut f, n))).unwrap_or_default()
        }
        "music" | "audiobook" => {
            let songs: Vec<Song> = (0..list.len()).filter(|i| matches!(&end(&list[*i].0)[..], "flac" | "mp3")).take(TRACKS).filter_map(open).filter_map(|(mut f, n)| flac(&mut f, n).or_else(|| mp3(&mut f, n))).collect();
            if songs.is_empty() { vec![] } else { album(&songs, kind == "audiobook") }
        }
        _ => vec![],
    };
    for (k, v) in found {
        match (k, b.get(k), v) {
            // those beside the film stay too
            ("subs", Some(B::List(had)), B::List(mut v)) => { v.extend(had.iter().cloned()); b.set(k, B::List(v)); }
            (_, _, v) => b.set(k, v),
        }
    }
    Ok((name, list, b))
}
