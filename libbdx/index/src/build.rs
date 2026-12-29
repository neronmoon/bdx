//! Builds a segment from dumps, in memory.
use crate::codec::*;
use crate::{banned, dump, text};
use anyhow::{Context, Result};
use rayon::prelude::*;
use std::collections::HashMap;
use std::path::{Path, PathBuf};

pub const GROUP: usize = 64;
const PATH_MAX: usize = 1024;
/// Files from this size on can be the same file in another torrent.
pub const SAME_MIN: u64 = 1 << 20;
/// Words with fewer groups are not offered as corrections: most of them are typos themselves.
const HINT_MIN: usize = 8;
const PARTS: usize = 64;

/// A torrent packed into one piece of memory: millions of small strings would take several times more.
pub struct Tor { pub ih: [u8; 20], pub np: u32, body: Vec<u8> }

pub struct FileRef<'a> { pub path: &'a [u8], pub size: u64, pub root: Option<&'a [u8]>, pub no: u32 }

fn cut(s: &str, n: usize) -> &str {
    if s.len() <= n { return s; }
    let mut i = n;
    while !s.is_char_boundary(i) { i -= 1; }
    &s[..i]
}

fn unhex(s: &str) -> Option<Vec<u8>> { (0..s.len() / 2).map(|i| u8::from_str_radix(s.get(i * 2..i * 2 + 2)?, 16).ok()).collect() }

impl Tor {
    /// None: not a torrent, or a name that must not be shown.
    pub fn parse(line: &str) -> Option<Tor> {
        let v: serde_json::Value = serde_json::from_str(line).ok()?;
        let name = v["name"].as_str()?;
        if banned::name(name) { return None; }
        let files = v["files"].as_array()?;
        let mut body = vec![];
        put_str(&mut body, cut(name, PATH_MAX).as_bytes());
        put_var(&mut body, v["plen"].as_u64().unwrap_or(0));
        put_var(&mut body, files.len() as u64);
        let mut kept = 0;
        for (i, f) in files.iter().enumerate() {
            let (path, size) = (f[0].as_str()?, f[1].as_u64().unwrap_or(0));
            // padding between files is no file
            if path.contains(".pad/") || path.contains("_____padding_file_") { continue; }
            if banned::name(path) { return None; }
            put_var(&mut body, i as u64);
            put_str(&mut body, cut(path, PATH_MAX).as_bytes());
            put_var(&mut body, size);
            let root = f[2].as_str().filter(|r| r.len() == 64).and_then(unhex);
            body.push(root.is_some() as u8);
            body.extend_from_slice(&root.unwrap_or_default());
            kept += 1;
        }
        if kept == 0 { return None; }
        body.shrink_to_fit();
        Some(Tor { ih: unhex(v["ih"].as_str()?)?.try_into().ok()?, np: v["np"].as_u64().or(v["seeders"].as_u64()).unwrap_or(0) as u32, body })
    }

    pub fn read(&self) -> (&[u8], u64, usize, Vec<FileRef<'_>>) {
        let mut c = Cur(&self.body);
        let mut go = || -> Result<_> {
            let (name, plen, total) = (c.str()?, c.var()?, c.var()? as usize);
            let mut files = vec![];
            while !c.0.is_empty() {
                let (no, path, size) = (c.var()? as u32, c.str()?, c.var()?);
                let root = if c.u8()? == 1 { Some(c.take(32)?) } else { None };
                files.push(FileRef { path, size, root, no });
            }
            Ok((name, plen, total, files))
        };
        go().expect("own bytes")
    }
}

/// Torrents of the dumps, each once, the most popular first.
pub fn load(paths: &[PathBuf]) -> Result<Vec<Tor>> {
    let mut at: HashMap<[u8; 20], usize> = HashMap::new();
    let mut out: Vec<Tor> = vec![];
    for p in paths {
        let mut r = dump::open(p)?;
        loop {
            let mut lines = vec![];
            for _ in 0..20_000 {
                let mut l = String::new();
                if std::io::BufRead::read_line(&mut r, &mut l).with_context(|| p.display().to_string())? == 0 { break; }
                lines.push(l);
            }
            if lines.is_empty() { break; }
            for t in lines.par_iter().filter_map(|l| Tor::parse(l)).collect::<Vec<_>>() {
                match at.get(&t.ih) {
                    Some(&i) => { let np = out[i].np.max(t.np); if t.body.len() > out[i].body.len() { out[i] = t; } out[i].np = np; }
                    None => { at.insert(t.ih, out.len()); out.push(t); }
                }
            }
        }
    }
    out.par_sort_by_key(|t| (std::cmp::Reverse(t.np), t.ih));
    Ok(out)
}

fn put_group(t: &Tor, tid: u32, name: &[u8], plen: u64, total: usize, files: &[FileRef]) -> Vec<u8> {
    let mut o = vec![0u8];
    o.extend_from_slice(&t.ih);
    put_var(&mut o, tid as u64);
    put_str(&mut o, name);
    put_var(&mut o, plen);
    put_var(&mut o, total as u64);
    put_var(&mut o, files[0].no as u64);
    put_var(&mut o, files.len() as u64);
    let (mut prev, mut no): (&[u8], u32) = (b"", files[0].no);
    for f in files {
        let same = f.path.iter().zip(prev).take(255).take_while(|(a, b)| a == b).count();
        o.push(same as u8);
        put_str(&mut o, &f.path[same..]);
        put_var(&mut o, f.size);
        put_var(&mut o, ((f.no - no) as u64) << 1 | f.root.is_some() as u64);
        o.extend_from_slice(f.root.unwrap_or_default());
        prev = f.path;
        no = f.no + 1;
    }
    put_str(&mut o, b""); // fields of a release
    o
}

/// Words by which a group is found.
fn group_words(name: &[u8], files: &[FileRef], out: &mut std::collections::HashSet<String>) {
    out.clear();
    let mut add = |s: &[u8]| {
        for w in text::words(&String::from_utf8_lossy(s)) { let k = text::key(&w); if !out.contains(k) { out.insert(k.to_string()); } }
    };
    add(name);
    let mut dir: &[u8] = b"";
    for f in files {
        // files of a folder share its words
        let cut = f.path.iter().rposition(|c| *c == b'/').map_or(0, |i| i + 1);
        if f.path[..cut] != *dir { dir = &f.path[..cut]; add(dir); }
        add(&f.path[cut..]);
    }
    for f in files {
        if let Some(k) = text::kind(&String::from_utf8_lossy(f.path)) { out.insert(format!("kind:{k}")); }
        if f.size >= SAME_MIN { out.insert(format!("size:{}", f.size)); }
    }
}

#[derive(Default)]
struct Chunk { sectors: Vec<u8>, first: Vec<u32>, words: Vec<Vec<u8>>, files: u64, groups: u64 }

fn chunk(tors: &[Tor], tid0: u32) -> Chunk {
    let mut c = Chunk { words: vec![vec![]; PARTS], ..Default::default() };
    let mut p = Packer::new(9, true);
    // groups waiting for a sector: bytes and the torrent's number if it is its first group
    let mut wait: std::collections::VecDeque<Vec<u8>> = Default::default();
    let mut size = 0usize;
    let mut ratio = 2.5f64;
    let mut sector = 0u32;
    // places are given in order, so words can be written once the sector of a group is known
    let mut placed: Vec<u32> = vec![];
    let mut set = std::collections::HashSet::new();
    fn pack(p: &mut Packer, wait: &std::collections::VecDeque<Vec<u8>>, k: usize) -> Vec<u8> {
        let mut raw = (k as u16).to_le_bytes().to_vec();
        let mut at = 2 + 2 * k;
        for g in wait.iter().take(k) { raw.extend_from_slice(&(at as u16).to_le_bytes()); at += g.len(); }
        for g in wait.iter().take(k) { raw.extend_from_slice(g); }
        p.pack(&raw)
    }
    const ROOM: usize = SECTOR - 2;
    // offsets are u16
    const RAW: usize = 65_000;
    let flush = |wait: &mut std::collections::VecDeque<Vec<u8>>, size: &mut usize, ratio: &mut f64, sector: &mut u32, placed: &mut Vec<u32>, sectors: &mut Vec<u8>, p: &mut Packer| {
        let fits = |bytes: f64| { let (mut n, mut k) = (0, 0); for g in wait.iter() { n += g.len() + 2; if k > 0 && (n as f64 > bytes || n > RAW) || k == SLOTS as usize { break; } k += 1; } k };
        let mut k = fits(ROOM as f64 * *ratio);
        let (mut best, mut low, mut high) = (None, 0usize, fits(f64::INFINITY) + 1);
        for _ in 0..7 {
            if k <= low || k >= high { break; }
            let z = pack(p, wait, k);
            let raw: usize = wait.iter().take(k).map(|g| g.len() + 2).sum();
            let r = raw as f64 / z.len() as f64;
            if z.len() <= ROOM { low = k; *ratio = r; best = Some((k, z)); } else { high = k; }
            let next = fits(ROOM as f64 * r);
            k = if next <= low { low + 1 } else if next >= high { high - 1 } else { next };
        }
        let (k, z) = best.unwrap_or_else(|| (1, pack(p, wait, 1)));
        assert!(z.len() <= ROOM, "a group larger than a sector");
        sectors.extend_from_slice(&(z.len() as u16).to_le_bytes());
        sectors.extend_from_slice(&z);
        sectors.resize((*sector as usize + 1) * SECTOR, 0);
        for i in 0..k as u32 { placed.push(*sector * SLOTS + i); }
        *size -= wait.drain(..k).map(|g| g.len()).sum::<usize>();
        *sector += 1;
    };
    let mut firsts: Vec<usize> = vec![];
    // word lists hold the group's order in the chunk first, its place later
    let mut order = 0u32;
    let mut words: Vec<Vec<(u32, u32, u32)>> = vec![vec![]; PARTS];
    let mut arena: Vec<Vec<u8>> = vec![vec![]; PARTS];
    for (i, t) in tors.iter().enumerate() {
        let (name, plen, total, files) = t.read();
        firsts.push(order as usize);
        c.files += files.len() as u64;
        let mut left = &files[..];
        let mut most = GROUP;
        while !left.is_empty() {
            let k = left.len().min(most);
            let g = put_group(t, tid0 + i as u32, name, plen, total, &left[..k]);
            // long paths: fewer files in a group
            if k > 1 && (g.len() > RAW - 16 || g.len() > ROOM && p.pack(&g).len() > ROOM - 16) { most = k / 2; continue; }
            group_words(name, &left[..k], &mut set);
            for w in &set {
                let h = (crc(w.as_bytes()) >> 26) as usize;
                let at = arena[h].len() as u32;
                arena[h].extend_from_slice(w.as_bytes());
                words[h].push((at, w.len() as u32, order));
            }
            size += g.len();
            wait.push_back(g);
            order += 1;
            left = &left[k..];
            while size as f64 > ROOM as f64 * ratio * 1.6 || wait.len() > 2 * SLOTS as usize { flush(&mut wait, &mut size, &mut ratio, &mut sector, &mut placed, &mut c.sectors, &mut p); }
        }
    }
    while !wait.is_empty() { flush(&mut wait, &mut size, &mut ratio, &mut sector, &mut placed, &mut c.sectors, &mut p); }
    c.groups = order as u64;
    c.first = firsts.iter().map(|&o| placed[o]).collect();
    for h in 0..PARTS {
        let mut o = Vec::with_capacity(arena[h].len() + words[h].len() * 5);
        for &(at, n, ord) in &words[h] { o.push(n as u8); o.extend_from_slice(&arena[h][at as usize..(at + n) as usize]); o.extend_from_slice(&placed[ord as usize].to_le_bytes()); }
        words[h] = vec![];
        arena[h] = vec![];
        c.words[h] = o;
    }
    c
}

pub struct Report { pub torrents: usize, pub groups: u64, pub files: u64, pub words: usize, pub sizes: Vec<(&'static str, u64)> }

pub fn build(tors: &[Tor], out: &Path) -> Result<Report> {
    std::fs::create_dir_all(out)?;
    let mut sizes = vec![];
    let mut save = |name: &'static str, b: &[u8]| -> Result<()> { sizes.push((name, b.len() as u64)); Ok(std::fs::write(out.join(name), b)?) };
    // more chunks than cores: big torrents make them uneven
    let step = (tors.len() / 200).clamp(200, 5000);
    let mut chunks: Vec<Chunk> = tors.par_chunks(step).enumerate().map(|(i, t)| chunk(t, (i * step) as u32)).collect();
    let mut base = 0u32;
    let mut bases = vec![];
    for c in &chunks { bases.push(base * SLOTS); base += (c.sectors.len() / SECTOR) as u32; }
    let (mut rec, mut tor) = (vec![], vec![]);
    for (c, b) in chunks.iter_mut().zip(&bases) {
        rec.append(&mut c.sectors);
        for f in &c.first { tor.extend_from_slice(&(f + b).to_le_bytes()); }
    }
    save("rec.bin", &rec)?;
    drop(rec);
    save("tor.bin", &tor)?;
    save("live.bin", &tors.iter().map(|t| peers_byte(t.np)).collect::<Vec<_>>())?;

    // lists, part by part; a part covers a range of hashes
    struct Part { post: Vec<u8>, terms: Vec<(u32, Place)>, hints: Vec<(Vec<u8>, u32)> }
    let mut parts: Vec<Part> = (0..PARTS).into_par_iter().map(|h| {
        let mut m: HashMap<&[u8], Vec<u32>> = HashMap::new();
        for (c, b) in chunks.iter().zip(&bases) {
            let mut r = &c.words[h][..];
            while !r.is_empty() {
                let n = r[0] as usize;
                m.entry(&r[1..1 + n]).or_default().push(u32::from_le_bytes(r[1 + n..5 + n].try_into().unwrap()) + b);
                r = &r[5 + n..];
            }
        }
        let mut v: Vec<(u32, &[u8], Vec<u32>)> = m.into_iter().map(|(w, g)| (crc(w), w, g)).collect();
        v.sort_unstable();
        let mut p = Packer::new(9, false);
        let mut o = Part { post: vec![], terms: vec![], hints: vec![] };
        for (h, w, g) in v {
            if g.len() >= HINT_MIN && hintable(w) { o.hints.push((w.to_vec(), g.len() as u32)); }
            if g.len() <= INLINE { o.terms.push((h, Place::Here(g))); continue; }
            let b = put_list(&g, &mut p);
            o.terms.push((h, Place::List { count: g.len() as u32, at: o.post.len() as u64, len: b.len() as u32 }));
            o.post.extend_from_slice(&b);
        }
        o
    }).collect();
    let (files, groups) = (chunks.iter().map(|c| c.files).sum(), chunks.iter().map(|c| c.groups).sum());
    drop(chunks);
    let mut post = vec![];
    let mut terms: Vec<(u32, Place)> = vec![];
    let mut hints: Vec<(Vec<u8>, u32)> = vec![];
    for part in &mut parts {
        terms.extend(part.terms.drain(..).map(|(h, p)| (h, match p { Place::List { count, at, len } => Place::List { count, at: at + post.len() as u64, len }, p => p })));
        post.append(&mut part.post);
        hints.append(&mut part.hints);
    }
    save("post.bin", &post)?;
    let nwords = terms.len();
    let (b, term_pages) = pages(&terms, |t| t.0, put_words, false, 0.9);
    save("terms.bin", &b)?;
    drop((b, terms));
    let e = hint_entries(&hints);
    let (b, hint_pages) = pages(&e, |x| x.0, |v| v.iter().flat_map(|x| x.1.iter().copied()).collect(), true, 0.85);
    save("hint.bin", &b)?;
    let meta = serde_json::json!({"v": 1, "rules": text::RULES, "dict": dict_id(), "torrents": tors.len(), "groups": groups, "files": files, "words": nwords,
        "sectors": base, "term_pages": term_pages, "hint_pages": hint_pages});
    save("seg.json", serde_json::to_string(&meta)?.as_bytes())?;
    Ok(Report { torrents: tors.len(), groups, files, words: nwords, sizes })
}

/// A word that people type and mistype: letters only.
fn hintable(w: &[u8]) -> bool {
    std::str::from_utf8(w).is_ok_and(|w| { let n = w.chars().count(); (4..=20).contains(&n) && w.chars().all(char::is_alphabetic) })
}

/// Words with their counts under the hash of each form that lacks one letter, and under their own.
pub fn hint_entries(words: &[(Vec<u8>, u32)]) -> Vec<(u32, Vec<u8>)> {
    let mut e: Vec<(u32, Vec<u8>)> = words.par_iter().flat_map_iter(|(w, n)| {
        let s = std::str::from_utf8(w).unwrap();
        let mut o = vec![];
        put_str(&mut o, w);
        o.push(peers_byte(*n));
        let mut keys: Vec<u32> = text::deletes(s).iter().map(|d| crc(d.as_bytes())).chain([crc(w)]).collect();
        keys.sort_unstable();
        keys.dedup();
        keys.into_iter().map(move |k| (k, o.clone()))
    }).collect();
    e.par_sort_unstable();
    e
}

/// Bytes that names have in common, for deflate: the end of the dictionary is the cheapest to point at.
pub fn train(tors: &[Tor]) -> Result<Vec<u8>> {
    let mut samples: Vec<Vec<u8>> = vec![];
    let every = (tors.len() / 30_000).max(1);
    for (i, t) in tors.iter().enumerate().step_by(every) {
        let (name, plen, total, files) = t.read();
        samples.push(put_group(t, i as u32, name, plen, total, &files[..files.len().min(12)])[21..].to_vec());
    }
    let d = zstd::dict::from_samples(&samples, 40_000)?;
    // after the header with its tables the rest is plain content
    Ok(d[d.len() - 32_000..].to_vec())
}
