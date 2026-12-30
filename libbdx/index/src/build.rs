//! Builds an index. Torrents come in batches, the most popular first, so that memory does not depend on how many there are;
//! lists of words wait on the disk between the batches.
use crate::bencode::B;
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
pub struct Tor { pub ih: [u8; 20], pub np: u32, /// all files together
    pub size: u64, /// when it was found, unix time
    pub time: u64, /// peers that had it, 6 bytes each: see addr.rs
    pub addr: Vec<u8>, body: Vec<u8> }

pub struct FileRef<'a> { pub path: &'a [u8], pub size: u64, pub root: Option<&'a [u8]>, pub no: u32 }

fn cut(s: &str, n: usize) -> &str {
    if s.len() <= n { return s; }
    let mut i = n;
    while !s.is_char_boundary(i) { i -= 1; }
    &s[..i]
}

fn unhex(s: &str) -> Option<Vec<u8>> { (0..s.len() / 2).map(|i| u8::from_str_radix(s.get(i * 2..i * 2 + 2)?, 16).ok()).collect() }

/// The error of Tor::info for a name that must not be shown.
#[derive(Debug)]
pub struct Refused;
impl std::fmt::Display for Refused { fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("a name that must not be shown") } }
impl std::error::Error for Refused {}

fn refused(v: &serde_json::Value) -> bool { v["name"].as_str().is_some_and(banned::name) || v["files"].as_array().is_some_and(|l| l.iter().any(|f| f[0].as_str().is_some_and(banned::name))) }

impl Tor {
    /// None: not a torrent, or a name that must not be shown.
    pub fn parse(line: &str) -> Option<Tor> {
        Tor::json(&serde_json::from_str(line).ok()?)
    }

    /// The same; of one that is refused for a name, only who has it.
    fn sort(line: &str) -> (Option<Tor>, Vec<u8>) {
        let Ok(v) = serde_json::from_str::<serde_json::Value>(line) else { return (None, vec![]) };
        let t = Tor::json(&v);
        let bad = t.is_none() && refused(&v);
        (t, if bad { crate::addr::of(&v["pa"]) } else { vec![] })
    }

    fn json(v: &serde_json::Value) -> Option<Tor> {
        let name = v["name"].as_str()?;
        if banned::name(name) { return None; }
        let files = v["files"].as_array()?;
        let mut body = vec![];
        put_str(&mut body, cut(name, PATH_MAX).as_bytes());
        put_var(&mut body, v["plen"].as_u64().unwrap_or(0));
        put_var(&mut body, files.len() as u64);
        let mut kept = 0;
        let mut all = 0u64;
        for (i, f) in files.iter().enumerate() {
            let (path, size) = (f[0].as_str()?, f[1].as_u64().unwrap_or(0));
            // padding between files is no file
            if path.contains(".pad/") || path.contains("_____padding_file_") { continue; }
            if banned::name(path) { return None; }
            put_var(&mut body, i as u64);
            put_str(&mut body, cut(path, PATH_MAX).as_bytes());
            put_var(&mut body, size);
            all = all.saturating_add(size);
            let root = f[2].as_str().filter(|r| r.len() == 64).and_then(unhex);
            body.push(root.is_some() as u8);
            body.extend_from_slice(&root.unwrap_or_default());
            kept += 1;
        }
        if kept == 0 { return None; }
        body.shrink_to_fit();
        Some(Tor { ih: unhex(v["ih"].as_str()?)?.try_into().ok()?, np: v["np"].as_u64().or(v["seeders"].as_u64()).unwrap_or(0) as u32, size: all, time: v["t"].as_u64().unwrap_or(0), addr: crate::addr::of(&v["pa"]), body })
    }

    /// From the info of a torrent, whose hash must be this.
    pub fn info(info: &[u8], ih: [u8; 20], np: u32, time: u64) -> Result<Tor> {
        use sha2::Digest;
        // a v2 torrent goes by the first 20 bytes of its SHA-256
        anyhow::ensure!(sha1::Sha1::digest(info)[..] == ih || sha2::Sha256::digest(info)[..20] == ih, "another torrent");
        let d = B::loose(info)?;
        let s = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
        let int = |b: &B, k: &str| b.get(k).and_then(|n| n.int()).unwrap_or(0).max(0) as u64;
        let name = s(d.get("name.utf-8").or(d.get("name")).and_then(|n| n.bytes()).context("no name")?);
        fn walk(n: &B, pre: &str, out: &mut Vec<(String, u64, Option<Vec<u8>>)>) {
            let B::Dict(kv) = n else { return };
            for (k, v) in kv {
                if k.is_empty() { out.push((pre.into(), v.get("length").and_then(|n| n.int()).unwrap_or(0).max(0) as u64, v.get("pieces root").and_then(|r| r.bytes()).map(|r| r.to_vec()))); continue; }
                let k = String::from_utf8_lossy(k);
                walk(v, &if pre.is_empty() { k.into_owned() } else { format!("{pre}/{k}") }, out);
            }
        }
        let mut tree = vec![];
        if let Some(t) = d.get("file tree") { walk(t, "", &mut tree); }
        let mut files: Vec<(String, u64, Option<Vec<u8>>)> = match d.get("files").and_then(|f| f.list()) {
            Some(l) => l.iter().map(|f| (f.get("path.utf-8").or(f.get("path")).and_then(|p| p.list()).unwrap_or(&[]).iter().filter_map(|x| x.bytes()).map(s).collect::<Vec<_>>().join("/"), int(f, "length"), None)).collect(),
            None if !tree.is_empty() => tree.clone(),
            None => vec![(name.clone(), int(&d, "length"), None)],
        };
        // a hybrid has roots in the tree
        let roots: HashMap<&str, &Vec<u8>> = tree.iter().filter_map(|t| Some((&t.0[..], t.2.as_ref()?))).collect();
        let one = files.len() == 1;
        for f in &mut files { f.2 = roots.get(&f.0[..]).copied().or(if one { roots.values().next().copied() } else { None }).cloned(); }
        let hex = |b: &[u8]| b.iter().map(|x| format!("{x:02x}")).collect::<String>();
        let v = serde_json::json!({ "ih": hex(&ih), "name": name, "plen": int(&d, "piece length"), "np": np, "t": time,
            "files": files.iter().map(|f| match &f.2 { Some(r) => serde_json::json!([f.0, f.1, hex(r)]), None => serde_json::json!([f.0, f.1]) }).collect::<Vec<_>>() });
        if refused(&v) { return Err(Refused.into()); }
        Tor::json(&v).context("no files")
    }

    /// From bytes that came over the network: they must be exactly what a builder would have made.
    pub fn new(ih: [u8; 20], np: u32, time: u64, body: Vec<u8>) -> Result<Tor> {
        let mut t = Tor { ih, np, size: 0, time, addr: vec![], body };
        let mut c = Cur(&t.body);
        let text = |b: &[u8]| -> Result<()> { let s = std::str::from_utf8(b)?; anyhow::ensure!(b.len() <= PATH_MAX, "a long name"); anyhow::ensure!(!banned::name(s), "a banned name"); Ok(()) };
        text(c.str()?)?;
        c.var()?;
        let total = c.var()?;
        let (mut next, mut size) = (0, 0u64);
        while !c.0.is_empty() {
            let no = c.var()?;
            anyhow::ensure!(no >= next && no < total && total <= u32::MAX as u64, "files out of order");
            next = no + 1;
            text(c.str()?)?;
            size = size.saturating_add(c.var()?);
            match c.u8()? { 0 => {} 1 => { c.take(32)?; } _ => anyhow::bail!("a broken record") }
        }
        anyhow::ensure!(next > 0, "no files");
        t.size = size;
        // one way to write a number, or the same torrent would have several hashes
        let (name, plen, total, files) = t.read();
        anyhow::ensure!(Tor::pack(name, plen, total, files.iter()) == t.body, "a broken record");
        Ok(t)
    }

    pub fn pack<'a>(name: &[u8], plen: u64, total: usize, files: impl Iterator<Item = &'a FileRef<'a>>) -> Vec<u8> {
        let mut o = vec![];
        put_str(&mut o, name);
        put_var(&mut o, plen);
        put_var(&mut o, total as u64);
        for f in files {
            put_var(&mut o, f.no as u64);
            put_str(&mut o, f.path);
            put_var(&mut o, f.size);
            o.push(f.root.is_some() as u8);
            o.extend_from_slice(f.root.unwrap_or_default());
        }
        o
    }

    pub fn body(&self) -> &[u8] { &self.body }

    /// From records of an index: all groups of a torrent.
    pub fn of(groups: &[crate::search::Group]) -> Option<Tor> {
        let g = groups.first()?;
        let files: Vec<FileRef> = groups.iter().flat_map(|g| &g.files).map(|f| FileRef { path: f.path.as_bytes(), size: f.size, root: f.root.as_ref().map(|r| &r[..]), no: f.no }).collect();
        Some(Tor { ih: g.ih, np: g.peers, size: g.size, time: g.time, addr: vec![], body: Tor::pack(g.name.as_bytes(), g.plen, g.total as usize, files.iter()) })
    }

    /// Everything at once, for a query against a torrent that is not in an index yet.
    pub fn group(&self) -> crate::search::Group {
        let (name, plen, total, files) = self.read();
        let s = |b: &[u8]| String::from_utf8_lossy(b).into_owned();
        crate::search::Group { ih: self.ih, tid: 0, name: s(name), plen, size: self.size, time: self.time, total: total as u32, first: 0, peers: peers_of(peers_byte(self.np)),
            files: files.iter().map(|f| crate::search::FileRec { no: f.no, path: s(f.path), size: f.size, root: f.root.and_then(|r| r.try_into().ok()) }).collect() }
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
    let mut nets = crate::addr::Nets::default();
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
            for (t, bad) in lines.par_iter().map(|l| Tor::sort(l)).collect::<Vec<_>>() {
                nets.count(&bad, true);
                let Some(t) = t else { continue };
                nets.count(&t.addr, false);
                match at.get(&t.ih) {
                    Some(&i) => { let np = out[i].np.max(t.np); if (t.body.len(), t.addr.len()) > (out[i].body.len(), out[i].addr.len()) { out[i] = t; } out[i].np = np; }
                    None => { at.insert(t.ih, out.len()); out.push(t); }
                }
            }
        }
    }
    out.retain(|t| !nets.refuse(&t.addr));
    out.par_sort_by_key(|t| (std::cmp::Reverse(t.np), t.ih));
    Ok(out)
}

fn put_group(t: &Tor, tid: u32, name: &[u8], plen: u64, total: usize, files: &[FileRef]) -> Vec<u8> {
    let mut o = vec![0u8];
    o.extend_from_slice(&t.ih);
    put_var(&mut o, tid as u64);
    o.push(peers_byte(t.np));
    put_str(&mut o, name);
    put_var(&mut o, plen);
    put_var(&mut o, t.size);
    put_var(&mut o, t.time / 3600);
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
pub fn group_words(name: &[u8], files: &[FileRef], out: &mut std::collections::HashSet<String>) {
    out.clear();
    let mut add = |s: &[u8]| {
        for w in text::words(&String::from_utf8_lossy(s)) {
            let k = text::key(&w);
            if let Some(s) = text::season(k) { if !out.contains(s) { out.insert(s.to_string()); } }
            if !out.contains(k) { out.insert(k.to_string()); }
        }
        out.extend(text::pairs(&String::from_utf8_lossy(s)));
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
struct Chunk { sectors: Vec<u8>, first: Vec<u32>, words: Vec<Vec<u8>>, used: u32, files: u64, groups: u64 }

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
    c.used = sector;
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

/// Files of an index are cut into pieces of this size. A CDN fetches a whole piece before it answers the first read from it:
/// 16 MB take under a second, 256 MB took half a minute.
pub const PIECE: u64 = 16 << 20;

/// A file in pieces: rec.000.bin, rec.001.bin...
struct Out { dir: PathBuf, name: &'static str, at: u64, w: Option<std::io::BufWriter<std::fs::File>> }

impl Out {
    fn new(dir: &Path, name: &'static str) -> Out { Out { dir: dir.into(), name, at: 0, w: None } }
    fn put(&mut self, mut b: &[u8]) -> Result<()> {
        use std::io::Write;
        while !b.is_empty() {
            if self.at % PIECE == 0 {
                if let Some(mut w) = self.w.take() { w.flush()?; }
                self.w = Some(std::io::BufWriter::with_capacity(1 << 20, std::fs::File::create(self.dir.join(piece(self.name, self.at)))?));
            }
            let n = b.len().min((PIECE - self.at % PIECE) as usize);
            self.w.as_mut().unwrap().write_all(&b[..n])?;
            self.at += n as u64;
            b = &b[n..];
        }
        Ok(())
    }
    fn end(mut self) -> Result<(&'static str, u64)> {
        use std::io::Write;
        match self.w.take() { Some(mut w) => w.flush()?, None => { std::fs::File::create(self.dir.join(piece(self.name, 0)))?; } }
        Ok((self.name, self.at))
    }
}

/// The piece of a file that has this byte.
pub fn piece(name: &str, at: u64) -> String { format!("{name}.{:03}.bin", at / PIECE) }

pub struct Report { pub torrents: usize, pub groups: u64, pub files: u64, pub words: u64, pub sizes: Vec<(&'static str, u64)> }

/// Where torrents come from; numbers go from the most popular one.
pub trait Source {
    fn len(&self) -> usize;
    fn load(&self, range: std::ops::Range<usize>) -> Result<std::borrow::Cow<'_, [Tor]>>;
}

impl Clone for Tor { fn clone(&self) -> Tor { Tor { ih: self.ih, np: self.np, size: self.size, time: self.time, addr: self.addr.clone(), body: self.body.clone() } } }

impl Source for Vec<Tor> {
    fn len(&self) -> usize { self[..].len() }
    fn load(&self, r: std::ops::Range<usize>) -> Result<std::borrow::Cow<'_, [Tor]>> { Ok(std::borrow::Cow::Borrowed(&self[r])) }
}

/// Dumps that do not fit into memory: they are read once to learn the order, then again for every batch.
pub struct Dumps { paths: Vec<PathBuf>, /// by dump, by line: the torrent's number
    place: Vec<Vec<u32>>, np: Vec<u32> }

fn lines(p: &Path, mut f: impl FnMut(usize, &[u8]) -> Result<()>) -> Result<()> {
    let mut r = dump::open(p)?;
    let mut l = vec![];
    for i in 0.. {
        l.clear();
        if std::io::BufRead::read_until(&mut r, b'\n', &mut l).with_context(|| p.display().to_string())? == 0 { break; }
        f(i, &l)?;
    }
    Ok(())
}

impl Dumps {
    /// Copies of a torrent must be in the same dump.
    pub fn open(paths: &[PathBuf]) -> Result<Dumps> {
        // of every dump: how many lines, and of each torrent: peers, hash, line
        type Line = (u32, [u8; 20], u32, Vec<u8>);
        let all: Vec<(usize, Vec<Line>, crate::addr::Nets)> = paths.par_iter().map(|p| {
            let mut m: HashMap<[u8; 20], (u32, u32, (usize, usize), Vec<u8>)> = HashMap::new();
            let mut nets = crate::addr::Nets::default();
            let mut n = 0;
            lines(p, |i, l| {
                n = i + 1;
                let Ok(l) = std::str::from_utf8(l) else { return Ok(()) };
                let (t, bad) = Tor::sort(l);
                nets.count(&bad, true);
                let Some(t) = t else { return Ok(()) };
                nets.count(&t.addr, false);
                let e = m.entry(t.ih).or_insert((0, 0, (0, 0), vec![]));
                e.0 = e.0.max(t.np);
                let full = (t.body.len(), t.addr.len());
                if full > e.2 { (e.1, e.2, e.3) = (i as u32, full, t.addr); }
                Ok(())
            })?;
            Ok((n, m.into_iter().map(|(ih, (np, line, _, addr))| (np, ih, line, addr)).collect(), nets))
        }).collect::<Result<_>>()?;
        let mut all = all;
        let mut nets = crate::addr::Nets::default();
        for a in &mut all { nets.add(std::mem::take(&mut a.2)); }
        for a in &mut all { a.1.retain(|t| !nets.refuse(&t.3)); }
        let mut place: Vec<Vec<u32>> = all.iter().map(|a| vec![u32::MAX; a.0]).collect();
        let mut order: Vec<(std::cmp::Reverse<u32>, [u8; 20], u16, u32)> = all.into_iter().enumerate().flat_map(|(d, a)| a.1.into_iter().map(move |(np, ih, line, _)| (std::cmp::Reverse(np), ih, d as u16, line))).collect();
        order.par_sort_unstable();
        for (i, o) in order.iter().enumerate() { place[o.2 as usize][o.3 as usize] = i as u32; }
        Ok(Dumps { paths: paths.to_vec(), place, np: order.iter().map(|o| o.0 .0).collect() })
    }
}

impl Source for Dumps {
    fn len(&self) -> usize { self.np.len() }
    fn load(&self, r: std::ops::Range<usize>) -> Result<std::borrow::Cow<'_, [Tor]>> {
        let mut v: Vec<(u32, Tor)> = self.paths.par_iter().zip(&self.place).map(|(p, place)| {
            let mut v = vec![];
            lines(p, |i, l| {
                let n = place[i];
                if !r.contains(&(n as usize)) { return Ok(()); }
                let mut t = std::str::from_utf8(l).ok().and_then(Tor::parse).context("a dump that changes")?;
                t.np = self.np[n as usize];
                v.push((n, t));
                Ok(())
            })?;
            Ok(v)
        }).collect::<Result<Vec<_>>>()?.into_iter().flatten().collect();
        v.par_sort_unstable_by_key(|x| x.0);
        if v.len() != r.len() { anyhow::bail!("a dump that changes"); }
        Ok(v.into_iter().map(|x| x.1).collect())
    }
}

/// Dumps put in order on the disk: read twice whatever the size of a batch, with about 60 bytes of memory for a torrent.
/// Copies of a torrent may be in any of them. For machines with little memory and time to spare.
pub struct Sorted { np: Vec<u32>, batch: usize, file: std::fs::File, path: PathBuf, /// by batch: where its blocks are
    at: Vec<Vec<(u64, u32)>> }

impl Drop for Sorted { fn drop(&mut self) { let _ = std::fs::remove_file(&self.path); } }

/// Lines in pieces of a few MB: number of the first one, and what f makes of each.
fn blocks<T: Send>(p: &Path, f: impl Fn(&str) -> T + Sync, mut g: impl FnMut(usize, Vec<T>) -> Result<()>) -> Result<()> {
    let mut r = dump::open(p)?;
    let mut n = 0;
    loop {
        let (mut b, mut ends) = (vec![], vec![0]);
        while b.len() < 4 << 20 {
            if std::io::BufRead::read_until(&mut r, b'\n', &mut b).with_context(|| p.display().to_string())? == 0 { break; }
            ends.push(b.len());
        }
        if b.is_empty() { return Ok(()); }
        let v = ends.par_windows(2).map(|w| f(std::str::from_utf8(&b[w[0]..w[1]]).unwrap_or(""))).collect();
        g(n, v)?;
        n += ends.len() - 1;
    }
}

impl Sorted {
    /// scratch: a file for the torrents, about as large as the dumps.
    pub fn open(paths: &[PathBuf], scratch: &Path, batch: usize) -> Result<Sorted> {
        use std::io::{Read, Seek, Write};
        struct Line { ih: [u8; 20], np: u32, line: u32, body: u32, addr: u8 }
        let mut all: Vec<Line> = vec![];
        let mut nets = crate::addr::Nets::default();
        // addresses of every line, in order: whom to refuse is known only at the end
        let far = scratch.with_extension("addr");
        let mut w = std::io::BufWriter::new(std::fs::File::create(&far)?);
        let mut from = vec![0usize];
        for p in paths {
            let base = *from.last().unwrap();
            let mut n = 0;
            blocks(p, |l| { let (t, bad) = Tor::sort(l); (t.map(|t| (t.ih, t.np, t.body.len() as u32, t.addr)), bad) }, |first, v| {
                n = first + v.len();
                for (i, (t, bad)) in v.into_iter().enumerate() {
                    nets.count(&bad, true);
                    let Some((ih, np, body, addr)) = t else { w.write_all(&[0])?; continue };
                    nets.count(&addr, false);
                    w.write_all(&[addr.len() as u8])?;
                    w.write_all(&addr)?;
                    all.push(Line { ih, np, line: u32::try_from(base + first + i)?, body, addr: addr.len() as u8 });
                }
                Ok(())
            })?;
            from.push(base + n);
        }
        w.flush()?;
        drop(w);
        let lines = *from.last().unwrap();
        let mut refused = vec![0u64; lines.div_ceil(64)];
        let mut r = std::io::BufReader::new(std::fs::File::open(&far)?);
        for i in 0..lines {
            let (mut n, mut a) = ([0], [0; 255]);
            r.read_exact(&mut n)?;
            let a = &mut a[..n[0] as usize];
            r.read_exact(a)?;
            if nets.refuse(a) { refused[i / 64] |= 1 << (i % 64); }
        }
        drop((r, nets));
        std::fs::remove_file(&far)?;
        // of the copies the fullest one, of equal ones the first; peers of the most popular
        all.par_sort_unstable_by_key(|l| (l.ih, l.line));
        all.dedup_by(|b, a| {
            if a.ih != b.ih { return false; }
            a.np = a.np.max(b.np);
            if (b.body, b.addr) > (a.body, a.addr) { (a.body, a.addr, a.line) = (b.body, b.addr, b.line); }
            true
        });
        all.retain(|l| refused[l.line as usize / 64] >> (l.line % 64) & 1 == 0);
        all.par_sort_unstable_by_key(|l| (std::cmp::Reverse(l.np), l.ih));
        let mut place = vec![u32::MAX; lines];
        for (i, l) in all.iter().enumerate() { place[l.line as usize] = i as u32; }
        let np: Vec<u32> = all.iter().map(|l| l.np).collect();
        drop((all, refused));

        let mut s = Sorted { at: vec![vec![]; np.len().div_ceil(batch)], np, batch, file: std::fs::File::options().read(true).write(true).create(true).truncate(true).open(scratch)?, path: scratch.into() };
        let mut wait: Vec<Vec<u8>> = vec![vec![]; s.at.len()];
        let mut z = zstd::bulk::Compressor::new(3)?;
        let mut end = 0u64;
        let mut flush = |file: &mut std::fs::File, at: &mut Vec<(u64, u32)>, b: &mut Vec<u8>| -> Result<()> {
            let c = z.compress(b)?;
            file.write_all(&(b.len() as u32).to_le_bytes())?;
            file.write_all(&c)?;
            at.push((end, c.len() as u32));
            end += 4 + c.len() as u64;
            // a large torrent must not leave its room behind
            *b = vec![];
            Ok(())
        };
        s.file.rewind()?;
        for (p, base) in paths.iter().zip(&from) {
            blocks(p, |l| Tor::parse(l), |first, v| {
                for (i, t) in v.into_iter().enumerate() {
                    let n = *place.get(base + first + i).context("a dump that changes")?;
                    if n == u32::MAX { continue; }
                    let t = t.context("a dump that changes")?;
                    let k = n as usize / batch;
                    let b = &mut wait[k];
                    b.extend_from_slice(&n.to_le_bytes());
                    b.extend_from_slice(&t.ih);
                    put_var(b, t.size);
                    put_var(b, t.time);
                    put_str(b, &t.addr);
                    put_str(b, &t.body);
                    if b.len() >= 1 << 16 { flush(&mut s.file, &mut s.at[k], b)?; }
                }
                Ok(())
            })?;
        }
        for (k, b) in wait.iter_mut().enumerate() { if !b.is_empty() { flush(&mut s.file, &mut s.at[k], b)?; } }
        Ok(s)
    }
}

impl Source for Sorted {
    fn len(&self) -> usize { self.np.len() }
    fn load(&self, r: std::ops::Range<usize>) -> Result<std::borrow::Cow<'_, [Tor]>> {
        use std::io::{Read, Seek, SeekFrom};
        if r.is_empty() { return Ok(vec![].into()); }
        anyhow::ensure!(r.start % self.batch == 0 && r.len() <= self.batch, "another batch");
        let mut v: Vec<(u32, Tor)> = Vec::with_capacity(r.len());
        let mut f = &self.file;
        for (at, n) in &self.at[r.start / self.batch] {
            f.seek(SeekFrom::Start(*at))?;
            let mut b = vec![0; 4 + *n as usize];
            f.read_exact(&mut b)?;
            let raw = zstd::bulk::decompress(&b[4..], u32::from_le_bytes(b[..4].try_into().unwrap()) as usize)?;
            let mut c = Cur(&raw);
            while !c.0.is_empty() {
                let n = u32::from_le_bytes(c.take(4)?.try_into().unwrap());
                let ih = c.take(20)?.try_into().unwrap();
                let (size, time) = (c.var()?, c.var()?);
                v.push((n, Tor { ih, np: self.np[n as usize], size, time, addr: c.str()?.to_vec(), body: c.str()?.to_vec() }));
            }
        }
        v.par_sort_unstable_by_key(|x| x.0);
        anyhow::ensure!(v.len() == r.len(), "a broken scratch file");
        Ok(v.into_iter().map(|x| x.1).collect())
    }
}

/// Lists of one batch for one range of hashes: gap to the hash before, how many, gaps between groups.
struct Run { left: Vec<u8>, at: usize, hash: u32, gids: Vec<u32>, base: u32 }

impl Run {
    /// The next word; false at the end.
    fn next(&mut self) -> Result<bool> {
        let mut c = Cur(&self.left[self.at..]);
        if c.0.is_empty() { return Ok(false); }
        self.hash += c.var()? as u32;
        let mut g = self.base;
        self.gids.clear();
        for _ in 0..c.var()? { g += c.var()? as u32; self.gids.push(g); }
        self.at = self.left.len() - c.0.len();
        Ok(true)
    }
}

/// batch: torrents in memory at once.
pub fn build(src: &dyn Source, out: &Path, batch: usize) -> Result<Report> {
    use std::io::Write;
    std::fs::create_dir_all(out)?;
    let tmp = out.join("tmp");
    std::fs::create_dir_all(&tmp)?;
    let (mut rec, mut tor, mut live) = (Out::new(out, "rec"), Out::new(out, "tor"), Out::new(out, "live"));
    let (mut files, mut groups, mut sectors) = (0, 0, 0u32);
    let mut starts = vec![];
    // words for corrections and addresses wait on the disk too, by hash and by key
    let side = |n: &str| (0..PARTS).map(|h| Ok(std::io::BufWriter::new(std::fs::File::create(tmp.join(format!("{n}{h}")))?))).collect::<Result<Vec<_>>>();
    let (mut hints, mut addrs, mut addr_bytes) = (side("hint")?, side("addr")?, 0);
    let batches = src.len().div_ceil(batch).max(1);
    for n in 0..batches {
        let range = n * batch..((n + 1) * batch).min(src.len());
        let tors = src.load(range.clone())?;
        // more chunks than cores: big torrents make them uneven
        let step = (tors.len() / 200).clamp(200, 5000);
        let mut chunks: Vec<Chunk> = tors.par_chunks(step).enumerate().map(|(i, t)| chunk(t, (range.start + i * step) as u32)).collect();
        starts.push(sectors * SLOTS);
        let mut bases = vec![];
        for c in &mut chunks {
            bases.push(sectors * SLOTS);
            rec.put(&std::mem::take(&mut c.sectors))?;
            tor.put(&c.first.iter().flat_map(|f| (f + sectors * SLOTS).to_le_bytes()).collect::<Vec<_>>())?;
            sectors += c.used;
            files += c.files;
            groups += c.groups;
        }
        live.put(&tors.iter().map(|t| peers_byte(t.np)).collect::<Vec<_>>())?;
        for t in tors.iter().filter(|t| !t.addr.is_empty()) {
            let (k, w) = (crate::addr::key(&t.ih), &t.addr);
            let o = &mut addrs[k[0] as usize * PARTS / 256];
            o.write_all(&k)?;
            o.write_all(&[w.len() as u8])?;
            o.write_all(w)?;
            addr_bytes += 7 + w.len();
        }
        drop(tors);
        let base = starts[n];
        hints.par_iter_mut().enumerate().map(|(h, hints)| -> Result<()> {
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
            let mut o = zstd::Encoder::new(std::fs::File::create(tmp.join(format!("{h}.{n}")))?, 1)?;
            let (mut buf, mut prev) = (vec![], 0);
            let few = if batches > 1 { 2 } else { HINT_MIN };
            for same in v.chunk_by_mut(|a, b| a.0 == b.0) {
                for x in same.iter() { if x.2.len() >= few && hintable(x.1) { hints.write_all(&[x.1.len() as u8])?; hints.write_all(x.1)?; hints.write_all(&(x.2.len() as u32).to_le_bytes())?; } }
                // words with the same hash share a list: records tell them apart
                let (one, rest) = same.split_first_mut().unwrap();
                if !rest.is_empty() { for r in rest { one.2.append(&mut r.2); } one.2.sort_unstable(); one.2.dedup(); }
                put_var(&mut buf, (one.0 - prev) as u64);
                prev = one.0;
                put_var(&mut buf, one.2.len() as u64);
                let mut at = base;
                for g in &one.2 { put_var(&mut buf, (g - at) as u64); at = *g; }
                if buf.len() > 1 << 20 { std::io::Write::write_all(&mut o, &buf)?; buf.clear(); }
            }
            std::io::Write::write_all(&mut o, &buf)?;
            o.finish()?;
            Ok(())
        }).collect::<Result<()>>()?;
        if batches > 1 { eprintln!("batch {} of {batches}: {} torrents, {} groups", n + 1, range.end, groups); }
    }
    let mut sizes = vec![rec.end()?, tor.end()?, live.end()?];

    let (mut post, mut terms, mut more) = (Out::new(out, "post"), Out::new(out, "terms"), vec![]);
    let (mut words, mut per_part) = (0u64, 0u32);
    // fewer at once where there are fewer cores: such a machine has little memory as well
    for some in (0..PARTS).collect::<Vec<_>>().chunks(rayon::current_num_threads().clamp(1, 4)) {
        let made: Vec<(Vec<u8>, Vec<(u32, Place)>)> = some.par_iter().map(|h| merge(&tmp, *h, &starts)).collect::<Result<_>>()?;
        for (&h, (lists, mut items)) in some.iter().zip(made) {
            for i in &mut items { if let Place::List { at, .. } = &mut i.1 { *at += post.at; } }
            post.put(&lists)?;
            words += items.len() as u64;
            // hashes are even: every range gets as many pages as the first one
            if h == 0 { per_part = ((items.len() as f64 / (per_page(&items, put_words, false) * 0.9)).ceil() as u32).max(1); }
            terms.put(&pages_at(&items, |t| t.0, put_words, false, h as u32 * per_part, per_part, per_part * PARTS as u32, &mut more))?;
            for n in 0..batches { std::fs::remove_file(tmp.join(format!("{h}.{n}")))?; }
        }
    }
    terms.put(&more)?;
    sizes.extend([post.end()?, terms.end()?]);
    let least = HINT_MIN.max((groups / 600_000) as usize) as u32;
    let mut often = vec![];
    for (h, mut w) in hints.into_iter().enumerate() {
        w.flush()?;
        drop(w);
        let p = tmp.join(format!("hint{h}"));
        let b = std::fs::read(&p)?;
        let mut m: HashMap<&[u8], u32> = HashMap::new();
        let mut c = Cur(&b);
        while !c.0.is_empty() { let n = c.u8()? as usize; let w = c.take(n)?; *m.entry(w).or_default() += u32::from_le_bytes(c.take(4)?.try_into().unwrap()); }
        often.extend(m.into_iter().filter(|h| h.1 >= least).map(|(w, n)| (w.to_vec(), n)));
        std::fs::remove_file(p)?;
    }
    let (b, hint_pages) = hint_pages(often);
    let mut hint = Out::new(out, "hint");
    hint.put(&b)?;
    sizes.push(hint.end()?);
    drop(b);
    // nodes do not keep addresses of others
    let (mut o, mut p) = (Out::new(out, "addr"), crate::addr::Pages::new(addr_bytes));
    for (h, mut w) in addrs.into_iter().enumerate() {
        w.flush()?;
        drop(w);
        let f = tmp.join(format!("addr{h}"));
        let b = std::fs::read(&f)?;
        let mut v: Vec<(&[u8], &[u8])> = vec![];
        let mut c = Cur(&b);
        while !c.0.is_empty() { let k = c.take(10)?; let n = c.u8()? as usize; v.push((k, c.take(n)?)); }
        v.sort_unstable();
        let mut done = vec![];
        for (k, a) in v { p.put(k.try_into().unwrap(), a, &mut done); }
        o.put(&done)?;
        std::fs::remove_file(f)?;
    }
    if addr_bytes > 0 {
        let mut done = vec![];
        p.end(&mut done);
        o.put(&done)?;
        sizes.push(o.end()?);
    }
    std::fs::remove_dir(&tmp)?;
    let meta = serde_json::json!({"v": 1, "rules": text::RULES, "dict": dict_id(), "torrents": src.len(), "groups": groups, "files": files, "words": words,
        "sectors": sectors, "term_pages": per_part * PARTS as u32, "hint_pages": hint_pages, "sizes": sizes.iter().map(|s| (s.0.to_string(), s.1.into())).collect::<serde_json::Map<_, _>>()});
    std::fs::write(out.join("seg.json"), serde_json::to_string(&meta)?)?;
    Ok(Report { torrents: src.len(), groups, files, words, sizes })
}

/// Lists of all batches for a range of hashes: the long ones as bytes, and where each word is.
fn merge(tmp: &Path, h: usize, starts: &[u32]) -> Result<(Vec<u8>, Vec<(u32, Place)>)> {
    let mut runs = vec![];
    let mut heap = std::collections::BinaryHeap::new();
    for (n, base) in starts.iter().enumerate() {
        let mut r = Run { left: zstd::decode_all(std::fs::File::open(tmp.join(format!("{h}.{n}")))?)?, at: 0, hash: 0, gids: vec![], base: *base };
        if r.next()? { heap.push(std::cmp::Reverse((r.hash, n))); }
        runs.push(r);
    }
    let (mut post, mut items, mut p, mut g) = (vec![], vec![], Packer::new(9, false), vec![]);
    while let Some(&std::cmp::Reverse((hash, _))) = heap.peek() {
        g.clear();
        // batches in order: numbers of a later one are larger
        while let Some(&std::cmp::Reverse((x, n))) = heap.peek() {
            if x != hash { break; }
            heap.pop();
            g.extend_from_slice(&runs[n].gids);
            if runs[n].next()? { heap.push(std::cmp::Reverse((runs[n].hash, n))); }
        }
        if g.len() <= INLINE { items.push((hash, Place::Here(g.clone()))); continue; }
        let b = put_list(&g, &mut p);
        items.push((hash, Place::List { count: g.len() as u32, at: post.len() as u64, len: b.len() as u32 }));
        post.extend_from_slice(&b);
    }
    Ok((post, items))
}

/// A word that people type and mistype: letters only.
fn hintable(w: &[u8]) -> bool {
    std::str::from_utf8(w).is_ok_and(|w| { let n = w.chars().count(); (4..=20).contains(&n) && w.chars().all(char::is_alphabetic) })
}

/// Pages of words with their counts, under the hash of each form that lacks one letter, and under their own.
fn hint_pages(mut words: Vec<(Vec<u8>, u32)>) -> (Vec<u8>, u32) {
    // in the order of their bytes in a page, so that numbers compare as words do
    let rec = |w: &(Vec<u8>, u32)| { let mut o = vec![]; put_str(&mut o, &w.0); o.push(peers_byte(w.1)); o };
    words.par_sort_by_cached_key(rec);
    let mut e: Vec<(u32, u32)> = words.par_iter().enumerate().flat_map_iter(|(i, w)| {
        let mut keys: Vec<u32> = text::deletes(std::str::from_utf8(&w.0).unwrap()).iter().map(|d| crc(d.as_bytes())).chain([crc(&w.0)]).collect();
        keys.sort_unstable();
        keys.dedup();
        keys.into_iter().map(move |k| (k, i as u32))
    }).collect();
    e.par_sort_unstable();
    pages(&e, |x| x.0, |v| v.iter().flat_map(|x| rec(&words[x.1 as usize])).collect(), true, 0.85)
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
