//! The segment builder of segidx.rs for segments bigger than memory: sorts on disk, writes the same bytes.
//! 250k torrents have ~2 M documents, ~30 M postings and ~60 M deletion/prefix keys; here only the term list stays in memory.
use crate::segidx::*;
use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashSet};
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};

/// Byte records sorted as strings: runs of cap bytes in files, merged at the end.
pub struct Sorter { dir: String, name: String, cap: usize, buf: Vec<u8>, at: Vec<(u32, u32)>, runs: usize }

struct Run { r: BufReader<File> }
impl Run {
    fn next(&mut self) -> Option<Vec<u8>> { let mut v = vec![]; self.next_into(&mut v).then_some(v) }
    /// The next record in place of what v held; false: no more.
    fn next_into(&mut self, v: &mut Vec<u8>) -> bool {
        let mut l = [0u8; 4];
        if self.r.read_exact(&mut l).is_err() { return false; }
        v.resize(u32::from_le_bytes(l) as usize, 0);
        // a record cut short: the disk is full or broken, no segment is better than a wrong one
        self.r.read_exact(v).expect("sort run");
        true
    }
}

/// The keys of a term, sorted, each once, in one buffer: del_keys() and pre_keys() of segidx.rs without a hash table
/// and an allocation per key (they took a third of a build).
#[derive(Default)]
struct Keys { text: String, at: Vec<(u32, u32)> }
impl Keys {
    fn clear(&mut self) { self.text.clear(); self.at.clear(); }
    /// w without the characters number i and j (j > i; past the end: nothing more is left out)
    fn add(&mut self, w: &[char], i: usize, j: usize) {
        let o = self.text.len() as u32;
        for (n, &c) in w.iter().enumerate() { if n != i && n != j { self.text.push(c); } }
        self.at.push((o, self.text.len() as u32));
    }
    fn get(&self, k: usize) -> &str { let (a, b) = self.at[k]; &self.text[a as usize..b as usize] }
    fn len(&self) -> usize { self.at.len() }
    /// UTF-8 sorts as the characters do
    fn sort(&mut self) {
        let b = self.text.as_bytes();
        let s = |x: &(u32, u32)| &b[x.0 as usize..x.1 as usize];
        self.at.sort_unstable_by(|x, y| s(x).cmp(s(y)));
        self.at.dedup_by(|x, y| s(x) == s(y));
    }
}
const NO: usize = usize::MAX;
fn del_keys(w: &[char], k: &mut Keys) {
    k.clear();
    if !crate::segidx::has_del_keys(w) { return; }
    k.add(w, NO, NO);
    for i in 0..w.len() {
        // the same letter twice in a row: leaving out either gives the same key
        if i > 0 && w[i] == w[i - 1] { continue; }
        k.add(w, i, NO);
        if w.len() >= 4 { for j in i + 1..w.len() { k.add(w, i, j); } }
    }
    k.sort();
}
fn pre_keys(w: &[char], k: &mut Keys) {
    k.clear();
    if w.len() < 4 || w.contains(&'_') { return; }
    for l in 3..=(w.len() - 1).min(crate::segidx::PRE_MAX) {
        k.add(&w[..l], NO, NO);
        if l >= 4 { for i in 0..l { k.add(&w[..l], i, NO); } }
    }
    k.sort();
}

impl Sorter {
    pub fn new(dir: &str, name: &str, cap: usize) -> Sorter { Sorter { dir: dir.into(), name: name.into(), cap, buf: vec![], at: vec![], runs: 0 } }
    fn path(&self, i: usize) -> String { format!("{}/{}.{i}", self.dir, self.name) }

    pub fn push(&mut self, parts: &[&[u8]]) {
        let n: usize = parts.iter().map(|p| p.len()).sum();
        if !self.at.is_empty() && self.buf.len() + n + 8 * self.at.len() > self.cap { self.spill(); }
        let o = self.buf.len() as u32;
        for p in parts { self.buf.extend_from_slice(p); }
        self.at.push((o, n as u32));
    }

    fn spill(&mut self) {
        let b = &self.buf;
        self.at.sort_unstable_by(|x, y| b[x.0 as usize..(x.0 + x.1) as usize].cmp(&b[y.0 as usize..(y.0 + y.1) as usize]));
        let mut w = BufWriter::with_capacity(1 << 20, File::create(self.path(self.runs)).expect("sort run"));
        for &(o, n) in &self.at {
            w.write_all(&n.to_le_bytes()).expect("sort run");
            w.write_all(&b[o as usize..(o + n) as usize]).expect("sort run");
        }
        w.flush().expect("sort run");
        self.runs += 1;
        self.buf.clear(); self.at.clear();
    }

    /// Calls f with every record in order.
    pub fn each(mut self, mut f: impl FnMut(&[u8])) {
        if !self.at.is_empty() { self.spill(); }
        (self.buf, self.at) = (vec![], vec![]);
        let mut runs: Vec<Run> = (0..self.runs).map(|i| Run { r: BufReader::with_capacity(256 << 10, File::open(self.path(i)).expect("sort run")) }).collect();
        // open files stay readable: the names can go at once
        for i in 0..self.runs { let _ = std::fs::remove_file(self.path(i)); }
        let mut h: BinaryHeap<Reverse<(Vec<u8>, usize)>> = BinaryHeap::new();
        for (i, r) in runs.iter_mut().enumerate() { if let Some(v) = r.next() { h.push(Reverse((v, i))); } }
        while let Some(mut top) = h.peek_mut() {
            f(&top.0.0);
            let i = top.0.1;
            if !runs[i].next_into(&mut top.0.0) { std::collections::binary_heap::PeekMut::pop(top); }
        }
    }
}

/// A string so that byte order of what follows can't mix with it: 0 -> 0 255, end = 0 0.
fn esc(s: &str) -> Vec<u8> {
    let mut v = Vec::with_capacity(s.len() + 2);
    for &b in s.as_bytes() { v.push(b); if b == 0 { v.push(255); } }
    v.extend_from_slice(&[0, 0]);
    v
}
/// The string back and the length it took.
fn unesc(b: &[u8]) -> (String, usize) {
    let (mut v, mut i) = (vec![], 0);
    loop {
        if b[i] == 0 { if b[i + 1] == 0 { return (String::from_utf8(v).expect("utf-8"), i + 2); } v.push(0); i += 2; } else { v.push(b[i]); i += 1; }
    }
}
fn be4(b: &[u8]) -> u32 { u32::from_be_bytes(b[..4].try_into().unwrap()) }
fn be8(b: &[u8]) -> u64 { u64::from_be_bytes(b[..8].try_into().unwrap()) }

/// A whole file mapped for reading: the kernel drops its pages when memory is short.
struct Map { p: *const u8, n: usize }
impl Map {
    fn open(path: &str) -> Map {
        use std::os::fd::AsRawFd;
        let f = File::open(path).expect("map");
        let n = f.metadata().expect("map").len() as usize;
        if n == 0 { return Map { p: std::ptr::NonNull::dangling().as_ptr(), n }; }
        let p = unsafe { libc::mmap(std::ptr::null_mut(), n, libc::PROT_READ, libc::MAP_SHARED, f.as_raw_fd(), 0) };
        assert!(p != libc::MAP_FAILED, "mmap {path}");
        Map { p: p as *const u8, n }
    }
    fn all(&self) -> &[u8] { unsafe { std::slice::from_raw_parts(self.p, self.n) } }
}
impl Drop for Map { fn drop(&mut self) { if self.n > 0 { unsafe { libc::munmap(self.p as *mut _, self.n); } } } }

/// Numbered files of at most shard bytes, written as the blobs come.
struct Shards { dir: String, kind: String, shard: usize, w: Option<BufWriter<File>>, len: usize, names: Vec<String>, first: Vec<serde_json::Value>, done: Vec<(String, usize)> }
impl Shards {
    fn new(dir: &str, kind: &str, shard: usize) -> Shards { Shards { dir: dir.into(), kind: kind.into(), shard, w: None, len: 0, names: vec![], first: vec![], done: vec![] } }
    /// Returns (number of the file from 1, offset in it).
    fn add(&mut self, bucket: usize, blob: &[u8]) -> (u64, u64) {
        if self.w.is_none() || self.len + blob.len() > self.shard {
            self.close();
            let name = format!("{}-{:03}.bin", self.kind, self.names.len());
            self.w = Some(BufWriter::with_capacity(1 << 20, File::create(format!("{}/{name}", self.dir)).expect("write segment file")));
            self.first.push(serde_json::json!([bucket, name]));
            self.names.push(name);
        }
        let o = self.len;
        self.w.as_mut().unwrap().write_all(blob).expect("write segment file");
        self.len += blob.len();
        (self.names.len() as u64, o as u64)
    }
    fn close(&mut self) {
        if let Some(mut w) = self.w.take() { w.flush().expect("write segment file"); self.done.push((self.names.last().unwrap().clone(), self.len)); }
        self.len = 0;
    }
}

/// buckets() of segidx.rs: the number of buckets follows from the total size, so the entries wait in a file first.
struct Buckets { dir: String, kind: String, w: BufWriter<File>, total: usize }
impl Buckets {
    fn new(dir: &str, kind: &str) -> Buckets { Buckets { dir: dir.into(), kind: kind.into(), w: BufWriter::with_capacity(1 << 20, File::create(format!("{dir}/{kind}.entries")).expect("entries")), total: 0 } }
    fn push(&mut self, h: u64, e: &[u8]) {
        self.total += e.len();
        for p in [&(e.len() as u32 + 8).to_le_bytes()[..], &h.to_be_bytes(), e] { self.w.write_all(p).expect("entries"); }
    }
    fn finish(mut self, target: f64, shard: usize, cap: usize, out: &mut Out) -> serde_json::Value {
        self.w.flush().expect("entries");
        let nb = ((self.total as f64 / target) as usize).max(1);
        let path = format!("{}/{}.entries", self.dir, self.kind);
        let mut s = Sorter::new(&self.dir, &format!("{}.b", self.kind), cap);
        let mut r = Run { r: BufReader::with_capacity(1 << 20, File::open(&path).expect("entries")) };
        let mut n = 0u32;
        while let Some(v) = r.next() { s.push(&[&((be8(&v) % nb as u64) as u32).to_be_bytes(), &n.to_be_bytes(), &v[8..]]); n += 1; }
        drop(r);
        let _ = std::fs::remove_file(&path);
        let mut sizes = vec![0usize; nb];
        let mut sh = Shards::new(out.dir.as_ref().unwrap(), &self.kind, shard);
        let (mut cur, mut raw, mut bytes) = (0, vec![], 0);
        let mut flush = |b: usize, raw: &mut Vec<u8>| { if !raw.is_empty() { sizes[b] = raw.len(); bytes += raw.len(); sh.add(b, raw); raw.clear(); } };
        s.each(|v| { let b = be4(v) as usize; if b != cur { flush(cur, &mut raw); cur = b; } raw.extend_from_slice(&v[8..]); });
        flush(cur, &mut raw);
        sh.close();
        out.files.append(&mut sh.done);
        serde_json::json!({"B": nb, "sizes": pack_sizes(&sizes), "shards": sh.first, "bytes": bytes})
    }
}

/// aux_buckets() of segidx.rs with the keys sorted on disk in one pass.
#[allow(clippy::too_many_arguments)]
fn aux(terms: &Terms, top: usize, keys: fn(&[char], &mut Keys), target: f64, kind: &str, z: &mut Z, dict_name: &str, shard: usize, tmp: &str, cap: usize, out: &mut Out) -> serde_json::Value {
    let mut est = 0usize;
    let (mut w, mut ks): (Vec<char>, Keys) = (vec![], Keys::default());
    for i in 0..terms.len() {
        w.clear(); w.extend(terms.term(i).chars());
        keys(&w, &mut ks);
        est += ks.len() * (terms.term(i).len() + 8);
    }
    let est = (est as f64 * 0.6) as usize;
    let nb = ((est as f64 / target) as usize).max(1);
    let mut s = Sorter::new(tmp, kind, cap);
    for i in 0..terms.len() {
        w.clear(); w.extend(terms.term(i).chars());
        keys(&w, &mut ks);
        for k in 0..ks.len() {
            let key = ks.get(k);
            let h = h64(key);
            s.push(&[&((h % nb as u64) as u32).to_be_bytes(), &h.to_be_bytes(), &(i as u32).to_be_bytes(), &(k as u16).to_be_bytes(), key.as_bytes()]);
        }
    }
    let mut sizes = vec![0usize; nb];
    let mut sh = Shards::new(out.dir.as_ref().unwrap(), kind, shard);
    let mut bytes = 0;
    let (mut bno, mut bucket): (usize, Vec<u8>) = (0, vec![]);
    let (mut gh, mut gkey, mut items): (Option<[u8; 12]>, String, Vec<u32>) = (None, String::new(), vec![]);
    let group = |key: &str, items: &mut Vec<u32>, bucket: &mut Vec<u8>| {
        // term numbers are in the order of the terms
        items.sort_unstable_by_key(|&i| (Reverse(terms.info(i as usize).0), i));
        items.truncate(top);
        put_str(key, bucket, 300); varint(items.len() as u64, bucket);
        for &i in items.iter() {
            let (df, f) = terms.info(i as usize);
            put_str(terms.term(i as usize), bucket, 300);
            for v in [df, f.0, f.1, f.2] { varint(v, bucket); }
        }
        items.clear();
    };
    let mut flush = |b: usize, raw: &mut Vec<u8>| { if !raw.is_empty() { let blob = z.z(raw); raw.clear(); sizes[b] = blob.len(); bytes += blob.len(); sh.add(b, &blob); } };
    s.each(|v| {
        if gh.is_none_or(|g| g != v[..12]) {
            if gh.is_some() { group(&gkey, &mut items, &mut bucket); }
            let b = be4(v) as usize;
            if b != bno { flush(bno, &mut bucket); bno = b; }
            gh = Some(v[..12].try_into().unwrap());
            gkey = std::str::from_utf8(&v[18..]).expect("utf-8").to_string();
        }
        items.push(be4(&v[12..]));
    });
    if gh.is_some() { group(&gkey, &mut items, &mut bucket); }
    flush(bno, &mut bucket);
    sh.close();
    out.files.append(&mut sh.done);
    serde_json::json!({"B": nb, "sizes": pack_sizes(&sizes), "shards": sh.first, "bytes": bytes, "dict": dict_name})
}

/// Builds one segment into out.dir (root.json last). tmp: a directory for the sort files. cap: bytes one sort keeps in memory.
/// A torrent that comes twice is taken once.
pub fn build(tors: impl Iterator<Item = Tor>, d: &Dicts, c: &Cfg, tmp: &str, cap: usize, out: &mut Out) {
    let dir = out.dir.clone().expect("a directory");
    let file = |n: &str| BufWriter::with_capacity(1 << 20, File::create(n).expect("write"));
    // torrents: tors.bin, peers.bin, the sizes, and a row per file
    let mut rows = Sorter::new(tmp, "rows", cap);
    let (mut ft, mut fp) = (file(&format!("{dir}/tors.bin")), file(&format!("{dir}/peers.bin")));
    let mut seen: HashSet<[u8; 20]> = HashSet::new();
    let mut sizes: Vec<(u64, u32, u32)> = vec![];
    let (mut nt, mut has_peers) = (0u32, false);
    for t in tors {
        if !seen.insert(t.ih) { continue; }
        ft.write_all(&t.ih).expect("tors.bin");
        let mut pb = [0u8; PEER_SLOTS * 6];
        for (k, a) in t.pa.iter().take(PEER_SLOTS).enumerate() { pb[k * 6..k * 6 + 6].copy_from_slice(a); has_peers = true; }
        fp.write_all(&pb).expect("peers.bin");
        let tname = esc(&clean(&t.name));
        for (n, (fi, path, size)) in t.files.iter().enumerate() {
            if *size >= SIZE_MIN { sizes.push((*size, nt, *fi)); }
            let fname = clean(path.rsplit('/').next().unwrap_or(path));
            rows.push(&[&h128(&fname.to_lowercase()), &size.to_be_bytes(), &(!t.seeders).to_be_bytes(), &nt.to_be_bytes(), &(n as u32).to_be_bytes(), &fi.to_be_bytes(), &esc(&fname), &tname]);
        }
        nt += 1;
    }
    drop(seen);
    ft.flush().expect("tors.bin"); fp.flush().expect("peers.bin");
    drop((ft, fp));
    // documents: the same name and size; ordered by popularity, docid = rank
    let mut ds = Sorter::new(tmp, "docs", cap);
    struct G { key: Vec<u8>, score: u64, refs: Vec<(u32, u32)>, fname: Vec<u8>, tname: Vec<u8> }
    let mut g: Option<G> = None;
    let put = |g: G, ds: &mut Sorter| {
        let mut r = vec![];
        varint(g.refs.len() as u64, &mut r);
        for (t, f) in g.refs { varint(t as u64, &mut r); varint(f as u64, &mut r); }
        ds.push(&[&(!g.score).to_be_bytes(), &g.fname, &g.key[16..24], &g.tname, &r]);
    };
    rows.each(|v| {
        if g.as_ref().is_none_or(|g| g.key != v[..24]) {
            if let Some(o) = g.take() { put(o, &mut ds); }
            let n = unesc(&v[44..]).1;
            g = Some(G { key: v[..24].to_vec(), score: 0, refs: vec![], fname: v[44..44 + n].to_vec(), tname: v[44 + n..].to_vec() });
        }
        let g = g.as_mut().unwrap();
        g.score += !be8(&v[24..]) + 1;
        if g.refs.len() < 8 { g.refs.push((be4(&v[32..]), be4(&v[40..]))); }
    });
    if let Some(o) = g.take() { put(o, &mut ds); }
    // records in the order of docids, and a (term, docid) for every word
    let mut post = Sorter::new(tmp, "post", cap);
    let recp = format!("{tmp}/recs");
    let mut fr = file(&recp);
    let mut at: Vec<u64> = vec![0];
    ds.each(|v| {
        let (fname, n) = unesc(&v[8..]);
        let size = be8(&v[8 + n..]);
        let (tname, m) = unesc(&v[16 + n..]);
        let mut b = vec![];
        varint(!be8(v), &mut b); varint(size, &mut b);
        b.extend_from_slice(&v[16 + n + m..]);
        put_str(&fname, &mut b, 300); put_str(&tname, &mut b, 200);
        fr.write_all(&b).expect("recs");
        let id = (at.len() - 1) as u32;
        at.push(at.last().unwrap() + b.len() as u64);
        for (t, here) in rec_terms(&fname, &tname) { post.push(&[t.as_bytes(), &[0], &id.to_be_bytes(), &[here as u8]]); }
    });
    fr.flush().expect("recs");
    drop(fr);
    let recs = Map::open(&recp);
    let _ = std::fs::remove_file(&recp);
    // terms
    let (mut zr, mut cb) = (Z::new(c.level, &d.rec), Vec::<u8>::new());
    let mut main = Buckets::new(tmp, "main");
    let mut deep = Shards::new(&dir, "deep", c.shard);
    let mut terms = Terms::default();
    let mut freq: Vec<(String, u64)> = vec![];
    let (mut inline_recs, mut deep_recs, mut deep_bytes, mut npost) = (0usize, 0usize, 0usize, 0usize);
    let cap_ids = H_INLINE + c.deep;
    let mut list = crate::words::Packer::new(file(&format!("{dir}/terms.bin"))).expect("word list");
    let mut finish = |term: &str, ids: &[(u32, bool)], df: u64| {
        if crate::words::dict_word(term) { list.push(term.as_bytes(), df).expect("word list"); }
        let (inl, dp) = pick_inline(ids);
        let all = recs.all();
        let mut cat = |xs: &[u32]| { cb.clear(); for &i in xs { cb.extend_from_slice(&all[at[i as usize] as usize..at[i as usize + 1] as usize]); } zr.z(&cb) };
        let blob = cat(&inl);
        let (mut dfile, mut doff, mut dlen) = (0u64, 0u64, 0u64);
        if !dp.is_empty() {
            let db = cat(&dp);
            (dfile, doff) = deep.add(0, &db);
            dlen = db.len() as u64;
            deep_bytes += db.len();
        }
        let mut e = vec![];
        put_str(term, &mut e, 300);
        for v in [df, inl.len() as u64, dp.len() as u64, dfile, doff, dlen, blob.len() as u64] { varint(v, &mut e); }
        e.extend_from_slice(&blob);
        main.push(h64(term), &e);
        npost += df as usize; inline_recs += inl.len(); deep_recs += dp.len();
        if df as usize > H_INLINE { freq.push((term.to_string(), df)); }
        terms.push(term, df, (dfile, doff, dlen));
    };
    let (mut term, mut ids, mut df): (Vec<u8>, Vec<(u32, bool)>, u64) = (vec![], vec![], 0);
    post.each(|v| {
        let t = &v[..v.len() - 6];
        if df > 0 && t != term { finish(std::str::from_utf8(&term).expect("utf-8"), &ids, df); ids.clear(); df = 0; }
        if df == 0 { term.clear(); term.extend_from_slice(t); }
        df += 1;
        if ids.len() < cap_ids { ids.push((be4(&v[v.len() - 5..]), v[v.len() - 1] == 1)); }
    });
    if df > 0 { finish(std::str::from_utf8(&term).expect("utf-8"), &ids, df); }
    let ndocs = at.len() - 1;
    drop((recs, at));
    deep.close();
    out.files.append(&mut deep.done);
    freq.sort_by(|a, b| b.1.cmp(&a.1));
    let fb: String = freq.iter().map(|(t, d)| format!("{t}\t{d}\n")).collect();
    out.push(("freq.bin".into(), zlib9(fb.as_bytes())));
    list.finish().and_then(|mut w| w.flush()).expect("word list");
    out.files.push(("terms.bin".into(), std::fs::metadata(format!("{dir}/terms.bin")).expect("word list").len() as usize));
    out.files.push(("tors.bin".into(), nt as usize * 20));
    if has_peers { out.files.push(("peers.bin".into(), nt as usize * PEER_SLOTS * 6)); } else { let _ = std::fs::remove_file(format!("{dir}/peers.bin")); }
    let mut root = serde_json::json!({"fmt": 5, "codec": "zstd", "H": H_INLINE, "deep_cap": c.deep, "ndocs": ndocs,
        "ntorrents": nt, "nterms": terms.len(), "nfreq": freq.len(), "postings": npost, "zdict": d.rec_name,
        "freq": "freq.bin", "terms": "terms.bin", "tors": "tors.bin", "deep": deep.names, "deep_bytes": deep_bytes, "inline_recs": inline_recs, "deep_recs": deep_recs});
    drop(freq);
    root["main"] = main.finish(c.main_kb * 1000.0, c.shard, cap, out);
    sizes.sort_unstable();
    let mut size = Buckets::new(tmp, "size");
    for x in sizes.chunk_by(|a, b| a.0 == b.0) {
        let k = x[0].0.to_string();
        let mut e = vec![];
        let x = &x[..x.len().min(SIZE_CAP)];
        put_str(&k, &mut e, 32); varint(x.len() as u64, &mut e);
        for (_, t, f) in x { varint(*t as u64, &mut e); varint(*f as u64, &mut e); }
        size.push(h64(&k), &e);
    }
    drop(sizes);
    root["size"] = size.finish(c.aux_kb * 1000.0, c.shard, cap, out);
    if has_peers { root["peers"] = serde_json::json!("peers.bin"); root["peer_slots"] = serde_json::json!(PEER_SLOTS); }
    if !c.no_del { root["del"] = aux(&terms, DEL_TOP, del_keys, c.aux_kb * 1000.0, "del", &mut Z::new(c.level, &d.del), &d.del_name, c.shard, tmp, cap, out); }
    root["pre"] = aux(&terms, PRE_TOP, pre_keys, c.aux_kb * 1000.0, "pre", &mut Z::new(c.level, &d.pre), &d.pre_name, c.shard, tmp, cap, out);
    out.push(("root.json".into(), serde_json::to_vec(&root).unwrap()));
}

fn h128(s: &str) -> [u8; 16] {
    use blake2::digest::{Update, VariableOutput};
    let mut h = blake2::Blake2bVar::new(16).unwrap();
    h.update(s.as_bytes());
    let mut o = [0u8; 16];
    h.finalize_variable(&mut o).unwrap();
    o
}

/// The terms in their order, packed: ~30 bytes each instead of ~90.
#[derive(Default)]
struct Terms { text: String, end: Vec<u32>, df: Vec<u32>, f: Vec<(u32, u32, u32)> }
impl Terms {
    fn push(&mut self, t: &str, df: u64, f: (u64, u64, u64)) {
        self.text.push_str(t);
        let n = |x: u64| u32::try_from(x).expect("a segment too big");
        self.end.push(n(self.text.len() as u64)); self.df.push(n(df)); self.f.push((n(f.0), n(f.1), n(f.2)));
    }
    fn len(&self) -> usize { self.end.len() }
    fn term(&self, i: usize) -> &str { &self.text[if i == 0 { 0 } else { self.end[i - 1] as usize }..self.end[i] as usize] }
    fn info(&self, i: usize) -> (u64, (u64, u64, u64)) { let f = self.f[i]; (self.df[i] as u64, (f.0 as u64, f.1 as u64, f.2 as u64)) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn same_bytes_as_in_memory() {
        let base = std::env::temp_dir().join(format!("bdx-ext-{}", std::process::id())).to_string_lossy().into_owned();
        let _ = std::fs::remove_dir_all(&base);
        for d in ["a", "b", "t"] { std::fs::create_dir_all(format!("{base}/{d}")).unwrap(); }
        let words = ["Alpha", "beta", "ёлка", "Кино", "2024", "x265", "日本語", "S01E02", "mkv", "zero\0byte", "2", "II", "5.1"];
        let mut n = 7u64;
        let mut rnd = |m: usize| { n = n.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407); (n >> 33) as usize % m };
        let mut mk = |i: u32| {
            let mut ih = [0u8; 20]; ih[..4].copy_from_slice(&i.to_be_bytes());
            let name = |r: &mut dyn FnMut(usize) -> usize| (0..1 + r(4)).map(|_| if r(3) == 0 { format!("w{}", r(3000)) } else { words[r(words.len())].to_string() }).collect::<Vec<_>>().join(" ");
            let files = (0..rnd(6)).map(|k| (k as u32, format!("dir/{}", name(&mut rnd)), (1 + rnd(5) as u64) << 20)).collect();
            Tor { ih, name: name(&mut rnd), seeders: rnd(5) as u64, files, pa: (0..rnd(3)).map(|k| [1, 2, 3, k as u8, 0, 9]).collect() }
        };
        let tors: Vec<Tor> = (0..4000).map(&mut mk).collect();
        let d = Dicts { rec: vec![], del: vec![], pre: vec![], rec_name: "z".into(), del_name: "d".into(), pre_name: "p".into() };
        // small shards and buffers: every kind of file splits, every sort spills
        let c = Cfg { deep: 50, shard: 40_000, pass_pairs: 5000, ..Default::default() };
        let mut a = Out { dir: Some(format!("{base}/a")), files: vec![], mem: vec![] };
        crate::segidx::build(&tors, &d, &c, &mut a);
        let mut b = Out { dir: Some(format!("{base}/b")), files: vec![], mem: vec![] };
        build(tors.into_iter(), &d, &c, &format!("{base}/t"), 50_000, &mut b);
        a.files.sort(); b.files.sort();
        assert_eq!(a.files, b.files);
        assert!(a.files.len() > 12, "{:?}", a.files);
        for (n, _) in &a.files { assert!(std::fs::read(format!("{base}/a/{n}")).unwrap() == std::fs::read(format!("{base}/b/{n}")).unwrap(), "{n} differs"); }
        assert_eq!(std::fs::read_dir(format!("{base}/b")).unwrap().count(), b.files.len());
        assert_eq!(std::fs::read_dir(format!("{base}/t")).unwrap().count(), 0);
        let _ = std::fs::remove_dir_all(&base);
    }
}
