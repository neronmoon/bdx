//! Two-round index segment builder (read by client-rs/search).
//!
//! A segment is a set of static files: main buckets (term -> df + inline records + pointer to deep records),
//! deep records, deletion-index and prefix-index buckets, tors.bin (infohash per torrent id) and root.json.
//! Everything is built in memory: segments here are small (a minute or a quarter of an hour of crawling).
//! Compression dictionaries are shared by all segments and passed in (see train()).
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;

pub const H_INLINE: usize = 200;
pub const PRE_MAX: usize = 8;
pub const PRE_TOP: usize = 16;
pub const DEL_TOP: usize = 32;
const DEL_MAX: usize = 16;

/// files: only the indexed ones (see keep_files), with their index in the torrent.
pub struct Tor { pub ih: [u8; 20], pub name: String, pub seeders: u64, pub files: Vec<(u32, String, u64)>,
    /// up to PEER_SLOTS IPv4 peers (4 bytes address + 2 bytes port, big endian) that had the torrent at crawl time
    pub pa: Vec<[u8; 6]> }

/// peers.bin: PEER_SLOTS * 6 bytes per torrent id (zeros = empty slot)
pub const PEER_SLOTS: usize = 8;
/// size table: at most this many (torrent, file) per size in a segment
pub const SIZE_CAP: usize = 256;
/// files smaller than this are not in the size table (small sizes collide across unrelated files)
pub const SIZE_MIN: u64 = 1 << 20;

/// Files of a torrent that go into the index: at least min_size, at most max_files of them (the largest).
pub fn keep_files<P: Into<String>>(files: Vec<(u32, P, u64)>, c: &Cfg) -> Vec<(u32, String, u64)> {
    let mut f: Vec<(u32, P, u64)> = files.into_iter().filter(|x| x.2 >= c.min_size).collect();
    if c.max_files > 0 && f.len() > c.max_files {
        f.sort_by(|a, b| b.2.cmp(&a.2));
        f.truncate(c.max_files);
        f.sort_by_key(|x| x.0);
    }
    f.into_iter().map(|(i, p, s)| (i, p.into(), s)).collect()
}

/// pass_pairs: deletion/prefix keys held in memory at once (16 bytes each); more keys -> more passes.
pub struct Cfg { pub level: i32, pub min_size: u64, pub max_files: usize, pub deep: usize, pub main_kb: f64, pub aux_kb: f64, pub shard: usize, pub pass_pairs: usize,
    /// without the table of deletions: clients that have the dictionary (words.rs) do not read it
    pub no_del: bool }
impl Default for Cfg {
    fn default() -> Self { Cfg { level: 6, min_size: 256 << 10, max_files: 50, deep: 20000, main_kb: 8.0, aux_kb: 1.5, shard: 90 << 20, pass_pairs: 8 << 20, no_del: false } }
}

/// Shared zstd dictionaries; the names are what root.json points to (relative to the segment, or "/..." from the index root).
pub struct Dicts { pub rec: Vec<u8>, pub del: Vec<u8>, pub pre: Vec<u8>, pub rec_name: String, pub del_name: String, pub pre_name: String }

// ---- text: must match the client's tokenizer (client-rs/search/src/common.rs) ----
fn is_cjk(c: char) -> bool {
    matches!(c as u32, 0x3040..=0x30ff | 0x3400..=0x4dbf | 0x4e00..=0x9fff | 0xac00..=0xd7af | 0xf900..=0xfaff)
}
fn norm(s: &str) -> String { s.to_lowercase().replace('ё', "е") }
fn is_word(c: char) -> bool { c != '_' && c.is_alphanumeric() }

pub fn words(s: &str) -> Vec<String> {
    let n = norm(s);
    let mut out = vec![];
    let cs: Vec<char> = n.chars().collect();
    let mut i = 0;
    while i < cs.len() {
        if !is_word(cs[i]) { i += 1; continue; }
        let st = i;
        while i < cs.len() && is_word(cs[i]) { i += 1; }
        let w = &cs[st..i];
        if !w.iter().any(|&c| is_cjk(c)) {
            if w.len() >= 2 { out.push(w.iter().collect()); }
            continue;
        }
        let mut pos = 0;
        let mut j = 0;
        while j < w.len() {
            if !is_cjk(w[j]) { j += 1; continue; }
            let ms = j;
            while j < w.len() && is_cjk(w[j]) { j += 1; }
            if ms - pos >= 2 { out.push(w[pos..ms].iter().collect()); }
            let r = &w[ms..j];
            if r.len() <= 2 { out.push(r.iter().collect()); } else { for k in 0..r.len() - 1 { out.push(r[k..k + 2].iter().collect()); } }
            pos = j;
        }
        if w.len() - pos >= 2 { out.push(w[pos..].iter().collect()); }
    }
    out
}

pub fn translit(w: &str) -> Option<String> {
    const CYR: [&str; 32] = ["a", "b", "v", "g", "d", "e", "zh", "z", "i", "y", "k", "l", "m", "n", "o", "p", "r", "s", "t",
        "u", "f", "h", "ts", "ch", "sh", "sch", "", "y", "", "e", "yu", "ya"];
    if !w.chars().any(|c| ('а'..='я').contains(&c)) { return None; }
    let mut t = String::new();
    for c in w.chars() {
        if ('а'..='я').contains(&c) { t.push_str(CYR[(c as u32 - 'а' as u32) as usize]); } else { t.push(c); }
    }
    if t.chars().count() >= 2 && t != w { Some(t) } else { None }
}

/// The number of a part, 2 to 10, in any writing. Must match part_no() of client-rs/search/src/plan.rs.
fn part_no(w: &str) -> Option<u32> {
    const ROMAN: [&str; 9] = ["ii", "iii", "iv", "v", "vi", "vii", "viii", "ix", "x"];
    const WORD: [&str; 9] = ["two", "three", "four", "five", "six", "seven", "eight", "nine", "ten"];
    if w.len() > 5 { return None; }
    if let Some(i) = ROMAN.iter().position(|x| *x == w).or_else(|| WORD.iter().position(|x| *x == w)) { return Some(i as u32 + 2); }
    if w.len() <= 2 && w.bytes().all(|b| b.is_ascii_digit()) { return w.parse().ok().filter(|n| (2..=10).contains(n)); }
    None
}

/// rocky_2 for "Rocky II", "Rocky.2": single digits are not terms, and a title with its number is what people look for.
fn part_terms(s: &str) -> Vec<String> {
    let n = norm(s);
    let ws: Vec<&str> = n.split(|c| !is_word(c)).filter(|w| !w.is_empty()).collect();
    let mut out = vec![];
    for (i, p) in ws.windows(2).enumerate() {
        // 5.1, 2.0: channels, versions
        if p[1].len() == 1 && matches!(ws.get(i + 2), Some(&("0" | "1"))) { continue; }
        let Some(k) = part_no(p[1]) else { continue };
        if !(2..=20).contains(&p[0].chars().count()) || !p[0].chars().all(|c| c.is_alphabetic() && !is_cjk(c)) { continue; }
        if let Some(t) = translit(p[0]) { out.push(format!("{t}_{k}")); }
        out.push(format!("{}_{k}", p[0]));
    }
    out
}

/// The terms of a record, sorted, each once, and whether its file name has them (or only the torrent's).
pub fn rec_terms(fname: &str, tname: &str) -> Vec<(String, bool)> {
    let mut ts: Vec<(String, bool)> = vec![];
    for (s, here) in [(fname, true), (tname, false)] {
        for w in words(s) { ts.extend(translit(&w).map(|t| (t, here))); ts.push((w, here)); }
        ts.extend(part_terms(s).into_iter().map(|t| (t, here)));
    }
    ts.sort_unstable_by(|a, b| (&a.0, !a.1).cmp(&(&b.0, !b.1)));
    ts.dedup_by(|b, a| a.0 == b.0);
    ts
}

/// Splits a term's records (docid = rank, is it in the file name) into those kept with the term and the rest: half of
/// the first are the most popular, the others the most popular with the term in the file name. Popular torrents with
/// hundreds of files used to take all the places of a word that stands in their name. Both parts stay in order.
pub fn pick_inline(ids: &[(u32, bool)]) -> (Vec<u32>, Vec<u32>) {
    let mut left = H_INLINE.saturating_sub(H_INLINE / 2);
    let mut inl = vec![false; ids.len()];
    for (i, x) in inl.iter_mut().enumerate() {
        *x = ids.len() <= H_INLINE || i < H_INLINE / 2 || ids[i].1 && left > 0;
        if *x && i >= H_INLINE / 2 { left = left.saturating_sub(1); }
    }
    // not enough of them: by popularity again
    for x in inl.iter_mut() { if left == 0 || ids.len() <= H_INLINE { break; } if !*x { *x = true; left -= 1; } }
    let part = |v: bool| ids.iter().zip(&inl).filter(|x| *x.1 == v).map(|x| x.0.0).collect();
    (part(true), part(false))
}

pub fn h64(s: &str) -> u64 {
    use blake2::digest::{Update, VariableOutput};
    let mut h = blake2::Blake2bVar::new(8).unwrap();
    h.update(s.as_bytes());
    let mut o = [0u8; 8];
    h.finalize_variable(&mut o).unwrap();
    u64::from_le_bytes(o)
}

fn deletes(w: &[char]) -> HashSet<Vec<char>> {
    (0..w.len()).map(|i| { let mut v = w.to_vec(); v.remove(i); v }).collect()
}
fn deletes_upto(w: &[char], d: usize) -> HashSet<Vec<char>> {
    let mut out: HashSet<Vec<char>> = HashSet::from([w.to_vec()]);
    let mut fr = out.clone();
    for _ in 0..d {
        fr = fr.iter().flat_map(|f| deletes(f)).filter(|x| !x.is_empty()).collect();
        out.extend(fr.iter().cloned());
    }
    out
}
fn fuzzy_ok(t: &[char]) -> bool {
    t.len() >= 3 && t.len() <= DEL_MAX && t.iter().filter(|c| c.is_ascii_digit()).count() < 4 && !t.iter().any(|&c| is_cjk(c))
}
fn is_digits(t: &[char]) -> bool { !t.is_empty() && t.iter().all(|c| c.is_numeric()) }

// ---- binary encoding ----
pub fn varint(mut n: u64, out: &mut Vec<u8>) {
    while n >= 0x80 { out.push((n as u8 & 0x7f) | 0x80); n >>= 7; }
    out.push(n as u8);
}
pub fn put_str(s: &str, out: &mut Vec<u8>, cap: usize) {
    let b = s.as_bytes();
    let b = &b[..b.len().min(cap)];
    varint(b.len() as u64, out);
    out.extend_from_slice(b);
}
pub fn clean(s: &str) -> String { s.replace(['\t', '\n', '\r', '\x01'], " ") }

pub fn zlib9(data: &[u8]) -> Vec<u8> {
    let mut e = flate2::write::ZlibEncoder::new(vec![], flate2::Compression::new(9));
    e.write_all(data).unwrap();
    e.finish().unwrap()
}
pub fn pack_sizes(sizes: &[usize]) -> String {
    use base64::Engine;
    let mut b = vec![];
    for &s in sizes { varint(s as u64, &mut b); }
    base64::engine::general_purpose::STANDARD.encode(zlib9(&b))
}

fn unpack_sizes(s: &str) -> Vec<usize> {
    use base64::Engine;
    use std::io::Read;
    let z = base64::engine::general_purpose::STANDARD.decode(s).unwrap();
    let mut v = vec![];
    flate2::read::ZlibDecoder::new(&z[..]).read_to_end(&mut v).unwrap();
    let (mut out, mut i) = (vec![], 0);
    while i < v.len() {
        let (mut n, mut sh) = (0usize, 0);
        loop { let c = v[i]; i += 1; n |= ((c & 0x7f) as usize) << sh; if c < 0x80 { break; } sh += 7; }
        out.push(n);
    }
    out
}

pub struct Z { c: zstd::bulk::Compressor<'static> }
impl Z {
    pub fn new(level: i32, dict: &[u8]) -> Z { Z { c: zstd::bulk::Compressor::with_dictionary(level, dict).expect("zstd dict") } }
    pub fn z(&mut self, d: &[u8]) -> Vec<u8> { self.c.compress(d).expect("zstd") }
}

struct Doc { score: u64, size: u64, refs: Vec<(u32, u32)>, fname: String, tname: String }

/// Groups files (same name + size) into documents ordered by popularity: docid = rank.
fn docs(tors: &[Tor], c: &Cfg) -> Vec<Doc> {
    let mut groups: HashMap<(String, u64), Vec<(u64, u32, u32, String, String)>> = HashMap::new();
    for (tid, t) in tors.iter().enumerate() {
        let tname = clean(&t.name);
        let _ = c;
        for (fi, path, size) in &t.files {
            let fname = clean(path.rsplit('/').next().unwrap_or(path));
            groups.entry((fname.to_lowercase(), *size)).or_default().push((t.seeders, tid as u32, *fi, fname, tname.clone()));
        }
    }
    let mut out: Vec<Doc> = groups.into_iter().map(|((_, size), mut rows)| {
        rows.sort_by(|a, b| b.0.cmp(&a.0));
        let score = rows.iter().map(|r| r.0 + 1).sum();
        let refs = rows.iter().take(8).map(|r| (r.1, r.2)).collect();
        let r0 = rows.swap_remove(0);
        Doc { score, size, refs, fname: r0.3, tname: r0.4 }
    }).collect();
    out.sort_by(|a, b| b.score.cmp(&a.score).then_with(|| a.fname.cmp(&b.fname)).then(a.size.cmp(&b.size)));
    out
}

fn enc_rec(d: &Doc) -> Vec<u8> {
    let mut b = vec![];
    varint(d.score, &mut b); varint(d.size, &mut b); varint(d.refs.len() as u64, &mut b);
    for &(t, f) in &d.refs { varint(t as u64, &mut b); varint(f as u64, &mut b); }
    put_str(&d.fname, &mut b, 300); put_str(&d.tname, &mut b, 200);
    b
}

/// term -> docids (ascending = by popularity), whether the file name has it
fn postings(docs: &[Doc]) -> BTreeMap<String, Vec<(u32, bool)>> {
    let mut p: BTreeMap<String, Vec<(u32, bool)>> = BTreeMap::new();
    for (i, d) in docs.iter().enumerate() {
        for (t, here) in rec_terms(&d.fname, &d.tname) { p.entry(t).or_default().push((i as u32, here)); }
    }
    p
}

/// A term as the deletion/prefix indexes see it: df and the pointer to its deep records.
struct TermInfo { term: String, df: u64, f: (u64, u64, u64) }

fn enc_aux(key: &str, items: &[&TermInfo]) -> Vec<u8> {
    let mut b = vec![];
    put_str(key, &mut b, 300); varint(items.len() as u64, &mut b);
    for it in items {
        put_str(&it.term, &mut b, 300);
        varint(it.df, &mut b); varint(it.f.0, &mut b); varint(it.f.1, &mut b); varint(it.f.2, &mut b);
    }
    b
}

pub fn has_del_keys(tc: &[char]) -> bool { fuzzy_ok(tc) && !is_digits(tc) && !tc.contains(&'_') }
pub fn del_keys(tc: &[char]) -> Vec<Vec<char>> {
    if !has_del_keys(tc) { return vec![]; }
    let mut v: Vec<Vec<char>> = deletes_upto(tc, if tc.len() >= 4 { 2 } else { 1 }).into_iter().filter(|k| k.len() >= 2).collect();
    v.sort_unstable();
    v
}
pub fn pre_keys(tc: &[char]) -> Vec<Vec<char>> {
    if tc.len() < 4 || tc.contains(&'_') { return vec![]; }
    let mut keys: HashSet<Vec<char>> = HashSet::new();
    for l in 3..=(tc.len() - 1).min(PRE_MAX) {
        keys.insert(tc[..l].to_vec());
        if l >= 4 { keys.extend(deletes(&tc[..l])); }
    }
    let mut v: Vec<Vec<char>> = keys.into_iter().filter(|k| k.len() >= 3).collect();
    v.sort_unstable();
    v
}

/// Deletion/prefix buckets, built in passes over bucket ranges so memory stays bounded:
/// each pass keeps the (bucket, key hash, term, key number) of its buckets only, sorts them, recovers each key
/// string from the first term of its group and writes the buckets of the range in order.
fn aux_buckets(terms: &[TermInfo], top: usize, keys: fn(&[char]) -> Vec<Vec<char>>, target: f64, kind: &str,
               z: Option<&mut Z>, dict_name: Option<&str>, shard: usize, files: &mut Out, pass_pairs: usize) -> serde_json::Value {
    // size estimate (sets the bucket count): every pair costs about its term + 4 varints
    let (mut npairs, mut est) = (0usize, 0usize);
    let tcs: Vec<Vec<char>> = terms.iter().map(|t| t.term.chars().collect()).collect();
    for (i, tc) in tcs.iter().enumerate() {
        let n = keys(tc).len();
        npairs += n; est += n * (terms[i].term.len() + 8);
    }
    let est = (est as f64 * 0.6) as usize; // groups are cut to top items, keys are shared
    let nb = ((est as f64 / target) as usize).max(1);
    let passes = npairs.div_ceil(pass_pairs.max(1)).max(1);
    let mut z = z;
    let mut sizes = vec![0usize; nb];
    let mut shards: Vec<serde_json::Value> = vec![];
    let mut cur: Option<(String, Vec<u8>)> = None;
    let mut nbytes = 0;
    for p in 0..passes {
        let (b0, b1) = (p * nb / passes, (p + 1) * nb / passes);
        // (bucket, hash, term, key no)
        let mut pairs: Vec<(u32, u64, u32, u16)> = vec![];
        for (i, tc) in tcs.iter().enumerate() {
            for (k, key) in keys(tc).into_iter().enumerate() {
                let h = h64(&key.into_iter().collect::<String>());
                let b = (h % nb as u64) as usize;
                if b >= b0 && b < b1 { pairs.push((b as u32, h, i as u32, k as u16)); }
            }
        }
        pairs.sort_unstable();
        // group starts, then key strings recovered term by term
        let mut starts = vec![];
        for j in 0..pairs.len() { if j == 0 || (pairs[j].0, pairs[j].1) != (pairs[j - 1].0, pairs[j - 1].1) { starts.push(j); } }
        let mut reps: Vec<(u32, u16, usize)> = starts.iter().enumerate().map(|(g, &j)| (pairs[j].2, pairs[j].3, g)).collect();
        reps.sort_unstable();
        let mut kstr = vec![String::new(); starts.len()];
        let mut r = 0;
        while r < reps.len() {
            let t = reps[r].0;
            let ks = keys(&tcs[t as usize]);
            while r < reps.len() && reps[r].0 == t { kstr[reps[r].2] = ks[reps[r].1 as usize].iter().collect(); r += 1; }
        }
        drop(reps);
        let mut g = 0;
        let mut bucket: Vec<u8> = vec![];
        let mut bno = usize::MAX;
        let mut flush = |bno: usize, raw: &mut Vec<u8>, cur: &mut Option<(String, Vec<u8>)>, shards: &mut Vec<serde_json::Value>, files: &mut Out| {
            if raw.is_empty() { return; }
            let blob = match z.as_deref_mut() { Some(z) => z.z(raw), None => std::mem::take(raw) };
            raw.clear();
            if cur.as_ref().map_or(true, |c| c.1.len() + blob.len() > shard) {
                if let Some(c) = cur.take() { files.push(c); }
                let name = format!("{kind}-{:03}.bin", shards.len());
                shards.push(serde_json::json!([bno, name]));
                *cur = Some((name, vec![]));
            }
            sizes[bno] = blob.len(); nbytes += blob.len();
            cur.as_mut().unwrap().1.extend_from_slice(&blob);
        };
        while g < starts.len() {
            let j0 = starts[g];
            let j1 = if g + 1 < starts.len() { starts[g + 1] } else { pairs.len() };
            let b = pairs[j0].0 as usize;
            if b != bno { if bno != usize::MAX { flush(bno, &mut bucket, &mut cur, &mut shards, files); } bno = b; }
            let mut items: Vec<&TermInfo> = pairs[j0..j1].iter().map(|x| &terms[x.2 as usize]).collect();
            items.sort_by(|a, b| b.df.cmp(&a.df).then_with(|| a.term.cmp(&b.term)));
            items.truncate(top);
            bucket.extend_from_slice(&enc_aux(&kstr[g], &items));
            g += 1;
        }
        if bno != usize::MAX { flush(bno, &mut bucket, &mut cur, &mut shards, files); }
    }
    if let Some(c) = cur.take() { files.push(c); }
    let mut t = serde_json::json!({"B": nb, "sizes": pack_sizes(&sizes), "shards": shards, "bytes": nbytes});
    if let Some(d) = dict_name { t["dict"] = serde_json::json!(d); }
    t
}

/// Hash entries (key, bytes) into B buckets laid out in shard files; returns the root.json table.
fn buckets(entries: Vec<(u64, Vec<u8>)>, target: f64, kind: &str, z: Option<&mut Z>, dict_name: Option<&str>, shard: usize,
           files: &mut Out) -> serde_json::Value {
    let total: usize = entries.iter().map(|e| e.1.len()).sum();
    let nb = ((total as f64 / target) as usize).max(1);
    let mut bk: Vec<Vec<u8>> = vec![vec![]; nb];
    for (h, e) in entries { bk[(h % nb as u64) as usize].extend_from_slice(&e); }
    let mut z = z;
    let mut sizes = vec![0usize; nb];
    let mut shards: Vec<serde_json::Value> = vec![];
    let mut cur: Option<(String, Vec<u8>)> = None;
    let mut nbytes = 0;
    for (b, raw) in bk.into_iter().enumerate() {
        if raw.is_empty() { continue; }
        let blob = match z.as_deref_mut() { Some(z) => z.z(&raw), None => raw };
        if cur.as_ref().map_or(true, |c| c.1.len() + blob.len() > shard) {
            if let Some(c) = cur.take() { files.push(c); }
            let name = format!("{kind}-{:03}.bin", shards.len());
            shards.push(serde_json::json!([b, name]));
            cur = Some((name, vec![]));
        }
        sizes[b] = blob.len(); nbytes += blob.len();
        cur.as_mut().unwrap().1.extend_from_slice(&blob);
    }
    if let Some(c) = cur.take() { files.push(c); }
    let mut t = serde_json::json!({"B": nb, "sizes": pack_sizes(&sizes), "shards": shards, "bytes": nbytes});
    if let Some(d) = dict_name { t["dict"] = serde_json::json!(d); }
    t
}

/// Segment files go to disk as soon as they are complete (a segment can be hundreds of MB).
pub struct Out { pub dir: Option<String>, pub files: Vec<(String, usize)>, pub mem: Vec<(String, Vec<u8>)> }
impl Out {
    pub fn push(&mut self, f: (String, Vec<u8>)) {
        self.files.push((f.0.clone(), f.1.len()));
        match &self.dir { Some(d) => std::fs::write(format!("{d}/{}", f.0), &f.1).expect("write segment file"), None => self.mem.push(f) }
    }
}

/// Builds one segment into out (root.json last).
pub fn build(tors: &[Tor], d: &Dicts, c: &Cfg, files: &mut Out) {
    let docs = docs(tors, c);
    let recs: Vec<Vec<u8>> = docs.iter().map(enc_rec).collect();
    let post = postings(&docs);
    let mut zr = Z::new(c.level, &d.rec);
    let mut main: Vec<(u64, Vec<u8>)> = vec![];
    let mut deep_files: Vec<String> = vec![];
    let mut deep_cur: Vec<u8> = vec![];
    let mut tinfo: Vec<TermInfo> = Vec::with_capacity(post.len());
    let mut freq: Vec<(String, u64)> = vec![];
    let (mut inline_recs, mut deep_recs, mut deep_bytes, mut npost) = (0usize, 0usize, 0usize, 0usize);
    let cap = H_INLINE + c.deep;
    let nterms = post.len();
    let mut list = crate::words::Packer::new(vec![]).expect("word list");
    for (term, ids) in &post {
        let df = ids.len() as u64; npost += ids.len();
        if crate::words::dict_word(term) { list.push(term.as_bytes(), df).expect("word list"); }
        let ids = &ids[..ids.len().min(cap)];
        let (inl, dp) = pick_inline(ids);
        let cat = |xs: &[u32]| xs.iter().flat_map(|&i| recs[i as usize].iter().copied()).collect::<Vec<u8>>();
        let blob = zr.z(&cat(&inl));
        let (mut dfile, mut doff, mut dlen) = (0u64, 0u64, 0u64);
        if !dp.is_empty() {
            let db = zr.z(&cat(&dp));
            if deep_files.is_empty() || deep_cur.len() + db.len() > c.shard {
                if !deep_files.is_empty() { files.push((deep_files.last().unwrap().clone(), std::mem::take(&mut deep_cur))); }
                deep_files.push(format!("deep-{:03}.bin", deep_files.len()));
            }
            dfile = deep_files.len() as u64; doff = deep_cur.len() as u64; dlen = db.len() as u64;
            deep_cur.extend_from_slice(&db); deep_bytes += db.len();
        }
        let mut e = vec![];
        put_str(term, &mut e, 300);
        for v in [df, inl.len() as u64, dp.len() as u64, dfile, doff, dlen, blob.len() as u64] { varint(v, &mut e); }
        e.extend_from_slice(&blob);
        main.push((h64(term), e));
        inline_recs += inl.len(); deep_recs += dp.len();
        if df as usize > H_INLINE { freq.push((term.clone(), df)); }
        tinfo.push(TermInfo { term: term.clone(), df, f: (dfile, doff, dlen) });
    }
    drop(post); drop(recs);
    if !deep_files.is_empty() { files.push((deep_files.last().unwrap().clone(), deep_cur)); }
    freq.sort_by(|a, b| b.1.cmp(&a.1));
    let fb: String = freq.iter().map(|(t, d)| format!("{t}\t{d}\n")).collect();
    files.push(("freq.bin".into(), zlib9(fb.as_bytes())));
    files.push(("terms.bin".into(), list.finish().expect("word list")));
    files.push(("tors.bin".into(), tors.iter().flat_map(|t| t.ih).collect()));
    let has_peers = tors.iter().any(|t| !t.pa.is_empty());
    if has_peers {
        let mut pb = vec![0u8; tors.len() * PEER_SLOTS * 6];
        for (i, t) in tors.iter().enumerate() {
            for (k, a) in t.pa.iter().take(PEER_SLOTS).enumerate() { let o = (i * PEER_SLOTS + k) * 6; pb[o..o + 6].copy_from_slice(a); }
        }
        files.push(("peers.bin".into(), pb));
    }
    // size table: file size -> every (torrent id, file index) of that size (the same file in other torrents)
    let mut bysize: BTreeMap<u64, Vec<(u32, u32)>> = BTreeMap::new();
    for (i, t) in tors.iter().enumerate() {
        for (fi, _, sz) in &t.files { if *sz >= SIZE_MIN { let v = bysize.entry(*sz).or_default(); if v.len() < SIZE_CAP { v.push((i as u32, *fi)); } } }
    }
    let size_entries: Vec<(u64, Vec<u8>)> = bysize.into_iter().map(|(sz, v)| {
        let k = sz.to_string();
        let mut e = vec![];
        put_str(&k, &mut e, 32); varint(v.len() as u64, &mut e);
        for (t, f) in v { varint(t as u64, &mut e); varint(f as u64, &mut e); }
        (h64(&k), e)
    }).collect();
    let mut root = serde_json::json!({"fmt": 5, "codec": "zstd", "H": H_INLINE, "deep_cap": c.deep, "ndocs": docs.len(),
        "ntorrents": tors.len(), "nterms": nterms, "nfreq": freq.len(), "postings": npost, "zdict": d.rec_name,
        "freq": "freq.bin", "terms": "terms.bin", "tors": "tors.bin", "deep": deep_files, "deep_bytes": deep_bytes, "inline_recs": inline_recs, "deep_recs": deep_recs});
    root["main"] = buckets(main, c.main_kb * 1000.0, "main", None, None, c.shard, files);
    root["size"] = buckets(size_entries, c.aux_kb * 1000.0, "size", None, None, c.shard, files);
    if has_peers { root["peers"] = serde_json::json!("peers.bin"); root["peer_slots"] = serde_json::json!(PEER_SLOTS); }
    let mut zd = Z::new(c.level, &d.del);
    if !c.no_del { root["del"] = aux_buckets(&tinfo, DEL_TOP, del_keys, c.aux_kb * 1000.0, "del", Some(&mut zd), Some(&d.del_name), c.shard, files, c.pass_pairs); }
    let mut zp = Z::new(c.level, &d.pre);
    root["pre"] = aux_buckets(&tinfo, PRE_TOP, pre_keys, c.aux_kb * 1000.0, "pre", Some(&mut zp), Some(&d.pre_name), c.shard, files, c.pass_pairs);
    files.push(("root.json".into(), serde_json::to_vec(&root).unwrap()));
}

/// Trains the shared dictionaries on a sample of torrents: records (runs of 30 popularity-adjacent records,
/// as they sit in term lists) and the deletion/prefix buckets of an uncompressed trial build.
pub fn train(tors: &[Tor], c: &Cfg) -> (Vec<u8>, Vec<u8>, Vec<u8>) {
    let docs = docs(tors, c);
    let recs: Vec<Vec<u8>> = docs.iter().map(enc_rec).collect();
    let n = (recs.len() / 30).clamp(1, 20000);
    let span = recs.len().saturating_sub(30);
    let smp: Vec<Vec<u8>> = (0..n).map(|k| { let s = k * span / n; recs[s..(s + 30).min(recs.len())].concat() }).collect();
    let rec = zstd::dict::from_samples(&smp, 256 << 10).expect("train records dict");
    // aux samples: build with identity dicts to get raw buckets
    let empty = Dicts { rec: rec.clone(), del: vec![], pre: vec![], rec_name: String::new(), del_name: String::new(), pre_name: String::new() };
    let raw = build_raw_aux(tors, &empty, c);
    let del = zstd::dict::from_samples(&raw.0, 64 << 10).expect("train del dict");
    let pre = zstd::dict::from_samples(&raw.1, 64 << 10).expect("train pre dict");
    (rec, del, pre)
}

/// Uncompressed deletion and prefix buckets (dictionary training samples).
fn build_raw_aux(tors: &[Tor], _d: &Dicts, c: &Cfg) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
    let post = postings(&docs(tors, c));
    let tinfo: Vec<TermInfo> = post.into_iter().map(|(t, ids)| TermInfo { term: t, df: ids.len() as u64, f: (0, 0, 0) }).collect();
    let raw = |top: usize, keys: fn(&[char]) -> Vec<Vec<char>>, kind: &str| -> Vec<Vec<u8>> {
        let mut files = Out { dir: None, files: vec![], mem: vec![] };
        let t = aux_buckets(&tinfo, top, keys, c.aux_kb * 1000.0, kind, None, None, c.shard, &mut files, c.pass_pairs);
        let files = files.mem;
        let sizes = unpack_sizes(t["sizes"].as_str().unwrap());
        let all: Vec<u8> = files.into_iter().flat_map(|f| f.1).collect();
        let mut out = vec![]; let mut off = 0;
        for s in sizes { if s > 0 { out.push(all[off..off + s].to_vec()); off += s; } if out.len() >= 20000 { break; } }
        out
    };
    (raw(DEL_TOP, del_keys, "del"), raw(PRE_TOP, pre_keys, "pre"))
}

/// Reads a dump line ({ih, name, seeders?, files: [[path, size]]}).
pub fn parse_tor(line: &str, c: &Cfg) -> Option<Tor> {
    let v: serde_json::Value = serde_json::from_str(line).ok()?;
    let ihs = v["ih"].as_str()?;
    let mut ih = [0u8; 20];
    for i in 0..20 { ih[i] = u8::from_str_radix(ihs.get(2 * i..2 * i + 2)?, 16).ok()?; }
    let files = v["files"].as_array()?.iter().filter_map(|f| Some((f[0].as_str()?, f[1].as_u64()?))).enumerate()
        .map(|(i, (p, s))| (i as u32, p, s)).collect::<Vec<_>>();
    let files = keep_files(files, c);
    if crate::banned::name(v["name"].as_str().unwrap_or("")) || files.iter().any(|f| crate::banned::name(&f.1)) { return None; }
    let seeders = v["seeders"].as_u64().or_else(|| v["np"].as_u64()).unwrap_or(0);
    let pa: Vec<[u8; 6]> = v["pa"].as_array().map(|a| a.iter().filter_map(|x| {
        let sa: std::net::SocketAddr = x.as_str()?.parse().ok()?;
        match sa { std::net::SocketAddr::V4(s) => { let mut o = [0u8; 6]; o[..4].copy_from_slice(&s.ip().octets()); o[4..].copy_from_slice(&s.port().to_be_bytes()); Some(o) } _ => None }
    }).take(PEER_SLOTS).collect()).unwrap_or_default();
    Some(Tor { ih, name: v["name"].as_str().unwrap_or("").to_string(), seeders, files, pa })
}
