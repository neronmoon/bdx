//! Disk-backed queues and compact dedup keys for the crawler: nothing discovered is ever dropped.
//!
//! DiskFifo: a queue whose head lives in memory and whose overflow is appended to a file
//! (u32 length + bytes per item). Two orders:
//!   - Fifo: strict first-in-first-out (retry queues, where items are ordered by due time);
//!   - Fresh: newest first while it fits in memory, the oldest spill to disk and come back when
//!     memory is empty (fresh swarms are the likeliest to still have peers).
//! DiskPq: 32 Fresh buckets, the highest non-empty bucket is served first.
//! On exit save() writes the memory part to <file>.mem and the read cursor to <file>.cur;
//! open() picks both up, so a restart continues where the last run stopped. A crash loses only
//! the memory part (bounded by mem_cap) — those hashes come back when the DHT shows them again.
//! compact() is the dedup pass run at every start: it reads the whole queue, drops items the caller does not want
//! (repeats of a hash that is already queued somewhere) and skips bytes that are not records (a write torn by a kill,
//! a stale cursor), then rewrites the file.

use std::collections::VecDeque;
use std::fs::{File, OpenOptions};
use std::hash::{BuildHasherDefault, Hasher};
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// Infohashes are SHA-1 output: the first 8 bytes are already a uniform hash.
#[derive(Default)]
pub struct IdHasher(u64);
impl Hasher for IdHasher {
    fn finish(&self) -> u64 { self.0 }
    fn write(&mut self, b: &[u8]) { for &x in b { self.0 = self.0.rotate_left(8) ^ x as u64; } }
    fn write_u64(&mut self, x: u64) { self.0 = x; }
}
pub type IdMap<V> = std::collections::HashMap<u64, V, BuildHasherDefault<IdHasher>>;

/// 64-bit dedup key of an infohash, of which the map keeps the first 48 bits. Mixed: the DHT is asked for made-up hashes
/// that differ from a real one, or from each other, in one byte (1200 among 49M), and any byte must change those 48 bits.
pub fn key(ih: &[u8; 20]) -> u64 {
    let w = |i: usize| u64::from_le_bytes(ih[i..i + 8].try_into().unwrap());
    let step = |x: u64| (x ^ x >> 32).wrapping_mul(0xD6E8_FEB8_6659_FD93);
    step(step(step(w(0)) ^ w(8)) ^ w(12))
}

/// Compact map u64 -> u32 for the infohashes we know: sorted keys without their two lowest bytes (48 bits: about 6 pairs of 60M
/// hashes share them, and the second of a pair counts as known) and without the first two, which are the number of the group;
/// the values beside them. 8 bytes a hash, and 4 for one that has its metadata: that is all there is to know about it, so its
/// value is not kept. New keys wait in a small hash map, merged in when it reaches merge_at. Merged keys are updated in place.
pub struct Track { hot: IdMap<u32>, open: Part, done: Part, merge_at: usize }

/// the state bits of a value (main.rs, Ent) and what they are for a hash with metadata
const STATE: u32 = 7 << 16;
pub const DONE: u32 = 4 << 16;
fn is_done(v: u32) -> bool { v & STATE == DONE }

const GROUPS: usize = 1 << 16;
/// key -> group, rest (big-endian: compares like the number)
fn split(k: u64) -> (usize, [u8; 4]) { let b = k.to_be_bytes(); ((k >> 48) as usize, [b[2], b[3], b[4], b[5]]) }
fn join(g: usize, r: [u8; 4]) -> u64 { u64::from_be_bytes([(g >> 8) as u8, g as u8, r[0], r[1], r[2], r[3], 0, 0]) }
/// bits of a key the map does not keep
const DROPPED: u32 = 16;
/// The key in the hash map. The map takes its bits from both ends, so neither end may be constant.
fn hot_key(k: u64) -> u64 { let x = k >> DROPPED; x | x << 48 }
fn from_hot(h: u64) -> u64 { h << DROPPED }

/// Sorted keys, by group; start: where each group starts, and the end of the last one. Without vals cv stays empty.
struct Part { start: Vec<u32>, ck: Vec<[u8; 4]>, cv: Vec<u32>, vals: bool }

impl Part {
    fn new(vals: bool) -> Part { Part { start: vec![0; GROUPS + 1], ck: vec![], cv: vec![], vals } }
    fn find(&self, k: u64) -> Option<usize> {
        let (g, r) = split(k);
        let from = self.start[g] as usize;
        self.ck[from..self.start[g + 1] as usize].binary_search(&r).ok().map(|i| from + i)
    }
    fn group(&self, g: usize) -> std::ops::Range<usize> { self.start[g] as usize..self.start[g + 1] as usize }
    /// h: sorted, no key twice, none that is here already
    fn merge_in(&mut self, h: &[(u64, u32)]) {
        let (n, m) = (self.ck.len(), h.len());
        assert!(n + m <= u32::MAX as usize);
        self.ck.reserve_exact(m); self.ck.resize(n + m, [0; 4]);
        if self.vals { self.cv.reserve_exact(m); self.cv.resize(n + m, 0); }
        // merge from the back, in place; below the first new key nothing moves
        let (mut i, mut j, mut w) = (n, m, n + m);
        for g in (0..GROUPS).rev() {
            if j == 0 { break; }
            let from = self.start[g] as usize;
            self.start[g + 1] = w as u32;
            loop {
                let new = (j > 0).then(|| split(h[j - 1].0)).filter(|x| x.0 == g).map(|x| x.1);
                if i > from && new.is_none_or(|r| self.ck[i - 1] > r) { i -= 1; w -= 1; self.ck[w] = self.ck[i]; if self.vals { self.cv[w] = self.cv[i]; } }
                else if let Some(r) = new { j -= 1; w -= 1; self.ck[w] = r; if self.vals { self.cv[w] = h[j].1; } }
                else { break; }
            }
        }
    }
    /// Only with vals. The memory stays reserved.
    fn retain(&mut self, mut keep: impl FnMut(u64, u32) -> bool) {
        let (mut w, mut from) = (0, 0);
        for g in 0..GROUPS {
            let to = self.start[g + 1] as usize;
            for i in from..to {
                if keep(join(g, self.ck[i]), self.cv[i]) { self.ck[w] = self.ck[i]; self.cv[w] = self.cv[i]; w += 1; }
            }
            from = to;
            self.start[g + 1] = w as u32;
        }
        self.ck.truncate(w); self.cv.truncate(w);
    }
}

impl Track {
    pub fn new(merge_at: usize) -> Track { Track { hot: IdMap::default(), open: Part::new(true), done: Part::new(false), merge_at } }
    pub fn get(&self, k: u64) -> Option<u32> {
        if let Some(v) = self.hot.get(&hot_key(k)) { return Some(*v); }
        self.open.find(k).map(|i| self.open.cv[i]).or_else(|| self.done.find(k).map(|_| DONE))
    }
    /// A hash that has its metadata keeps that state.
    pub fn set(&mut self, k: u64, v: u32) {
        if let Some(i) = self.open.find(k) { self.open.cv[i] = v; return; }
        if self.done.find(k).is_some() { return; }
        self.hot.insert(hot_key(k), v);
        if self.hot.len() >= self.merge_at { self.merge(); }
    }
    /// How many new keys wait for a merge: more while a whole queue is read in.
    pub fn merge_at(&mut self, n: usize) { self.merge_at = n; if self.hot.len() >= n { self.merge(); } self.hot.shrink_to(n); }
    pub fn len(&self) -> usize { self.hot.len() + self.open.ck.len() + self.done.ck.len() }
    pub fn done(&self) -> usize { self.done.ck.len() }
    /// what the keys take, without the memory reserved for more
    pub fn bytes(&self) -> usize { (self.open.ck.len() * 2 + self.done.ck.len() + self.open.start.len() * 2) * 4 + self.hot.capacity() * 17 }
    fn merge(&mut self) {
        let mut h: Vec<(u64, u32)> = self.hot.drain().map(|(k, v)| (from_hot(k), v)).collect();
        h.sort_unstable_by_key(|x| x.0);
        self.merge_in(h);
    }
    /// h: sorted, no key twice, none that is merged already
    fn merge_in(&mut self, h: Vec<(u64, u32)>) {
        // those that got their metadata since the last time change sides
        let (mut d, h): (Vec<_>, Vec<_>) = h.into_iter().partition(|x| is_done(x.1));
        if self.open.cv.iter().any(|v| is_done(*v)) { self.open.retain(|k, v| { let x = is_done(v); if x { d.push((k, v)); } !x }); }
        d.sort_unstable_by_key(|x| x.0);
        self.open.merge_in(&h);
        self.done.merge_in(&d);
    }
    /// Not for those with metadata.
    pub fn each_mut(&mut self, mut f: impl FnMut(&mut u32)) { self.open.cv.iter_mut().for_each(&mut f); self.hot.values_mut().filter(|v| !is_done(**v)).for_each(f); }

    /// Forgets hashes until the map takes no more than `keep` bytes, those with the highest score (below 32) first, None never;
    /// of the last score forgotten an even share of the whole key space. Returns how many.
    pub fn evict(&mut self, keep: usize, score: impl Fn(u32) -> Option<u8>) -> usize {
        self.merge();
        let mut left = self.bytes().saturating_sub(keep).div_ceil(8);
        if left == 0 { return 0; }
        let (mut n, mut take, mut acc) = ([0usize; 32], [0usize; 32], [0usize; 32]);
        for s in self.open.cv.iter().filter_map(|v| score(*v)) { n[s as usize] += 1; }
        for s in (0..32).rev() { take[s] = n[s].min(left); left -= take[s]; }
        let before = self.open.ck.len();
        self.open.retain(|_, v| {
            let Some(s) = score(v).map(|s| s as usize) else { return true };
            acc[s] += take[s];
            let out = take[s] > 0 && acc[s] >= n[s];
            if out { acc[s] -= n[s]; }
            !out
        });
        // after a full start there may be far too many: the memory goes back, except for what comes until the next time
        let n = self.open.ck.len();
        self.open.ck.shrink_to(n + n / 20); self.open.cv.shrink_to(n + n / 20);
        before - n
    }

    /// All merged keys in order.
    fn each(&self, mut f: impl FnMut(u64, u32) -> std::io::Result<()>) -> std::io::Result<()> {
        for g in 0..GROUPS {
            let (mut a, mut b) = (self.open.group(g).peekable(), self.done.group(g).peekable());
            loop {
                let first = match (a.peek(), b.peek()) { (None, None) => break, (Some(_), None) => true, (None, Some(_)) => false, (Some(x), Some(y)) => self.open.ck[*x] < self.done.ck[*y] };
                if first { let i = a.next().unwrap(); f(join(g, self.open.ck[i]), self.open.cv[i])?; } else { let i = b.next().unwrap(); f(join(g, self.done.ck[i]), DONE)?; }
            }
        }
        Ok(())
    }

    /// The whole map in one file, for a quick start: magic, tag, count, keys (u64, the two lowest bytes 0), values, checksum (all u64/u32 LE).
    /// The tag tells what the map was built from; load() refuses another one.
    pub fn save(&mut self, path: &Path, tag: &[u64; 3]) -> std::io::Result<()> {
        self.merge();
        let tmp = path.with_extension("tmp");
        let mut w = BufWriter::with_capacity(1 << 20, File::create(&tmp)?);
        let mut sum = 0u64;
        for x in [SNAP_MAGIC].iter().chain(tag).chain(&[self.len() as u64]) { sum = mix(sum, *x); w.write_all(&x.to_le_bytes())?; }
        self.each(|k, _| { sum = mix(sum, k); w.write_all(&k.to_le_bytes()) })?;
        self.each(|_, v| { sum = mix(sum, v as u64); w.write_all(&v.to_le_bytes()) })?;
        w.write_all(&sum.to_le_bytes())?;
        w.into_inner().map_err(|e| e.into_error())?;
        std::fs::rename(&tmp, path)
    }

    /// Replaces the map by a saved one; None (map untouched) if the file is missing, damaged or `ok` rejects its tag.
    pub fn load(&mut self, path: &Path, ok: impl Fn(&[u64; 3]) -> bool) -> Option<[u64; 3]> {
        let f = File::open(path).ok()?;
        let len = f.metadata().ok()?.len();
        let mut r = std::io::BufReader::with_capacity(1 << 20, f);
        let mut sum = 0u64;
        let u = |r: &mut std::io::BufReader<File>| -> Option<u64> { let mut b = [0; 8]; r.read_exact(&mut b).ok()?; Some(u64::from_le_bytes(b)) };
        let mut head = [0u64; 5];
        for h in &mut head { *h = u(&mut r)?; sum = mix(sum, *h); }
        let (tag, n) = ([head[1], head[2], head[3]], head[4]);
        if head[0] != SNAP_MAGIC || !ok(&tag) || n.checked_mul(12)?.checked_add(48)? != len { return None; }
        let (mut p, mut prev) = (Part::new(true), None);
        p.ck.reserve_exact(n as usize); p.cv.reserve_exact(n as usize);
        for _ in 0..n {
            let x = u(&mut r)?; sum = mix(sum, x);
            if prev >= Some(x) { return None; }
            prev = Some(x);
            let (g, rest) = split(x);
            p.start[g + 1] += 1; p.ck.push(rest);
        }
        for g in 0..GROUPS { p.start[g + 1] += p.start[g]; }
        let mut b = [0; 4];
        for _ in 0..n { r.read_exact(&mut b).ok()?; let x = u32::from_le_bytes(b); sum = mix(sum, x as u64); p.cv.push(x); }
        if u(&mut r)? != sum { return None; }
        self.hot.clear(); self.open = p; self.done = Part::new(false);
        self.merge();
        self.open.ck.shrink_to_fit(); self.open.cv.shrink_to_fit();
        Some(tag)
    }

    /// Initial load: on a duplicate key the larger value wins.
    pub fn bulk(&mut self, mut kv: Vec<(u64, u32)>) {
        self.merge();
        for x in &mut kv { x.0 = x.0 >> DROPPED << DROPPED; }
        kv.sort_unstable_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)));
        kv.dedup_by_key(|x| x.0);
        kv.retain(|&(k, v)| match self.open.find(k) { Some(i) => { self.open.cv[i] = v; false } None => self.done.find(k).is_none() });
        self.merge_in(kv);
    }
}

/// To be changed with key(), or when a map built by older code should be built anew: a file with another one is refused, then the queues are read.
const SNAP_MAGIC: u64 = u64::from_le_bytes(*b"bdxsnap5");
fn mix(s: u64, x: u64) -> u64 { (s ^ x).wrapping_mul(0x9E37_79B9_7F4A_7C15).rotate_left(29) }

#[derive(Clone, Copy, PartialEq)]
pub enum Order { Fifo, Fresh }

/// Tells a real item from garbage: a torn write or a stale cursor would otherwise block a queue for ever.
pub type Valid = fn(&[u8]) -> bool;
/// longer records do not exist (the largest is a metadata job with 64 IPv6 peers, 1236 bytes)
const MAX_ITEM: usize = 2048;

enum Rec { Item(usize), Short, Bad }

fn rec(b: &[u8], i: usize, valid: Valid) -> Rec {
    let Some(h) = b.get(i..i + 4) else { return Rec::Short };
    let n = u32::from_le_bytes(h.try_into().unwrap()) as usize;
    if n > MAX_ITEM { return Rec::Bad; }
    match b.get(i + 4..i + 4 + n) { None => Rec::Short, Some(it) if valid(it) => Rec::Item(n), Some(_) => Rec::Bad }
}

/// Calls f(offset, item) for the records of b until it returns false. Garbage is skipped up to the next offset where
/// two records follow each other. Returns (bytes consumed, garbage bytes); without eof an unfinished tail is left.
fn records(b: &[u8], eof: bool, valid: Valid, mut f: impl FnMut(usize, &[u8]) -> bool) -> (usize, usize) {
    let (mut i, mut bad, mut lost) = (0, 0, false);
    while i < b.len() {
        match rec(b, i, valid) {
            Rec::Item(n) if !lost || !matches!(rec(b, i + 4 + n, valid), Rec::Bad) => {
                lost = false;
                if !f(i, &b[i + 4..i + 4 + n]) { return (i, bad); }
                i += 4 + n;
            }
            Rec::Short if !eof => break,
            _ => { lost = true; bad += 1; i += 1; }
        }
    }
    (i, bad)
}

/// records() over a file from offset `from`, in blocks; returns the garbage bytes.
fn scan_file(path: &Path, from: u64, valid: Valid, mut f: impl FnMut(u64, &[u8])) -> std::io::Result<u64> {
    let mut h = File::open(path)?;
    h.seek(SeekFrom::Start(from))?;
    let (mut base, mut bad) = (from, 0u64);
    let mut buf: Vec<u8> = vec![];
    loop {
        let old = buf.len();
        let got = Read::by_ref(&mut h).take(8 << 20).read_to_end(&mut buf)?;
        let (used, b) = records(&buf, got == 0, valid, |o, it| { f(base + o as u64, it); true });
        bad += b as u64;
        base += used as u64;
        buf.drain(..used);
        if got == 0 { return Ok(bad); }
        debug_assert!(buf.len() < old + got || got < MAX_ITEM + 4);
    }
}

/// What a dedup pass did.
#[derive(Default, Clone, Copy)]
pub struct Gc { pub total: u64, pub kept: u64, pub garbage: u64 }
impl std::ops::AddAssign for Gc { fn add_assign(&mut self, o: Gc) { self.total += o.total; self.kept += o.kept; self.garbage += o.garbage; } }

const FREE_STEP: u64 = 32 << 20;

/// Gives the first n bytes of a file back to the disk; offsets and length stay as they are.
#[cfg(target_os = "linux")]
pub fn free_head(path: &Path, n: u64) -> bool {
    use std::os::fd::AsRawFd;
    let Ok(f) = OpenOptions::new().write(true).open(path) else { return false };
    // whole blocks only
    unsafe { libc::fallocate(f.as_raw_fd(), libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE, 0, (n / 4096 * 4096) as _) == 0 }
}
#[cfg(not(target_os = "linux"))]
pub fn free_head(_: &Path, _: u64) -> bool { true }

pub struct DiskFifo {
    valid: Valid,
    mem: VecDeque<Vec<u8>>,
    mem_cap: usize,
    order: Order,
    path: PathBuf,
    w: Option<BufWriter<File>>,
    rpos: u64,
    /// the file is freed up to here (Fifo): a queue that never runs empty would grow for good
    freed: u64,
    wlen: u64,
    on_disk: usize,
    /// Fresh order: file offsets where spilled chunks start (oldest first). Refill takes the newest chunk and
    /// truncates the file there, so the newest spilled items come back first. Bytes before the first chunk
    /// (files written before chunks existed) are read oldest first, only when no chunk is left.
    chunks: Vec<u64>,
    chunk_n: usize,
}

impl DiskFifo {
    pub fn open(path: &Path, mem_cap: usize, order: Order, valid: Valid) -> DiskFifo {
        let mut q = DiskFifo { valid, mem: VecDeque::new(), mem_cap, order, path: path.to_path_buf(), w: None, rpos: 0, freed: 0, wlen: 0, on_disk: 0, chunks: vec![], chunk_n: usize::MAX };
        q.wlen = std::fs::metadata(path).map(|m| m.len()).unwrap_or(0);
        if let Ok(c) = std::fs::read_to_string(q.side("cur")) {
            let v: Vec<u64> = c.split_whitespace().filter_map(|x| x.parse().ok()).collect();
            if v.len() == 2 && v[0] <= q.wlen { q.rpos = v[0]; q.on_disk = v[1] as usize; }
        } else if q.wlen > 0 {
            let _ = scan_file(path, 0, valid, |_, _| q.on_disk += 1);
        }
        for e in ["new", "new2"] { let _ = std::fs::remove_file(q.side(e)); }
        if let Ok(c) = std::fs::read_to_string(q.side("chunks")) {
            q.chunks = c.split_whitespace().filter_map(|x| x.parse().ok()).filter(|&o| o >= q.rpos && o < q.wlen).collect();
            q.chunks.dedup();
        }
        if let Ok(b) = std::fs::read(q.side("mem")) {
            let mut i = 0;
            while i + 4 <= b.len() {
                let n = u32::from_le_bytes(b[i..i + 4].try_into().unwrap()) as usize;
                if i + 4 + n > b.len() { break; }
                q.mem.push_back(b[i + 4..i + 4 + n].to_vec()); i += 4 + n;
            }
            let _ = std::fs::remove_file(q.side("mem"));
        }
        q
    }

    fn side(&self, ext: &str) -> PathBuf { let mut p = self.path.clone().into_os_string(); p.push("."); p.push(ext); p.into() }

    pub fn len(&self) -> usize { self.mem.len() + self.on_disk }
    pub fn disk_len(&self) -> usize { self.on_disk }

    fn spill(&mut self, item: &[u8]) {
        if self.w.is_none() {
            let f = OpenOptions::new().create(true).append(true).open(&self.path).expect("open queue file");
            self.w = Some(BufWriter::with_capacity(1 << 16, f));
        }
        if self.order == Order::Fresh {
            if self.chunk_n >= self.mem_cap.max(1) { self.chunks.push(self.wlen); self.chunk_n = 0; }
            self.chunk_n += 1;
        }
        let w = self.w.as_mut().unwrap();
        let _ = w.write_all(&(item.len() as u32).to_le_bytes());
        let _ = w.write_all(item);
        self.wlen += 4 + item.len() as u64;
        self.on_disk += 1;
    }

    /// The dedup pass: keep() sees every item in the order it would be served (Fresh: newest first) and says whether it
    /// stays. If the new file cannot be written (disk full) the old one stays: repeats are then skipped when popped.
    pub fn compact(&mut self, mut keep: impl FnMut(&[u8]) -> bool) -> Gc {
        if let Some(mut w) = self.w.take() { let _ = w.flush(); }
        let mut gc = Gc { total: self.mem.len() as u64, ..Default::default() };
        self.mem.retain(|it| keep(it));
        gc.kept = self.mem.len() as u64;
        if self.wlen == 0 { return gc; }
        // a cursor that does not point at a record is stale: read everything, keep() drops what is already known
        let mut head = vec![];
        if let Ok(mut f) = File::open(&self.path) { let _ = f.seek(SeekFrom::Start(self.rpos)); let _ = f.take(MAX_ITEM as u64 + 4).read_to_end(&mut head); }
        let from = if self.rpos < self.wlen && !matches!(rec(&head, 0, self.valid), Rec::Item(_)) { 0 } else { self.rpos };
        let mut disk = Gc::default();
        match self.rewrite(from, &mut keep, &mut disk) {
            Ok((len, chunks)) => {
                self.rpos = 0; self.wlen = len; self.on_disk = disk.kept as usize; self.chunks = chunks; self.chunk_n = usize::MAX;
                // cursor first: a crash in between only makes the next start read consumed items again
                self.sync();
                if let Err(e) = std::fs::rename(self.side("new"), &self.path) { eprintln!("queue {}: {e}", self.path.display()); }
            }
            Err(e) => {
                eprintln!("queue {}: dedup not written ({e}), old file kept", self.path.display());
                for e in ["new", "new2"] { let _ = std::fs::remove_file(self.side(e)); }
                // the old chunk list may not match the file: serve it oldest first
                self.rpos = from; self.on_disk = disk.total as usize; self.chunks.clear(); self.chunk_n = usize::MAX;
                disk.kept = disk.total;
            }
        }
        gc += disk;
        gc
    }

    /// Writes the kept items to <file>.new; returns its length and chunk offsets.
    fn rewrite(&self, from: u64, keep: &mut dyn FnMut(&[u8]) -> bool, gc: &mut Gc) -> std::io::Result<(u64, Vec<u64>)> {
        let put = |w: &mut BufWriter<File>, it: &[u8]| -> std::io::Result<u64> { w.write_all(&(it.len() as u32).to_le_bytes())?; w.write_all(it)?; Ok(4 + it.len() as u64) };
        let new = |e: &str| -> std::io::Result<BufWriter<File>> { Ok(BufWriter::with_capacity(1 << 20, File::create(self.side(e))?)) };
        if self.order == Order::Fifo {
            let (mut w, mut len, mut err) = (new("new")?, 0, None);
            gc.garbage = scan_file(&self.path, from, self.valid, |_, it| {
                gc.total += 1;
                if keep(it) { gc.kept += 1; if err.is_none() { match put(&mut w, it) { Ok(n) => len += n, Err(e) => err = Some(e) } } }
            })?;
            if let Some(e) = err { return Err(e); }
            w.flush()?;
            return Ok((len, vec![]));
        }
        // Fresh is served from the end of the file: cut it into chunks, visit them newest first, write the survivors
        // of each chunk to new2, then copy these runs back into file order
        let mut cuts: Vec<u64> = vec![];
        gc.garbage = scan_file(&self.path, from, self.valid, |o, _| { if gc.total % self.mem_cap.max(1) as u64 == 0 { cuts.push(o); } gc.total += 1; })?;
        let mut f = File::open(&self.path)?;
        let mut runs: Vec<(u64, u64, usize)> = vec![];
        let (mut end, mut off, mut buf) = (self.wlen, 0u64, vec![]);
        let mut w = new("new2")?;
        for &s in cuts.iter().rev() {
            buf.clear();
            f.seek(SeekFrom::Start(s))?;
            Read::by_ref(&mut f).take(end - s).read_to_end(&mut buf)?;
            end = s;
            let mut its: Vec<(usize, usize)> = vec![];
            records(&buf, true, self.valid, |o, it| { its.push((o + 4, it.len())); true });
            let mut kept: Vec<(usize, usize)> = its.into_iter().rev().filter(|&(o, n)| keep(&buf[o..o + n])).collect();
            kept.reverse();
            if kept.is_empty() { continue; }
            let mut len = 0;
            for &(o, n) in &kept { len += put(&mut w, &buf[o..o + n])?; }
            gc.kept += kept.len() as u64;
            runs.push((off, len, kept.len()));
            off += len;
        }
        w.flush()?;
        drop(w);
        let mut r = File::open(self.side("new2"))?;
        let mut w = new("new")?;
        let (mut chunks, mut n, mut len) = (vec![], usize::MAX, 0u64);
        for &(o, l, k) in runs.iter().rev() {
            if n.saturating_add(k) > self.mem_cap.max(1) { chunks.push(len); n = 0; }
            n += k;
            r.seek(SeekFrom::Start(o))?;
            if std::io::copy(&mut Read::by_ref(&mut r).take(l), &mut w)? != l { return Err(std::io::ErrorKind::UnexpectedEof.into()); }
            len += l;
        }
        w.flush()?;
        let _ = std::fs::remove_file(self.side("new2"));
        Ok((len, chunks))
    }

    pub fn push(&mut self, item: Vec<u8>) {
        match self.order {
            Order::Fifo => {
                if self.on_disk > 0 || self.mem.len() >= self.mem_cap { self.spill(&item); } else { self.mem.push_back(item); }
            }
            Order::Fresh => {
                self.mem.push_front(item);
                if self.mem.len() > self.mem_cap { let old = self.mem.pop_back().unwrap(); self.spill(&old); }
            }
        }
    }

    /// Moves items from the file back into memory: Fresh — the newest spilled chunk; Fifo (and Fresh files
    /// from before chunks) — up to mem_cap items, oldest spilled first.
    fn refill(&mut self) {
        if self.on_disk == 0 { return; }
        if let Some(w) = self.w.as_mut() { let _ = w.flush(); }
        if let Some(s) = self.chunks.pop() {
            let Ok(mut f) = File::open(&self.path) else { self.on_disk = 0; self.chunks.clear(); return };
            let _ = f.seek(SeekFrom::Start(s));
            let mut buf = Vec::with_capacity((self.wlen - s) as usize);
            let _ = f.take(self.wlen - s).read_to_end(&mut buf);
            let mut i = 0;
            while i + 4 <= buf.len() {
                let n = u32::from_le_bytes(buf[i..i + 4].try_into().unwrap()) as usize;
                if i + 4 + n > buf.len() { break; }
                self.mem.push_front(buf[i + 4..i + 4 + n].to_vec()); // newest ends up in front
                i += 4 + n; self.on_disk = self.on_disk.saturating_sub(1);
            }
            self.w = None;
            if let Ok(f) = OpenOptions::new().write(true).open(&self.path) { let _ = f.set_len(s); }
            self.wlen = s; self.chunk_n = usize::MAX;
            if self.wlen <= self.rpos {
                let _ = OpenOptions::new().write(true).truncate(true).create(true).open(&self.path);
                self.rpos = 0; self.wlen = 0; self.on_disk = 0; self.chunks.clear();
                self.sync();
            }
            return;
        }
        let Ok(mut f) = File::open(&self.path) else { self.on_disk = 0; return };
        let _ = f.seek(SeekFrom::Start(self.rpos));
        let want = (self.wlen - self.rpos).min(16 << 20) as usize;
        let mut buf = vec![0u8; want];
        let got = f.read(&mut buf).unwrap_or(0);
        buf.truncate(got);
        let (mem, cap) = (&mut self.mem, self.mem_cap.max(1));
        let before = mem.len();
        let eof = self.rpos + got as u64 >= self.wlen;
        let (i, _) = records(&buf, eof, self.valid, |_, it| { if mem.len() >= cap { return false; } mem.push_back(it.to_vec()); true });
        self.on_disk = self.on_disk.saturating_sub(self.mem.len() - before);
        self.rpos += i as u64;
        if self.rpos >= self.wlen || self.on_disk == 0 {
            // everything on disk was read: start the file over
            self.w = None;
            let _ = OpenOptions::new().write(true).truncate(true).create(true).open(&self.path);
            self.rpos = 0; self.wlen = 0; self.on_disk = 0; self.chunks.clear(); self.chunk_n = usize::MAX;
            self.freed = 0;
            // at once: an old cursor over a restarted file points into the middle of a record after a kill
            self.sync();
        } else if self.order == Order::Fifo && self.rpos >= self.freed + FREE_STEP {
            // the cursor first: what is before it is gone
            self.sync();
            if free_head(&self.path, self.rpos) { self.freed = self.rpos; }
        }
    }

    pub fn peek(&mut self) -> Option<&Vec<u8>> {
        if self.mem.is_empty() { self.refill(); }
        self.mem.front()
    }

    pub fn pop(&mut self) -> Option<Vec<u8>> {
        if self.mem.is_empty() { self.refill(); }
        self.mem.pop_front()
    }

    /// Flush the file and write the read cursor (cheap; call periodically).
    pub fn sync(&mut self) {
        if let Some(w) = self.w.as_mut() { let _ = w.flush(); }
        let _ = std::fs::write(self.side("cur"), format!("{} {}", self.rpos, self.on_disk));
        if self.order == Order::Fresh {
            let c: Vec<String> = self.chunks.iter().map(|o| o.to_string()).collect();
            let _ = std::fs::write(self.side("chunks"), c.join(" "));
        }
    }

    /// Persist everything, memory part included (on exit).
    pub fn save(&mut self) {
        self.sync();
        if self.mem.is_empty() { let _ = std::fs::remove_file(self.side("mem")); return; }
        let mut b = Vec::new();
        for it in &self.mem { b.extend_from_slice(&(it.len() as u32).to_le_bytes()); b.extend_from_slice(it); }
        let tmp = self.side("mem.tmp");
        if std::fs::write(&tmp, &b).is_ok() { let _ = std::fs::rename(&tmp, self.side("mem")); }
    }
}

pub const NPRIO: usize = 32;

pub struct DiskPq { b: Vec<DiskFifo> }

impl DiskPq {
    pub fn open(dir: &Path, name: &str, mem_cap: usize, valid: Valid) -> DiskPq {
        let _ = std::fs::create_dir_all(dir);
        DiskPq { b: (0..NPRIO).map(|i| DiskFifo::open(&dir.join(format!("{name}.p{i:02}")), mem_cap, Order::Fresh, valid)).collect() }
    }
    pub fn compact(&mut self, prio: usize, keep: impl FnMut(&[u8]) -> bool) -> Gc { self.b[prio].compact(keep) }
    pub fn push(&mut self, prio: usize, item: Vec<u8>) { self.b[prio.min(NPRIO - 1)].push(item); }
    pub fn pop(&mut self) -> Option<(usize, Vec<u8>)> {
        for p in (0..NPRIO).rev() {
            if self.b[p].len() > 0 { if let Some(x) = self.b[p].pop() { return Some((p, x)); } }
        }
        None
    }
    pub fn len(&self) -> usize { self.b.iter().map(|q| q.len()).sum() }
    pub fn disk_len(&self) -> usize { self.b.iter().map(|q| q.disk_len()).sum() }
    pub fn sync(&mut self) { for q in &mut self.b { q.sync(); } }
    pub fn save(&mut self) { for q in &mut self.b { q.save(); } }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn dir(n: &str) -> PathBuf { let d = std::env::temp_dir().join(format!("bdx-store-{n}-{}", std::process::id())); let _ = std::fs::remove_dir_all(&d); std::fs::create_dir_all(&d).unwrap(); d }

    #[test]
    fn track_snapshot_is_exact_or_refused() {
        let p = dir("snap").join("state.snap");
        let mut t = Track::new(100);
        for i in 0..1050u64 { t.set(i.wrapping_mul(0x9E37_79B9_7F4A_7C15), i as u32); }
        t.save(&p, &[1, 2, 3]).unwrap();
        let mut l = Track::new(100);
        assert!(l.load(&p, |t| t[0] == 9).is_none() && l.len() == 0);
        assert_eq!(l.load(&p, |t| t[0] == 1), Some([1, 2, 3]));
        assert_eq!(l.len(), 1050);
        for i in 0..1050u64 { assert_eq!(l.get(i.wrapping_mul(0x9E37_79B9_7F4A_7C15)), Some(i as u32)); }
        // one changed byte, a cut file
        let b = std::fs::read(&p).unwrap();
        let mut c = b.clone(); c[5000] ^= 1;
        std::fs::write(&p, &c).unwrap();
        assert!(l.load(&p, |_| true).is_none());
        std::fs::write(&p, &b[..b.len() - 4]).unwrap();
        assert!(l.load(&p, |_| true).is_none());
        assert_eq!(l.len(), 1050);
    }

    #[test]
    fn hashes_with_metadata_take_half_and_stay() {
        let k = |i: u64| i.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut t = Track::new(64);
        for i in 0..3000 { t.set(k(i), if i % 3 == 0 { DONE | 5 } else { 1 }); }
        for i in 0..3000 { if i % 3 == 1 { t.set(k(i), DONE); } }
        for i in 0..3000 { t.set(k(i), if i % 3 == 2 { 2 } else { DONE }); }
        t.merge();
        assert_eq!((t.len(), t.done(), t.open.ck.len()), (3000, 2000, 1000));
        t.set(k(0), 7);
        t.bulk(vec![(k(1), 9), (k(2), DONE), (k(5000), DONE), (k(5001), 3)]);
        let p = dir("done").join("state.snap");
        t.save(&p, &[1, 2, 3]).unwrap();
        let mut l = Track::new(64);
        l.load(&p, |_| true).unwrap();
        for t in [&t, &l] {
            for i in 3..3000 { assert_eq!(t.get(k(i)).map(is_done), Some(i % 3 != 2)); }
            assert_eq!([0, 1, 2, 5000, 5001].map(|i| t.get(k(i)).map(is_done)), [Some(true), Some(true), Some(true), Some(true), Some(false)]);
            assert_eq!((t.len(), t.done()), (3002, 2002));
        }
    }

    #[test]
    fn the_worst_are_forgotten_evenly() {
        let k = |i: u64| i.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let mut t = Track::new(1000);
        // values 0..10 are scores, 10: never to be forgotten
        for i in 0..110_000u64 { t.set(k(i), (i % 11) as u32); }
        for i in 0..1000 { t.set(k(1_000_000 + i), DONE); }
        t.merge();
        let score = |v: u32| (v < 10).then_some(v as u8);
        let keep = t.bytes() - 15_000 * 8;
        assert_eq!(t.evict(keep, score), 15_000);
        assert!(t.bytes() <= keep && t.evict(keep, score) == 0);
        assert!(t.open.ck.capacity() <= t.open.ck.len() * 21 / 20 + 1);
        let left = |v: u64| (0..110_000).filter(|i| i % 11 == v && t.get(k(*i)).is_some()).count();
        assert_eq!([0, 7, 8, 9, 10].map(left), [10_000, 10_000, 5_000, 0, 10_000]);
        let low = (0..110_000u64).filter(|i| i % 11 == 8 && k(*i) >> 63 == 0 && t.get(k(*i)).is_some()).count();
        assert!((2400..2600).contains(&low), "{low}");
        assert!((0..1000).all(|i| t.get(k(1_000_000 + i)) == Some(DONE)));
        // one that comes back is new
        t.set(k(9), 1); assert_eq!(t.get(k(9)), Some(1));
        assert!(t.evict(0, score) > 0 && left_all(&t) == 11_000);
    }
    fn left_all(t: &Track) -> usize { t.len() }

    #[test]
    fn track_is_a_map() {
        let (mut t, mut m) = (Track::new(700), std::collections::HashMap::new());
        let mut s = 7u64;
        let mut rnd = move || { s = mix(s, 0x5851_F42D_4C95_7F2D); s };
        let mut keys = vec![0, u64::MAX, 0xffff << 48, (1 << 48) - 1, 1 << 48];
        let whole: Vec<(u64, u32)> = (0..5000).map(|i| (rnd(), i)).collect();
        t.bulk(whole.clone()); m.extend(whole.iter().map(|x| (x.0 >> 16, x.1))); keys.extend(whole.iter().map(|x| x.0));
        for i in 0..60_000u32 {
            // every third key close to a known one: the same group, often the same rest
            let k = match i % 3 { 0 => keys[rnd() as usize % keys.len()], 1 => keys[rnd() as usize % keys.len()] ^ 1 << (rnd() % 30), _ => rnd() };
            t.set(k, i); m.insert(k >> 16, i); keys.push(k);
            let q = keys[rnd() as usize % keys.len()] ^ (rnd() % 3) << 16;
            assert_eq!(t.get(q), m.get(&(q >> 16)).copied());
        }
        t.bulk(vec![(keys[9], 3), (keys[9] ^ 1, 8), (77 << 16, 5)]); m.insert(keys[9] >> 16, 8); m.insert(77, 5);
        assert_eq!(t.len(), m.len());
        for (k, v) in &m { assert_eq!(t.get(k << 16 | 5), Some(*v)); }
        // the same after a save
        let p = dir("map").join("state.snap");
        t.save(&p, &[1, 2, 3]).unwrap();
        let mut l = Track::new(700);
        l.load(&p, |_| true).unwrap();
        assert!(l.len() == m.len() && m.iter().all(|(k, v)| l.get(k << 16) == Some(*v)));
    }

    #[test]
    fn hashes_that_differ_in_one_byte_have_other_keys() {
        for base in [[0u8; 20], std::array::from_fn(|i| (i * 37 + 11) as u8)] {
            let mut seen = std::collections::HashSet::from([key(&base) >> 16]);
            for i in 0..20 { for d in 1..=255u8 { let mut h = base; h[i] ^= d; assert!(seen.insert(key(&h) >> 16), "byte {i}"); } }
        }
    }

    /// cargo test --release track_speed -- --ignored --nocapture
    #[test]
    #[ignore]
    fn track_speed() {
        let mut s = 7u64;
        let mut rnd = move || { s = mix(s, 0x5851_F42D_4C95_7F2D); s };
        let mut t = Track::new(1 << 18);
        t.bulk((0..49_000_000).map(|i| (rnd(), i & 0xffff)).collect());
        let a = std::time::Instant::now();
        let mut n = 0;
        for _ in 0..3_000_000 { n += t.get(rnd()).is_some() as u32; }
        let g = a.elapsed();
        for i in 0..200_000 { t.set(rnd(), i); }
        let a = std::time::Instant::now();
        t.merge();
        println!("{} keys, {} MB, get {} ns, merge {} ms ({n})", t.len(), t.bytes() >> 20, g.as_nanos() / 3_000_000, a.elapsed().as_millis());
    }

    #[test]
    fn fifo_spills_and_keeps_order() {
        let d = dir("fifo");
        let mut q = DiskFifo::open(&d.join("q"), 3, Order::Fifo, |_| true);
        for i in 0..10u32 { q.push(i.to_le_bytes().to_vec()); }
        assert_eq!(q.len(), 10);
        let got: Vec<u32> = std::iter::from_fn(|| q.pop()).map(|b| u32::from_le_bytes(b[..4].try_into().unwrap())).collect();
        assert_eq!(got, (0..10).collect::<Vec<_>>());
        assert_eq!(q.len(), 0);
    }

    #[test]
    #[cfg(target_os = "linux")]
    fn fifo_gives_back_what_was_read() {
        use std::os::unix::fs::MetadataExt;
        let p = dir("free").join("q");
        let mut q = DiskFifo::open(&p, 1000, Order::Fifo, |b| b.len() == 1024);
        let item = |i: u32| { let mut v = vec![7u8; 1024]; v[..4].copy_from_slice(&i.to_le_bytes()); v };
        for i in 0..80_000 { q.push(item(i)); }
        for i in 0..60_000 { assert_eq!(q.pop().unwrap(), item(i)); }
        let m = std::fs::metadata(&p).unwrap();
        assert!(m.len() > 77 << 20 && m.blocks() * 512 < 52 << 20, "{} bytes, {} on disk", m.len(), m.blocks() * 512);
        // a restart goes on behind the hole
        q.save();
        let mut q = DiskFifo::open(&p, 1000, Order::Fifo, |b| b.len() == 1024);
        for i in 60_000..80_000 { assert_eq!(q.pop().unwrap(), item(i)); }
        assert!(q.pop().is_none());
    }

    #[test]
    fn fresh_never_drops_and_survives_restart() {
        let d = dir("fresh");
        let mut q = DiskFifo::open(&d.join("q"), 4, Order::Fresh, |_| true);
        for i in 0..100u32 { q.push(i.to_le_bytes().to_vec()); }
        let first: Vec<u32> = (0..2).map(|_| u32::from_le_bytes(q.pop().unwrap()[..4].try_into().unwrap())).collect();
        assert_eq!(first, vec![99, 98]); // newest first
        q.save(); drop(q);
        let mut q = DiskFifo::open(&d.join("q"), 4, Order::Fresh, |_| true);
        assert_eq!(q.len(), 98);
        let mut all: Vec<u32> = std::iter::from_fn(|| q.pop()).map(|b| u32::from_le_bytes(b[..4].try_into().unwrap())).collect();
        all.sort();
        assert_eq!(all, (0..98).collect::<Vec<_>>());
    }

    #[test]
    fn track_merges_and_updates() {
        let mut t = Track::new(100);
        // the two lowest bytes of a key isn't kept
        for k in (0..1000u64).rev() { t.set((k * 7919 % 100_003) << 16, k as u32); }
        for k in 0..1000u64 { assert_eq!(t.get((k * 7919 % 100_003) << 16), Some(k as u32)); }
        t.set(7919 << 16, 42); assert_eq!(t.get(7919 << 16), Some(42));
        assert_eq!(t.len(), 1000); assert_eq!(t.get(5 << 16), None);
        let mut u = Track::new(1 << 20); u.bulk(vec![(3 << 16, 1), (3 << 16, 9), (1 << 16, 0)]);
        assert_eq!(u.get(3 << 16), Some(9)); assert_eq!(u.len(), 2);
    }

    #[test]
    fn pq_serves_highest_first() {
        let d = dir("pq");
        let mut q = DiskPq::open(&d, "x", 2, |_| true);
        for i in 0..50u32 { q.push((i % 5) as usize, i.to_le_bytes().to_vec()); }
        let ps: Vec<usize> = std::iter::from_fn(|| q.pop()).map(|(p, _)| p).collect();
        assert_eq!(ps.len(), 50);
        assert!(ps.windows(2).all(|w| w[0] >= w[1]));
    }

    #[test]
    fn fresh_disk_newest_first() {
        let d = std::env::temp_dir().join(format!("bdxq-fresh-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d); std::fs::create_dir_all(&d).unwrap();
        // a file from before chunks: 0..5 spilled by Fifo
        { let mut q = DiskFifo::open(&d.join("q"), 0, Order::Fifo, |_| true); for i in 0..5u8 { q.push(vec![i]); } q.save(); }
        let mut q = DiskFifo::open(&d.join("q"), 2, Order::Fresh, |_| true);
        for i in 10..20u8 { q.push(vec![i]); }
        let mut got = vec![];
        for _ in 0..5 { got.push(q.pop().unwrap()[0]); }
        q.sync(); q.save();
        let mut q = DiskFifo::open(&d.join("q"), 2, Order::Fresh, |_| true);
        while let Some(x) = q.pop() { got.push(x[0]); }
        // memory 19,18; newest chunk 17,16; then 15,14 ... 10; legacy oldest first
        assert_eq!(got, vec![19, 18, 17, 16, 15, 14, 13, 12, 11, 10, 0, 1, 2, 3, 4]);
        assert_eq!(q.len(), 0);
        let _ = std::fs::remove_dir_all(&d);
    }

    fn it(v: u32) -> Vec<u8> { let mut b = vec![0xAB; 4]; b.extend_from_slice(&v.to_le_bytes()); b }
    fn ok(b: &[u8]) -> bool { b.len() == 8 && b[..4] == [0xAB; 4] }
    fn val(b: &[u8]) -> u32 { u32::from_le_bytes(b[4..].try_into().unwrap()) }

    #[test]
    fn compact_drops_repeats_and_keeps_the_newest() {
        let d = dir("gc");
        let mut q = DiskFifo::open(&d.join("q"), 3, Order::Fresh, ok);
        for i in 0..40u32 { q.push(it(i % 10)); }
        q.save(); drop(q);
        let mut q = DiskFifo::open(&d.join("q"), 3, Order::Fresh, ok);
        let mut seen = std::collections::HashSet::new();
        let g = q.compact(|b| seen.insert(val(b)));
        assert_eq!((g.total, g.kept, g.garbage), (40, 10, 0));
        assert_eq!(q.len(), 10);
        for i in 100..105 { q.push(it(i)); }
        let got: Vec<u32> = std::iter::from_fn(|| q.pop()).map(|b| val(&b)).collect();
        assert_eq!(got, vec![104, 103, 102, 101, 100, 9, 8, 7, 6, 5, 4, 3, 2, 1, 0]);
    }

    #[test]
    fn garbage_does_not_block_a_queue() {
        let d = dir("torn");
        let p = d.join("q");
        let write = |from: u32, to: u32| { let mut b = vec![]; for i in from..to { b.extend_from_slice(&8u32.to_le_bytes()); b.extend_from_slice(&it(i)); } b };
        // a record cut by a kill, then appends of the next run; the cursor points into the middle of a record
        let mut b = write(0, 50); b.truncate(b.len() - 5); b.extend(write(50, 100));
        std::fs::write(&p, &b).unwrap();
        std::fs::write(d.join("q.cur"), "7 99").unwrap();
        let mut q = DiskFifo::open(&p, 10, Order::Fifo, ok);
        let g = q.compact(|_| true);
        assert_eq!((g.total, g.garbage), (99, 7));
        let got: Vec<u32> = std::iter::from_fn(|| q.pop()).map(|b| val(&b)).collect();
        assert_eq!(got, (0..100).filter(|&i| i != 49).collect::<Vec<_>>());
        // and without a dedup pass, garbage met while serving is skipped too
        std::fs::write(&p, &b).unwrap(); let _ = std::fs::remove_file(d.join("q.cur"));
        let mut q = DiskFifo::open(&p, 10, Order::Fifo, ok);
        assert_eq!(std::iter::from_fn(|| q.pop()).count(), 99);
    }
}
