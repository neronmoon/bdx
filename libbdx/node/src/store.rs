//! What a node keeps: a few indexes, one over another, and a journal of what came since the last of them was made.
//! Killed at any moment it starts with everything it had confirmed: a new index counts only once the list of them is replaced.
use anyhow::{bail, Context, Result};
use bdx_index::bencode::B;
use bdx_index::build::{self, group_words, FileRef, Source, Tor};
use bdx_index::codec::{crc, peers_byte, peers_of, SECTOR, SLOTS};
use bdx_index::search::{sector, Disk, FileRec, Files, Found, Group, Hit, Meta, Query, Search, F};
use bdx_index::text;
use bdx_net::proto::PARTS;
use bdx_net::Seg;
use sha2::{Digest, Sha256};
use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::Write;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::SeqCst};
use std::sync::{Arc, Mutex, RwLock};

pub type Ih = [u8; 20];
/// Tells two different records of a torrent apart; peers and time do not count.
pub type Sum = [u8; 8];

pub fn part_of(ih: &Ih) -> u16 { u16::from_be_bytes([ih[0], ih[1]]) }
pub fn sum(t: &Tor) -> Sum { Sha256::new().chain_update(t.ih).chain_update(t.body()).finalize()[..8].try_into().unwrap() }

/// Torrents in the journal before it becomes an index.
const MEM: usize = 2000;
const MEM_BYTES: usize = 16 << 20;
/// A query stops after so many reads of a layer: a node owes its neighbours an answer, not its disk.
const BUDGET: u32 = 400;
/// Torrents in memory at once while a layer is made.
const BATCH: usize = 4000;

#[derive(Clone, Copy)]
struct Key { ih: Ih, sum: Sum, tid: u32 }

struct Layer { id: u32, disk: Disk, meta: Meta, keys: Vec<Key>, dir: PathBuf, /// how many copy its files now
    used: AtomicU32, /// its folder goes with the last of them
    over: AtomicBool }

impl Layer {
    fn leave(&self) { if self.over.load(SeqCst) && self.used.load(SeqCst) == 0 { let _ = std::fs::remove_dir_all(&self.dir); } }
}

/// Layers whose files are being copied.
pub struct Held { pub layers: Vec<(u32, PathBuf)>, /// in the layers, but not to be shown
    pub gone: Vec<Ih>, of: Vec<Arc<Layer>> }
impl Drop for Held { fn drop(&mut self) { for l in &self.of { l.used.fetch_sub(1, SeqCst); l.leave(); } } }

impl Layer {
    fn open(dir: &Path, id: u32) -> Result<Layer> {
        let d = dir.join(id.to_string());
        let (disk, meta) = Disk::open(&d)?;
        let keys: Vec<Key> = std::fs::read(d.join("keys.bin"))?.chunks_exact(32).map(|c| Key { ih: c[..20].try_into().unwrap(), sum: c[20..28].try_into().unwrap(), tid: u32::from_le_bytes(c[28..].try_into().unwrap()) }).collect();
        if keys.len() != meta.torrents as usize { bail!("a broken layer"); }
        Ok(Layer { id, disk, meta, keys, dir: d, used: Default::default(), over: Default::default() })
    }

    fn at(&self, ih: &Ih) -> Option<&Key> { self.keys.binary_search_by(|k| k.ih.cmp(ih)).ok().map(|i| &self.keys[i]) }

    fn span(&self, part: u16) -> &[Key] { let p = |x: u32| self.keys.partition_point(|k| (part_of(&k.ih) as u32) < x); &self.keys[p(part as u32)..p(part as u32 + 1)] }

    fn tor(&self, tid: u32) -> Result<Tor> {
        let gid = u32::from_le_bytes(self.disk.read(&[(F::Tor, tid as u64 * 4, 4)])?[0][..].try_into()?);
        let (mut sec, mut skip, mut gs) = (gid / SLOTS, (gid % SLOTS) as usize, vec![]);
        while sec < self.meta.sectors {
            let mut v = sector(&self.disk.read(&[(F::Rec, sec as u64 * SECTOR as u64, SECTOR)])?[0])?;
            let own: Vec<Group> = v.drain(skip.min(v.len())..).take_while(|g| g.tid == tid).collect();
            let more = !own.is_empty() && skip + own.len() == skip + v.len() + own.len() - v.len();
            let last = own.is_empty() || !more;
            gs.extend(own);
            if last { break; }
            (sec, skip) = (sec + 1, 0);
        }
        Tor::of(&gs).context("no such torrent")
    }
}

/// The memory of a layer that was just made goes back to the system: glibc would keep it for the next time.
pub fn trim() {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    { extern "C" { fn malloc_trim(pad: usize) -> i32; } unsafe { malloc_trim(0); } }
}

/// A torrent of the journal, ready to be searched.
struct Fresh { tor: Tor, sum: Sum, words: HashSet<u32> }

impl Fresh {
    fn new(tor: Tor) -> Fresh {
        let mut w = HashSet::new();
        { let (name, _, _, files) = tor.read(); group_words(name, &files, &mut w); }
        Fresh { sum: sum(&tor), words: w.iter().map(|w| crc(w.as_bytes())).collect(), tor }
    }
}

#[derive(Default)]
struct State {
    seg: Seg,
    layers: Vec<Arc<Layer>>,
    fresh: BTreeMap<Ih, Arc<Fresh>>, bytes: usize,
    /// By layer: what it still has, though it was removed or replaced.
    dead: Arc<Dead>,
    /// Peers counted after the layer was made.
    peers: Arc<HashMap<Ih, u32>>,
    journal: u32,
    /// Digests of parts, until something in them changes.
    sums: HashMap<u16, (u32, [u8; 32])>,
    changes: u64,
}

type Dead = HashMap<u32, HashSet<Ih>>;

fn is_dead(d: &Dead, l: &Layer, ih: &Ih) -> bool { d.get(&l.id).is_some_and(|d| d.contains(ih)) }

type Words = Arc<Vec<(Box<str>, u32)>>;

pub struct Store { dir: PathBuf, /// Words of the largest layer, read when they are first asked for.
    known: Mutex<Option<(u32, Words)>>, state: RwLock<State>, log: Mutex<std::fs::File>, building: Mutex<()>,
    /// The stretch of our segment that is complete, when it is not all of it.
    ready: Mutex<Option<Seg>>,
    /// Hears about every new torrent.
    pub tell: std::sync::OnceLock<Box<dyn Fn(&Tor) + Send + Sync>> }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Put { New, Same, /// another record of the same torrent is here already
    Differs, /// not our part
    Foreign }

fn entry(b: &B) -> Vec<u8> { let e = b.encode(); [&(e.len() as u32).to_le_bytes()[..], &crc(&e).to_le_bytes(), &e].concat() }

pub use bdx_index::records::{pack, unpack};

/// Several layers and fresh torrents as one source for the builder, the most popular first.
struct Merge { layers: Vec<Arc<Layer>>, fresh: Vec<Arc<Fresh>>, order: Vec<(u32, Ih, u32, u32)> }

const FRESH: u32 = u32::MAX;

impl Source for Merge {
    fn len(&self) -> usize { self.order.len() }
    fn load(&self, r: Range<usize>) -> Result<Cow<'_, [Tor]>> {
        self.order[r].iter().map(|(np, _, l, i)| { let mut t = if *l == FRESH { self.fresh[*i as usize].tor.clone() } else { self.layers[*l as usize].tor(*i)? }; t.np = *np; Ok(t) }).collect::<Result<Vec<_>>>().map(Cow::Owned)
    }
}

impl State {
    fn keeps(&self, ih: &Ih) -> bool { self.seg.has(part_of(ih)) }

    /// Every torrent of a part, by hash.
    fn part(&self, part: u16) -> Vec<(Ih, Sum)> {
        let mut v: Vec<(Ih, Sum)> = self.layers.iter().flat_map(|l| l.span(part).iter().filter(|k| !is_dead(&self.dead, l, &k.ih))).map(|k| (k.ih, k.sum)).collect();
        let (mut a, mut b) = ([0; 20], [0xff; 20]);
        a[..2].copy_from_slice(&part.to_be_bytes());
        b[..2].copy_from_slice(&part.to_be_bytes());
        v.extend(self.fresh.range(a..=b).map(|(ih, f)| (*ih, f.sum)));
        v.sort_unstable();
        v
    }

    fn sum_of(&self, ih: &Ih) -> Option<Sum> {
        if let Some(f) = self.fresh.get(ih) { return Some(f.sum); }
        self.layer_of(ih).map(|(_, k)| k.sum)
    }

    fn layer_of(&self, ih: &Ih) -> Option<(&Arc<Layer>, Key)> { self.layers.iter().find_map(|l| l.at(ih).filter(|_| !is_dead(&self.dead, l, ih)).map(|k| (l, *k))) }

    fn hide(&mut self, ih: &Ih) { for l in &self.layers { if l.at(ih).is_some() { Arc::make_mut(&mut self.dead).entry(l.id).or_default().insert(*ih); } } }

    fn touch(&mut self, ih: &Ih) { self.sums.remove(&part_of(ih)); self.changes += 1; }

    /// What a line of the journal says.
    fn apply(&mut self, b: &B) -> Result<()> {
        if let Some(d) = b.get("a") {
            let t = unpack(d)?;
            self.touch(&t.ih);
            // over an old record of a layer
            self.hide(&t.ih);
            self.bytes += t.body().len();
            if let Some(old) = self.fresh.insert(t.ih, Arc::new(Fresh::new(t))) { self.bytes -= old.tor.body().len(); }
        }
        for d in b.get("d").and_then(|d| d.bytes()).unwrap_or(&[]).chunks_exact(20) {
            let ih: Ih = d.try_into()?;
            if let Some(l) = b.get("l").and_then(|l| l.int()) { Arc::make_mut(&mut self.dead).entry(l as u32).or_default().insert(ih); continue; }
            self.touch(&ih);
            if let Some(f) = self.fresh.remove(&ih) { self.bytes -= f.tor.body().len(); }
            self.hide(&ih);
        }
        for d in b.get("s").and_then(|d| d.bytes()).unwrap_or(&[]).chunks_exact(24) { Arc::make_mut(&mut self.peers).insert(d[..20].try_into()?, u32::from_le_bytes(d[20..].try_into()?)); }
        if let Some(s) = b.get("seg") { self.seg = Seg::read(s)?; }
        Ok(())
    }
}

/// Drops the half-written end of a journal. By a handle of its own: Windows doesn't let one that only appends cut the file.
pub(crate) fn cut(path: &Path, len: u64) -> std::io::Result<()> { std::fs::OpenOptions::new().write(true).open(path)?.set_len(len) }

impl Store {
    pub fn open(dir: &Path) -> Result<Store> {
        std::fs::create_dir_all(dir)?;
        let mut s = State::default();
        let mut ids = vec![];
        if let Ok(b) = std::fs::read(dir.join("state")) {
            let b = B::decode(&b)?;
            s.seg = Seg::read(b.get("seg").context("no seg")?)?;
            s.journal = b.get("journal").and_then(|j| j.int()).context("no journal")? as u32;
            ids = b.get("layers").and_then(|l| l.list()).context("no layers")?.iter().filter_map(|n| n.int()).map(|n| n as u32).collect();
        }
        for i in &ids { s.layers.push(Arc::new(Layer::open(dir, *i)?)); }
        // whatever is not on the list was not finished or is not needed
        for f in std::fs::read_dir(dir)? {
            let f = f?;
            let name = f.file_name().to_string_lossy().into_owned();
            let keep = name == "state" || name == format!("journal.{}", s.journal) || name.parse().is_ok_and(|n| ids.contains(&n));
            let ours = name.starts_with("journal.") || name == "state.new" || name.parse::<u32>().is_ok();
            if !keep && ours { if f.file_type()?.is_dir() { std::fs::remove_dir_all(f.path())?; } else { std::fs::remove_file(f.path())?; } }
        }
        let path = dir.join(format!("journal.{}", s.journal));
        let old = std::fs::read(&path).unwrap_or_default();
        let mut at = 0;
        while let Some(h) = old.get(at..at + 8) {
            let n = u32::from_le_bytes(h[..4].try_into()?) as usize;
            let Some(e) = old.get(at + 8..at + 8 + n).filter(|e| crc(e).to_le_bytes() == h[4..]) else { break };
            s.apply(&B::decode(e)?)?;
            at += 8 + n;
        }
        let ready = std::fs::read(dir.join("ready")).ok().and_then(|b| Seg::read(&B::decode(&b).ok()?).ok());
        let log = std::fs::OpenOptions::new().create(true).append(true).open(&path)?;
        // half a line at the end: it was being written when we were killed
        if at < old.len() { cut(&path, at as u64)?; }
        Ok(Store { dir: dir.into(), known: Default::default(), state: RwLock::new(s), log: Mutex::new(log), building: Mutex::new(()), ready: Mutex::new(ready), tell: Default::default() })
    }

    fn write(&self, b: &B) -> Result<()> {
        let e = entry(b);
        let mut log = self.log.lock().unwrap();
        log.write_all(&e)?;
        self.state.write().unwrap().apply(b)
    }

    pub fn seg(&self) -> Seg { self.state.read().unwrap().seg }
    /// Parts that we may answer for: the others are still on their way to us.
    pub fn ready(&self) -> Seg { let s = self.seg(); self.ready.lock().unwrap().map_or(s, |r| crate::serve::common(s, r)) }
    pub fn set_ready(&self, r: Option<Seg>) -> Result<()> {
        let mut now = self.ready.lock().unwrap();
        if *now == r { return Ok(()); }
        let p = self.dir.join("ready");
        match r { Some(s) => std::fs::write(&p, s.encode().encode())?, None => std::fs::remove_file(&p)? }
        *now = r;
        Ok(())
    }
    pub fn len(&self) -> usize { let s = self.state.read().unwrap(); s.layers.iter().map(|l| l.keys.len()).sum::<usize>() + s.fresh.len() - s.dead.values().map(|d| d.len()).sum::<usize>() }
    pub fn is_empty(&self) -> bool { self.len() == 0 }
    /// Grows with every change: what was computed from the store before is still good if it is the same.
    pub fn changes(&self) -> u64 { self.state.read().unwrap().changes }
    pub fn layers(&self) -> usize { self.state.read().unwrap().layers.len() }

    /// Bytes on the disk.
    pub fn size(&self) -> u64 {
        fn du(p: &Path) -> u64 { std::fs::read_dir(p).into_iter().flatten().flatten().map(|f| if f.path().is_dir() { du(&f.path()) } else { f.metadata().map_or(0, |m| m.len()) }).sum() }
        du(&self.dir)
    }

    /// What we keep from now on. Torrents outside are not shown at once and leave the disk with the next rebuild.
    pub fn set_seg(&self, seg: Seg) -> Result<()> { if seg != self.seg() { self.write(&B::dict([("seg", seg.encode())]))?; let mut s = self.state.write().unwrap(); s.sums.clear(); s.changes += 1; } Ok(()) }

    pub fn put(&self, t: Tor) -> Result<Put> {
        { let s = self.state.read().unwrap(); if !s.keeps(&t.ih) { return Ok(Put::Foreign); } if let Some(had) = s.sum_of(&t.ih) { return Ok(if had == sum(&t) { Put::Same } else { Put::Differs }); } }
        self.write(&B::dict([("a", pack(&t))]))?;
        if let Some(f) = self.tell.get() { f(&t); }
        Ok(Put::New)
    }

    /// Instead of the record that is here.
    pub fn replace(&self, t: Tor) -> Result<()> { self.write(&B::dict([("a", pack(&t))])) }

    pub fn remove(&self, ihs: &[Ih]) -> Result<()> { if ihs.is_empty() { return Ok(()); } self.write(&B::dict([("d", B::Bytes(ihs.concat()))])) }

    pub fn set_peers(&self, v: &[(Ih, u32)]) -> Result<()> {
        if v.is_empty() { return Ok(()); }
        self.write(&B::dict([("s", B::Bytes(v.iter().flat_map(|(ih, n)| ih.iter().copied().chain(n.to_le_bytes())).collect()))]))
    }

    /// To the disk for sure, not only to the system.
    pub fn sync(&self) -> Result<()> { Ok(self.log.lock().unwrap().sync_data()?) }

    pub fn has(&self, ih: &Ih) -> Option<Sum> { self.state.read().unwrap().sum_of(ih) }

    pub fn get(&self, ih: &Ih) -> Result<Option<Tor>> {
        let (l, tid, np) = {
            let s = self.state.read().unwrap();
            let np = s.peers.get(ih).copied();
            if let Some(f) = s.fresh.get(ih) { let mut t = f.tor.clone(); t.np = np.unwrap_or(t.np); return Ok(Some(t)); }
            let Some((l, k)) = s.layer_of(ih) else { return Ok(None) };
            (l.clone(), k.tid, np)
        };
        let mut t = l.tor(tid)?;
        t.np = np.unwrap_or(t.np);
        Ok(Some(t))
    }

    pub fn list(&self, part: u16) -> Vec<(Ih, Sum)> { self.state.read().unwrap().part(part) }

    /// How many torrents and the digest of each part of a range.
    pub fn sums(&self, seg: Seg) -> Vec<(u32, [u8; 32])> {
        let parts: Vec<u16> = (0..seg.len).map(|i| seg.from.wrapping_add(i as u16)).collect();
        let (made, at): (Vec<_>, u64) = {
            let s = self.state.read().unwrap();
            (parts.iter().map(|p| match s.sums.get(p) {
                Some(x) => (*p, *x, false),
                None => { let v = s.part(*p); let mut h = Sha256::new(); for (ih, sum) in &v { h.update(ih); h.update(sum); } (*p, (v.len() as u32, h.finalize().into()), true) }
            }).collect(), s.changes)
        };
        if made.iter().any(|m| m.2) { let mut s = self.state.write().unwrap(); if s.changes == at { for m in &made { s.sums.insert(m.0, m.1); } } }
        made.into_iter().map(|m| m.1).collect()
    }

    /// The same for a range as a whole.
    pub fn root(&self, seg: Seg) -> (u32, [u8; 32]) {
        let v = self.sums(seg);
        let mut h = Sha256::new();
        for x in &v { h.update(x.1); }
        (v.iter().map(|x| x.0).sum(), h.finalize().into())
    }

    /// The most popular torrents of a range that answer.
    pub fn find(&self, q: &Query, parts: Seg, limit: usize) -> Result<Found> {
        let (layers, dead, peers, seg, fresh) = {
            let s = self.state.read().unwrap();
            // words of the query that every fresh torrent must have
            let need: Vec<Vec<u32>> = q.terms.iter().map(|t| t.any.iter().map(|w| crc(w.as_bytes())).collect()).collect();
            let fresh: Vec<Arc<Fresh>> = if q.terms.is_empty() { vec![] } else { s.fresh.values().filter(|f| need.iter().all(|t| t.iter().any(|w| f.words.contains(w)))).cloned().collect() };
            (s.layers.clone(), s.dead.clone(), s.peers.clone(), s.seg, fresh)
        };
        let here = |ih: &Ih| { let p = part_of(ih); parts.has(p) && seg.has(p) };
        let mut all = vec![];
        for l in &layers {
            let only = |ih: &Ih| here(ih) && !is_dead(&dead, l, ih);
            let mut s = Search::new(&l.disk, &l.meta);
            s.budget = BUDGET;
            s.only = Some(&only);
            all.push(s.find(q, limit)?);
        }
        let mut f = Found { missing: (0..q.terms.len()).filter(|i| !all.is_empty() && all.iter().all(|f| f.missing.contains(i))).collect(), ..Default::default() };
        for a in all { f.more |= a.more; f.rounds = f.rounds.max(a.rounds); f.reads += a.reads; f.bytes += a.bytes; f.hits.extend(a.hits); }
        for x in &fresh {
            if !here(&x.tor.ih) { continue; }
            let g = x.tor.group();
            let m = q.matches(&g);
            if m.is_empty() { continue; }
            f.hits.push(Hit { ih: g.ih, tid: 0, name: g.name, plen: g.plen, size: g.size, time: g.time, total: g.total, peers: g.peers, files: m.into_iter().take(64).map(|i| g.files[i].clone()).collect::<Vec<FileRec>>() });
        }
        if !fresh.is_empty() { f.missing.clear(); }
        for h in &mut f.hits { if let Some(n) = peers.get(&h.ih) { h.peers = peers_of(peers_byte(*n)); } }
        f.hits.sort_by_key(|h| (std::cmp::Reverse(h.peers), h.ih));
        f.more |= f.hits.len() > limit;
        f.hits.truncate(limit);
        Ok(f)
    }

    /// Words near these, with the words themselves.
    pub fn near(&self, words: &[&str]) -> Result<Vec<Vec<bdx_index::vary::Near>>> {
        let Some(l) = self.state.read().unwrap().layers.iter().max_by_key(|l| l.keys.len()).cloned() else { return Ok(vec![vec![]; words.len()]) };
        Search::new(&l.disk, &l.meta).near(words)
    }

    /// Ways to finish the last word of a text, the likeliest first. Everything is here: nobody hears what is being typed.
    pub fn finish(&self, text: &str, limit: usize) -> Result<Vec<String>> {
        let (before, start) = match text.rfind(char::is_whitespace) { Some(i) => (&text[..i], text[i..].trim_start()), None => ("", text) };
        let Some(start) = text::words_of(start, 1).pop().filter(|s| !s.is_empty()) else { return Ok(vec![]) };
        let (big, fresh) = { let s = self.state.read().unwrap(); (s.layers.iter().max_by_key(|l| l.keys.len()).cloned(), s.fresh.values().cloned().collect::<Vec<_>>()) };
        let mut n: HashMap<String, (u32, u64)> = HashMap::new();
        let mut add = |name: &str, first: bool, by: u64| for w in text::words(name) { if w.starts_with(&start) && w != start { let e = n.entry(w).or_default(); if first { e.0 += 1 } e.1 += by; } };
        for f in &fresh { add(&f.tor.group().name, false, 1); }
        // words that stand together with those before come first
        let q = Query::parse(before);
        if !q.terms.is_empty() { for h in self.find(&q, Seg { from: 0, len: 65536 }, 300)?.hits { add(&h.name, true, 1); for f in h.files.iter().take(3) { add(&f.path, false, 1); } } }
        if let Some(l) = big {
            let mut k = self.known.lock().unwrap();
            if k.as_ref().is_none_or(|k| k.0 != l.id) { *k = Some((l.id, Arc::new(Search::new(&l.disk, &l.meta).vocabulary()?))); }
            let v = k.as_ref().unwrap().1.clone();
            drop(k);
            for (w, c) in v[v.partition_point(|x| *x.0 < *start)..].iter().take_while(|x| x.0.starts_with(&start)) { if **w != start { n.entry(w.to_string()).or_default().1 += *c as u64; } }
        }
        let mut v: Vec<(String, (u32, u64))> = n.into_iter().filter(|x| !bdx_index::banned::word(&x.0)).collect();
        v.sort_by(|a, b| (b.1, &a.0).cmp(&(a.1, &b.0)));
        let sep = if before.is_empty() { "" } else { " " };
        Ok(v.into_iter().map(|x| format!("{before}{sep}{}", x.0)).filter(|t| !bdx_index::banned::name(t)).take(limit).collect())
    }

    /// Words a mistyped one may stand for.
    pub fn hints(&self, words: &[&str]) -> Result<Vec<Vec<(String, u32)>>> {
        let Some(l) = self.state.read().unwrap().layers.iter().max_by_key(|l| l.keys.len()).cloned() else { return Ok(vec![vec![]; words.len()]) };
        Search::new(&l.disk, &l.meta).hints(words)
    }

    pub fn full(&self) -> bool { let s = self.state.read().unwrap(); s.fresh.len() >= MEM || s.bytes >= MEM_BYTES || s.peers.len() > 100_000.max(s.layers.iter().map(|l| l.keys.len()).sum::<usize>()) }

    /// Makes an index of the journal, together with the layers that are not much larger. all: with every layer.
    /// The store answers and takes new records meanwhile.
    pub fn compact(&self, all: bool) -> Result<()> {
        let _one = self.building.lock().unwrap();
        let (m, old, taken, id, seg) = {
            let s = self.state.read().unwrap();
            // a layer goes in when what is newer has grown to half of it
            let (mut from, mut n) = (s.layers.len(), s.fresh.len());
            while from > 0 && (all || s.layers[from - 1].keys.len() <= 2 * n) { from -= 1; n += s.layers[from].keys.len(); }
            let old: Vec<Arc<Layer>> = s.layers[from..].to_vec();
            let fresh: Vec<Arc<Fresh>> = s.fresh.values().cloned().collect();
            let np = |ih: &Ih, had: u32| s.peers.get(ih).copied().unwrap_or(had);
            let mut order = vec![];
            for (n, l) in old.iter().enumerate() {
                let live = live(l)?;
                for k in &l.keys { if s.keeps(&k.ih) && !is_dead(&s.dead, l, &k.ih) { order.push((np(&k.ih, peers_of(live[k.tid as usize])), k.ih, n as u32, k.tid)); } }
            }
            for (n, f) in fresh.iter().enumerate() { if s.keeps(&f.tor.ih) { order.push((np(&f.tor.ih, f.tor.np), f.tor.ih, FRESH, n as u32)); } }
            order.sort_unstable_by_key(|o| (std::cmp::Reverse(o.0), o.1));
            (Merge { layers: old.clone(), fresh, order }, old, s.fresh.clone(), s.layers.iter().map(|l| l.id + 1).max().unwrap_or(0).max(s.journal + 1), s.seg)
        };
        if m.order.is_empty() && old.is_empty() && taken.is_empty() { return Ok(()); }
        let dir = self.dir.join(id.to_string());
        let made = if m.order.is_empty() { None } else {
            build::build(&m, &dir, BATCH)?;
            let mut keys = vec![];
            for (tid, o) in m.order.iter().enumerate() {
                let sum = if o.2 == FRESH { m.fresh[o.3 as usize].sum } else { m.layers[o.2 as usize].at(&o.1).unwrap().sum };
                keys.push((o.1, sum, tid as u32));
            }
            keys.sort_unstable();
            std::fs::write(dir.join("keys.bin"), keys.iter().flat_map(|k| k.0.iter().copied().chain(k.1).chain(k.2.to_le_bytes())).collect::<Vec<u8>>())?;
            // opened for writing: Windows flushes nothing else
            for f in std::fs::read_dir(&dir)? { std::fs::OpenOptions::new().write(true).open(f?.path())?.sync_all()?; }
            Some(Arc::new(Layer::open(&self.dir, id)?))
        };
        // from here on nothing comes in until the new list is in place
        let mut log = self.log.lock().unwrap();
        let mut s = self.state.write().unwrap();
        let gone: HashSet<u32> = old.iter().map(|l| l.id).collect();
        let mut layers: Vec<Arc<Layer>> = s.layers.iter().filter(|l| !gone.contains(&l.id)).cloned().collect();
        if let Some(l) = &made { layers.push(l.clone()); }
        let mut left = BTreeMap::new();
        for (ih, f) in &s.fresh { if !taken.get(ih).is_some_and(|t| Arc::ptr_eq(t, f)) { left.insert(*ih, f.clone()); } }
        let mut now_dead: Dead = s.dead.iter().filter(|(l, _)| !gone.contains(l)).map(|(l, d)| (*l, d.clone())).collect();
        if let Some(l) = &made {
            // removed or replaced while we were building
            let changed: HashSet<Ih> = m.order.iter().filter(|o| if o.2 == FRESH { !s.fresh.get(&o.1).is_some_and(|f| Arc::ptr_eq(f, &m.fresh[o.3 as usize])) } else { is_dead(&s.dead, &m.layers[o.2 as usize], &o.1) }).map(|o| o.1).collect();
            if !changed.is_empty() { now_dead.insert(l.id, changed); }
        }
        let peers: HashMap<Ih, u32> = s.peers.iter().filter(|(ih, _)| layers.iter().filter(|l| made.as_ref().is_none_or(|m| m.id != l.id)).any(|l| l.at(ih).is_some()) || left.contains_key(*ih)).map(|x| (*x.0, *x.1)).collect();
        let journal = id;
        let path = self.dir.join(format!("journal.{journal}"));
        let mut j = std::fs::File::create(&path)?;
        let mut b = vec![];
        for (l, d) in &now_dead { b.extend(entry(&B::dict([("d", B::Bytes(d.iter().flatten().copied().collect())), ("l", B::Int(*l as i64))]))); }
        if !peers.is_empty() { b.extend(entry(&B::dict([("s", B::Bytes(peers.iter().flat_map(|(ih, n)| ih.iter().copied().chain(n.to_le_bytes())).collect()))]))); }
        for f in left.values() { b.extend(entry(&B::dict([("a", pack(&f.tor))]))); }
        if s.seg != seg { b.extend(entry(&B::dict([("seg", s.seg.encode())]))); }
        j.write_all(&b)?;
        j.sync_all()?;
        let list = B::dict([("journal", B::Int(journal as i64)), ("layers", B::List(layers.iter().map(|l| B::Int(l.id as i64)).collect())), ("seg", seg.encode())]);
        let new = self.dir.join("state.new");
        { let mut f = std::fs::File::create(&new)?; f.write_all(&list.encode())?; f.sync_all()?; }
        std::fs::rename(&new, self.dir.join("state"))?;
        let before = s.journal;
        s.bytes = left.values().map(|f| f.tor.body().len()).sum();
        (s.layers, s.fresh, s.dead, s.peers, s.journal) = (layers, left, Arc::new(now_dead), Arc::new(peers), journal);
        *log = std::fs::OpenOptions::new().append(true).open(&path)?;
        drop((s, log));
        let _ = std::fs::remove_file(self.dir.join(format!("journal.{before}")));
        for l in old { l.over.store(true, SeqCst); l.leave(); }
        drop((m, taken));
        trim();
        Ok(())
    }

    /// Its layers as they are; they are not replaced while this is held.
    pub fn hold(&self) -> Held {
        let layers: Vec<Arc<Layer>>;
        let mut gone: HashSet<Ih> = HashSet::new();
        {
            let s = self.state.read().unwrap();
            layers = s.layers.clone();
            for l in &layers { l.used.fetch_add(1, SeqCst); }
            for d in s.dead.values() { for ih in d { if s.sum_of(ih).is_none() { gone.insert(*ih); } } }
        }
        Held { layers: layers.iter().map(|l| (l.id, self.dir.join(l.id.to_string()))).collect(), gone: gone.into_iter().collect(), of: layers }
    }

    /// Everything of a range, for tests and copies.
    pub fn all(&self) -> Vec<Ih> { let seg = self.seg(); (0..seg.len.min(PARTS)).flat_map(|i| self.list(seg.from.wrapping_add(i as u16))).map(|x| x.0).collect() }
}

fn live(l: &Layer) -> Result<Vec<u8>> { Ok(l.disk.read(&[(F::Live, 0, l.meta.torrents as usize)])?.remove(0)) }

/// A torrent from its parts; for those who make records themselves.
pub fn tor(ih: Ih, name: &str, plen: u64, files: &[(String, u64)], np: u32, time: u64) -> Result<Tor> {
    let f: Vec<FileRef> = files.iter().enumerate().map(|(i, f)| FileRef { path: f.0.as_bytes(), size: f.1, root: None, no: i as u32 }).collect();
    Tor::new(ih, np, time, Tor::pack(name.as_bytes(), plen, f.len(), f.iter()))
}
