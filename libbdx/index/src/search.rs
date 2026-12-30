//! Queries. The same code reads a disk and HTTP: everything it needs next is asked for in one batch.
use crate::fields::Cond;
use crate::codec::*;
use crate::build::{piece, PIECE};
use crate::text;
use anyhow::{bail, Context, Result};
use std::collections::{BTreeMap, HashMap};
use std::path::Path;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum F { Terms, Post, Rec, Tor, Live, Hint, /// see addr.rs; may be missing
    Addr }

impl F {
    pub fn name(self) -> &'static str {
        match self { F::Terms => "terms", F::Post => "post", F::Rec => "rec", F::Tor => "tor", F::Live => "live", F::Hint => "hint", F::Addr => "addr" }
    }
}

/// A read cut where the pieces of a file end: names of the pieces, places in them and lengths.
pub fn split(f: F, at: u64, n: usize) -> Vec<(String, u64, usize)> {
    let (mut at, mut left, mut out) = (at, n, vec![]);
    while left > 0 {
        let k = left.min((PIECE - at % PIECE) as usize);
        out.push((piece(f.name(), at), at % PIECE, k));
        at += k as u64;
        left -= k;
    }
    out
}

pub trait Files: Sync {
    /// All of the reads at once; the answers are in the same order, each of the full length.
    fn read(&self, what: &[(F, u64, usize)]) -> Result<Vec<Vec<u8>>>;
}

#[derive(Clone, Debug, Default)]
pub struct Meta { /// of the words in it: text::RULES, or older
    pub rules: u32, pub dict: u32, pub torrents: u32, pub groups: u64, pub files: u64, pub sectors: u32, pub term_pages: u32, pub hint_pages: u32 }

impl Meta {
    pub fn parse(s: &str) -> Result<Meta> {
        let v: serde_json::Value = serde_json::from_str(s)?;
        Meta::new(|k| v[k].as_u64())
    }

    pub fn new(get: impl Fn(&str) -> Option<u64>) -> Result<Meta> {
        let n = |k: &str| get(k).with_context(|| format!("no {k}"));
        if n("v")? != 1 || !(1..=text::RULES as u64).contains(&n("rules")?) { bail!("an index of another version"); }
        if n("dict")? != dict_id() as u64 { bail!("an index with another dictionary"); }
        Ok(Meta { rules: n("rules")? as u32, dict: dict_id(), torrents: n("torrents")? as u32, groups: n("groups")?, files: n("files")?, sectors: n("sectors")? as u32, term_pages: n("term_pages")? as u32, hint_pages: n("hint_pages")? as u32 })
    }
}

/// Files of a folder.
pub struct Disk { files: Vec<(F, Vec<std::fs::File>)> }

impl Disk {
    pub fn open(dir: &Path) -> Result<(Disk, Meta)> {
        let meta = Meta::parse(&std::fs::read_to_string(dir.join("seg.json"))?)?;
        let files = [F::Terms, F::Post, F::Rec, F::Tor, F::Live, F::Hint].into_iter()
            .map(|f| {
                let mut v = vec![];
                loop {
                    match std::fs::File::open(dir.join(piece(f.name(), v.len() as u64 * PIECE))) {
                        Ok(x) => v.push(x),
                        Err(_) if !v.is_empty() => return Ok((f, v)),
                        Err(e) => return Err(e).context(f.name()),
                    }
                }
            }).collect::<Result<_>>()?;
        Ok((Disk { files }, meta))
    }

    fn one(&self, &(f, at, n): &(F, u64, usize)) -> Result<Vec<u8>> {
        let files = &self.files.iter().find(|x| x.0 == f).expect("every file is open").1;
        let mut out = vec![0; n];
        let mut done = 0;
        while done < n {
            let at = at + done as u64;
            let k = (n - done).min((PIECE - at % PIECE) as usize);
            Self::part(files.get((at / PIECE) as usize).context("a read after the end")?, at % PIECE, &mut out[done..done + k])?;
            done += k;
        }
        Ok(out)
    }

    fn part(file: &std::fs::File, at: u64, b: &mut [u8]) -> Result<()> {
        #[cfg(unix)]
        std::os::unix::fs::FileExt::read_exact_at(file, b, at)?;
        #[cfg(windows)]
        {
            let mut done = 0;
            while done < b.len() {
                let k = std::os::windows::fs::FileExt::seek_read(file, &mut b[done..], at + done as u64)?;
                if k == 0 { bail!("cut short"); }
                done += k;
            }
        }
        Ok(())
    }
}

impl Files for Disk {
    fn read(&self, what: &[(F, u64, usize)]) -> Result<Vec<Vec<u8>>> { what.iter().map(|w| self.one(w)).collect() }
}

#[derive(Clone, Debug, PartialEq)]
pub struct FileRec { pub no: u32, pub path: String, pub size: u64, pub root: Option<[u8; 32]> }

/// Up to 64 files of a torrent.
#[derive(Clone, Debug)]
pub struct Group { pub ih: [u8; 20], pub tid: u32, pub name: String, pub plen: u64, pub size: u64, pub time: u64, pub total: u32, pub first: u32, pub peers: u32, pub files: Vec<FileRec> }

fn group(b: &[u8]) -> Result<Group> {
    let mut c = Cur(b);
    if c.u8()? != 0 { bail!("a record of an unknown kind"); }
    let ih = c.take(20)?.try_into()?;
    let tid = c.var()? as u32;
    let peers = peers_of(c.u8()?);
    let name = String::from_utf8_lossy(c.str()?).into_owned();
    let (plen, size, time, total, first, n) = (c.var()?, c.var()?, c.var()?.saturating_mul(3600), c.var()? as u32, c.var()? as u32, c.var()?);
    let mut files = vec![];
    let (mut prev, mut no): (Vec<u8>, u32) = (vec![], first);
    for _ in 0..n {
        let same = c.u8()? as usize;
        if same > prev.len() { bail!("a broken path"); }
        prev.truncate(same);
        prev.extend_from_slice(c.str()?);
        let len = c.var()?;
        let gap = c.var()?;
        no = no.wrapping_add((gap >> 1) as u32);
        let root = if gap & 1 == 1 { Some(c.take(32)?.try_into()?) } else { None };
        files.push(FileRec { no, path: String::from_utf8_lossy(&prev).into_owned(), size: len, root });
        no = no.wrapping_add(1);
    }
    Ok(Group { ih, tid, name, plen, size, time, total, first, peers, files })
}

/// All groups of a sector.
pub fn sector(b: &[u8]) -> Result<Vec<Group>> {
    let mut c = Cur(b);
    let n = c.u16()? as usize;
    let raw = unpack(c.take(n)?, true, 1 << 17)?;
    let mut c = Cur(&raw);
    let k = c.u16()? as usize;
    (0..k).map(|_| { let at = c.u16()? as usize; group(raw.get(at..).context("a broken sector")?) }).collect()
}

/// A word of a query with everything that will do for it.
#[derive(Clone, Debug, Default)]
pub struct Term { pub any: Vec<String> }

#[derive(Clone, Debug, Default)]
pub struct Query { pub terms: Vec<Term>, pub not: Vec<String>, pub phrases: Vec<Vec<String>>, /// fields that a name must have: see fields.rs
    pub conds: Vec<Cond> }

impl Query {
    /// Adds conditions; words that they imply go to the index together with the others.
    pub fn with(mut self, conds: &[Cond]) -> Query {
        for c in conds { if let Some(any) = c.words() { self.terms.push(Term { any }); } }
        self.conds = conds.to_vec();
        self
    }

    /// words, "a phrase", -without, kind:video, size:N (exact, for files from 1 MB on)
    pub fn parse(s: &str) -> Query {
        let mut q = Query::default();
        let mut add = |w: &str| { let any = vec![text::key(w).to_string()]; if !q.terms.iter().any(|t: &Term| t.any == any) { q.terms.push(Term { any }); } };
        for (i, part) in s.split(['"', '“', '”', '„', '«', '»']).enumerate() {
            if i % 2 == 1 {
                let ws = text::words(part);
                ws.iter().for_each(|w| add(w));
                if ws.len() > 1 { q.phrases.push(ws); }
                continue;
            }
            for w in part.split_whitespace() {
                if let Some(n) = w.strip_prefix('-').filter(|n| n.starts_with(char::is_alphanumeric)) { q.not.extend(text::words(n)); continue; }
                if w.starts_with("kind:") || w.starts_with("size:") { add(&w.to_lowercase()); continue; }
                text::words(w).iter().for_each(|w| add(w));
            }
        }
        q
    }
}

/// Words of a text for checking a record against a query.
struct Has { words: std::collections::HashSet<String>, seq: Vec<String> }

impl Has {
    fn new(s: &str) -> Has {
        let seq = text::words(s);
        let mut words: std::collections::HashSet<String> = seq.iter().map(|w| text::key(w)).flat_map(|w| [Some(w), text::season(w)]).flatten().map(|w| w.to_string()).collect();
        words.extend(text::pairs(s));
        Has { words, seq }
    }
}

impl Query {
    /// Which files of a group answer the query. The words may stand in the torrent's name and in the path, a phrase in one of them.
    pub fn matches(&self, g: &Group) -> Vec<usize> {
        let name = Has::new(&g.name);
        if self.not.iter().any(|w| name.words.contains(text::key(w))) { return vec![]; }
        let left: Vec<&Term> = self.terms.iter().filter(|t| !t.any.iter().any(|w| name.words.contains(w))).collect();
        let conds = (!self.conds.is_empty()).then(|| crate::fields::of(&g.name, &g.files.iter().map(|f| (&f.path[..], f.size)).collect::<Vec<_>>()));
        g.files.iter().enumerate().filter(|(_, f)| {
            if conds.is_none() && left.is_empty() && self.not.is_empty() && self.phrases.is_empty() { return true; }
            let p = Has::new(&f.path);
            // a word of the torrent or of the file, then what they say together
            (conds.is_none() || self.conds.iter().all(|c| c.among(&crate::fields::of_file(conds.as_ref().unwrap(), &f.path))))
                && left.iter().all(|t| t.any.iter().any(|w| match w.strip_prefix("kind:") { Some(k) => text::kind(&f.path) == Some(k), None => match w.strip_prefix("size:") { Some(n) => n.parse() == Ok(f.size), None => p.words.contains(w) } }))
                && !self.not.iter().any(|w| p.words.contains(text::key(w)))
                && self.phrases.iter().all(|ph| [&name, &p].iter().any(|h| h.seq.windows(ph.len()).any(|s| s == ph)))
        }).map(|x| x.0).collect()
    }
}

/// A torrent that answers a query.
#[derive(Clone, Debug)]
pub struct Hit {
    pub ih: [u8; 20], pub tid: u32, pub name: String, pub plen: u64, /// all files together
    pub size: u64, /// when it was found, unix time
    pub time: u64, pub total: u32,
    /// When the index was made; live.bin may know better.
    pub peers: u32,
    /// Files that answer, in the torrent's order: those of the first groups that do.
    pub files: Vec<FileRec>,
}

#[derive(Clone, Debug, Default)]
pub struct Found {
    /// The most popular first.
    pub hits: Vec<Hit>,
    /// There may be more.
    pub more: bool,
    /// Words of the query that this segment does not have.
    pub missing: Vec<usize>,
    pub rounds: u32, pub reads: u32, pub bytes: u64,
}

struct List { count: usize, whole: Option<Vec<u32>>, at: u64, len: usize, blocks: usize, toc: Vec<(u32, u32)>, got: HashMap<usize, Vec<u32>> }

impl List {
    /// Lists up to this size come whole: cheaper than one more round.
    const WHOLE: usize = 64 << 10;

    fn blocks_in(&self, lo: u32, hi: u32) -> std::ops::Range<usize> {
        if self.whole.is_some() { return 0..0; }
        let a = self.toc.partition_point(|t| t.0 < lo);
        let b = self.toc.partition_point(|t| t.0 < hi);
        a..(b + 1).min(self.blocks)
    }
    fn read_of(&self, i: usize) -> (F, u64, usize) {
        let start = if i == 0 { 0 } else { self.toc[i - 1].1 };
        (F::Post, self.at + (self.blocks * 8) as u64 + start as u64, (self.toc[i].1 - start) as usize)
    }
    fn put(&mut self, i: usize, b: &[u8]) -> Result<()> {
        let prev = if i == 0 { 0 } else { self.toc[i - 1].0 };
        let n = if i + 1 == self.blocks { self.count - i * BLOCK } else { BLOCK };
        self.got.insert(i, block(b, n, prev)?);
        Ok(())
    }
    /// Numbers from lo to hi; the blocks must be there.
    fn range(&self, lo: u32, hi: u32, out: &mut Vec<u32>) {
        let mut add = |v: &[u32]| out.extend_from_slice(&v[v.partition_point(|x| *x < lo)..v.partition_point(|x| *x <= hi)]);
        if let Some(w) = &self.whole { return add(w); }
        for i in self.blocks_in(lo, hi) { add(&self.got[&i]); }
    }
}

pub struct Search<'a> {
    files: &'a dyn Files, meta: &'a Meta,
    /// Stop after this many reads and say that there may be more: words that meet in few files but in many groups cost a lot.
    pub budget: u32,
    /// Only torrents that pass; the others are as if they were not in the index.
    pub only: Option<&'a (dyn Fn(&[u8; 20]) -> bool + Sync)>,
    pub rounds: u32, pub reads: u32, pub bytes: u64,
}

impl<'a> Search<'a> {
    pub fn new(files: &'a dyn Files, meta: &'a Meta) -> Search<'a> { Search { files, meta, budget: u32::MAX, only: None, rounds: 0, reads: 0, bytes: 0 } }

    fn read(&mut self, what: &[(F, u64, usize)]) -> Result<Vec<Vec<u8>>> {
        if what.is_empty() { return Ok(vec![]); }
        self.rounds += 1;
        self.reads += what.len() as u32;
        self.bytes += what.iter().map(|w| w.2 as u64).sum::<u64>();
        let r = self.files.read(what)?;
        if r.len() != what.len() || r.iter().zip(what).any(|(b, w)| b.len() != w.2) { bail!("a short read"); }
        Ok(r)
    }

    /// Entries of the pages that hashes point to, with everything their chains hold.
    fn pages(&mut self, f: F, n: u32, dict: bool, hashes: &[u32]) -> Result<HashMap<u32, Vec<Vec<u8>>>> {
        let mut out: HashMap<u32, Vec<Vec<u8>>> = HashMap::new();
        let mut want: Vec<(u32, u32)> = hashes.iter().map(|h| page_of(*h, n)).map(|p| (p, p)).collect();
        want.sort_unstable();
        want.dedup();
        for _ in 0..64 {
            if want.is_empty() { return Ok(out); }
            let got = self.read(&want.iter().map(|w| (f, w.1 as u64 * PAGE as u64, PAGE)).collect::<Vec<_>>())?;
            let mut next = vec![];
            for ((home, _), b) in want.iter().zip(got) {
                let (raw, more) = page(&b, dict)?;
                out.entry(*home).or_default().push(raw);
                if let Some(m) = more { next.push((*home, m)); }
            }
            want = next;
        }
        bail!("an endless chain of pages")
    }

    /// Lists of each word. More than one when words of a page share a hash: records tell which of them it was.
    fn lists(&mut self, words: &[&str]) -> Result<Vec<Vec<List>>> {
        let hash = |w: &str| crc(w.as_bytes());
        let pages = self.pages(F::Terms, self.meta.term_pages, false, &words.iter().map(|w| hash(w)).collect::<Vec<_>>())?;
        words.iter().map(|w| {
            let mut got = vec![];
            for raw in &pages[&page_of(hash(w), self.meta.term_pages)] { words_in(raw, hash(w), &mut got)?; }
            Ok(got.into_iter().map(|p| match p {
                Place::Here(v) => List { count: v.len(), whole: Some(v), at: 0, len: 0, blocks: 0, toc: vec![], got: HashMap::new() },
                Place::List { count, at, len } => List { count: count as usize, whole: None, at, len: len as usize, blocks: (count as usize).div_ceil(BLOCK), toc: vec![], got: HashMap::new() },
            }).collect())
        }).collect()
    }

    /// The most popular torrents that have every word of the query.
    pub fn find(&mut self, q: &Query, limit: usize) -> Result<Found> {
        let mut out = Found::default();
        if q.terms.is_empty() { return Ok(out); }
        let words: Vec<&str> = q.terms.iter().flat_map(|t| t.any.iter().map(|w| match w.split_once('_') {
            // an old index does not have these: the word alone leads to the records, and they tell
            Some((w, _)) if self.meta.rules < 2 => w,
            _ => w,
        })).collect();
        let mut all = self.lists(&words)?.into_iter();
        // one set of lists for each word
        let mut sets: Vec<Vec<List>> = q.terms.iter().map(|t| all.by_ref().take(t.any.len()).flatten().collect::<Vec<_>>()).collect();
        out.missing = sets.iter().enumerate().filter(|(_, s)| s.is_empty()).map(|x| x.0).collect();
        if out.missing.is_empty() { self.walk(q, &mut sets, limit, &mut out)?; }
        (out.rounds, out.reads, out.bytes) = (self.rounds, self.reads, self.bytes);
        Ok(out)
    }

    fn walk(&mut self, q: &Query, sets: &mut [Vec<List>], limit: usize, out: &mut Found) -> Result<()> {
        sets.sort_by_key(|s| s.iter().map(|l| l.count).sum::<usize>());
        // short lists whole, tables of the long ones
        let mut what = vec![];
        let mut who = vec![];
        for (i, s) in sets.iter().enumerate() {
            for (j, l) in s.iter().enumerate() {
                if l.whole.is_some() { continue; }
                what.push((F::Post, l.at, if l.len <= List::WHOLE { l.len } else { (l.blocks * 8).max(List::WHOLE) }));
                who.push((i, j));
            }
        }
        for ((i, j), b) in who.into_iter().zip(self.read(&what)?) {
            let l = &mut sets[i][j];
            let t = if l.blocks > 1 { l.blocks * 8 } else { 0 };
            l.toc = if t > 0 { b.get(..t).context("a broken list")?.chunks(8).map(|c| (u32::from_le_bytes(c[..4].try_into().unwrap()), u32::from_le_bytes(c[4..].try_into().unwrap()))).collect() } else { vec![(u32::MAX, l.len as u32)] };
            if l.toc.windows(2).any(|w| w[0].0 >= w[1].0 || w[0].1 >= w[1].1) || t + l.toc.last().context("a broken list")?.1 as usize != l.len { bail!("a broken list"); }
            if l.len <= List::WHOLE {
                for k in 0..l.blocks {
                    let start = if k == 0 { 0 } else { l.toc[k - 1].1 as usize };
                    let end = l.toc[k].1 as usize;
                    l.put(k, &b[t + start..t + end])?;
                }
                let mut v = Vec::with_capacity(l.count);
                for k in 0..l.blocks { v.append(&mut l.got.remove(&k).unwrap()); }
                l.whole = Some(v);
            } else {
                // the start of the list came along: that is what is needed first
                for k in 0..l.blocks {
                    let start = if k == 0 { 0 } else { l.toc[k - 1].1 as usize };
                    let end = l.toc[k].1 as usize;
                    if t + end > b.len() { break; }
                    l.put(k, &b[t + start..t + end])?;
                }
            }
        }
        let mut lo = 0u32;
        let mut step = 1usize;
        let mut ready: Vec<u32> = vec![];
        let mut hits: BTreeMap<u32, Hit> = BTreeMap::new();
        // grows while records turn out not to fit: a round costs more than a few extra reads
        let mut extra = 8usize;
        let mut spent = false;
        loop {
            // the next stretch of the rarest word: up to the end of a few blocks of its longest list
            let longest = sets[0].iter().filter(|l| l.whole.is_none()).max_by_key(|l| l.count);
            let hi = match longest {
                // a short list goes in portions too: common words cost a block for almost every candidate
                None => {
                    let mut v: Vec<u32> = sets[0].iter().flat_map(|l| { let w = l.whole.as_ref().unwrap(); &w[w.partition_point(|x| *x < lo)..] }).copied().collect();
                    let n = 128 * step;
                    if v.len() <= n { u32::MAX } else { *v.select_nth_unstable(n - 1).1 }
                }
                Some(l) => { let i = l.toc.partition_point(|t| t.0 < lo) + step - 1; if i + 1 >= l.blocks { u32::MAX } else { l.toc[i].0 } }
            };
            for i in 0..sets.len() {
                let mut what = vec![];
                let mut who = vec![];
                for (j, l) in sets[i].iter().enumerate() {
                    for k in l.blocks_in(lo, hi) {
                        if l.got.contains_key(&k) { continue; }
                        // of the other words only the blocks that may have what is left
                        if i > 0 {
                            let from = if k == 0 { 0 } else { l.toc[k - 1].0 + 1 };
                            let a = ready.partition_point(|x| *x < from);
                            if a == ready.len() || k + 1 < l.blocks && ready[a] > l.toc[k].0 { continue; }
                        }
                        what.push(l.read_of(k));
                        who.push((j, k));
                    }
                }
                // cheaper to look into the records themselves: they are compared with the query anyway
                if i > 0 && what.len() > ready.len() { continue; }
                for ((j, k), b) in who.into_iter().zip(self.read(&what)?) { sets[i][j].put(k, &b)?; }
                if i == 0 {
                    for l in &sets[0] { l.range(lo, hi, &mut ready); }
                    if sets[0].len() > 1 { ready.sort_unstable(); ready.dedup(); }
                } else {
                    ready.retain(|g| sets[i].iter().any(|l| match &l.whole {
                        Some(w) => w.binary_search(g).is_ok(),
                        None => { let k = l.toc.partition_point(|t| t.0 < *g); l.got.get(&k).is_some_and(|b| b.binary_search(g).is_ok()) }
                    }));
                }
                if ready.is_empty() { break; }
            }
            // records of what is left, until there are enough torrents
            let mut left = &ready[..];
            while !left.is_empty() {
                if self.reads >= self.budget { spent = true; break; }
                let n = (limit.saturating_sub(hits.len()) + extra).min(left.len());
                extra = (extra * 2).min(512);
                let (now, rest) = left.split_at(n);
                left = rest;
                let mut secs: Vec<u32> = now.iter().map(|g| g / SLOTS).collect();
                secs.dedup();
                let got = self.read(&secs.iter().map(|s| (F::Rec, *s as u64 * SECTOR as u64, SECTOR)).collect::<Vec<_>>())?;
                let mut last = None;
                for (s, b) in secs.iter().zip(&got) {
                    let gs = sector(b)?;
                    for g in now.iter().filter(|g| *g / SLOTS == *s) {
                        let g = gs.get((g % SLOTS) as usize).context("no such group")?;
                        last = Some((g.tid, (g.first as usize + g.files.len()) < g.total as usize));
                        if self.only.is_some_and(|f| !f(&g.ih)) { continue; }
                        let m = q.matches(g);
                        if m.is_empty() { continue; }
                        let h = hits.entry(g.tid).or_insert_with(|| Hit { ih: g.ih, tid: g.tid, name: g.name.clone(), plen: g.plen, size: g.size, time: g.time, total: g.total, peers: g.peers, files: vec![] });
                        h.files.extend(m.into_iter().map(|i| g.files[i].clone()));
                    }
                }
                if hits.len() > limit { break; }
                // a torrent of thousands of files that all answer: go to the one after it
                if let Some((tid, true)) = last {
                    if hits.get(&tid).is_some_and(|h| h.files.len() >= 64) && !left.is_empty() && tid + 1 < self.meta.torrents {
                        let b = self.read(&[(F::Tor, (tid as u64 + 1) * 4, 4)])?;
                        let next = u32::from_le_bytes(b[0][..].try_into()?);
                        left = &left[left.partition_point(|g| *g < next)..];
                    }
                }
            }
            if hits.len() > limit || spent || hi == u32::MAX { break; }
            ready.clear();
            // blocks that end before the next stretch are not needed again
            for l in sets.iter_mut().flatten() { let List { toc, got, .. } = l; got.retain(|k, _| toc[*k].0 > hi); }
            lo = hi + 1;
            step = (step * 4).min(64);
        }
        out.more = hits.len() > limit || spent;
        out.hits = hits.into_values().take(limit).collect();
        for h in &mut out.hits { h.files.truncate(64); }
        Ok(())
    }

    /// Every word that people type, with how many groups have it; in order.
    pub fn vocabulary(&mut self) -> Result<Vec<(Box<str>, u32)>> {
        let mut all: Vec<(Box<str>, u32)> = vec![];
        for from in (0..self.meta.hint_pages).step_by(512) {
            let n = (self.meta.hint_pages - from).min(512);
            for b in self.read(&(from..from + n).map(|p| (F::Hint, p as u64 * PAGE as u64, PAGE)).collect::<Vec<_>>())? {
                let (raw, _) = page(&b, true)?;
                let mut c = Cur(&raw);
                while !c.0.is_empty() { let w: Box<str> = String::from_utf8_lossy(c.str()?).into(); all.push((w, peers_of(c.u8()?))); }
            }
            // each word is there once for every letter it has
            if all.len() > 1 << 20 { all.sort_unstable(); all.dedup_by(|a, b| a.0 == b.0); }
        }
        all.sort_unstable();
        all.dedup_by(|a, b| a.0 == b.0);
        Ok(all)
    }

    /// Words that a mistyped one may stand for, the likeliest first, with how many groups have them.
    pub fn hints(&mut self, words: &[&str]) -> Result<Vec<Vec<(String, u32)>>> { Ok(self.near(words)?.into_iter().map(|v| v.into_iter().filter(|n| n.2 > 0).map(|n| (n.0, n.1)).collect()).collect()) }

    /// The same with the word itself, and with how many letters differ.
    pub fn near(&mut self, words: &[&str]) -> Result<Vec<Vec<crate::vary::Near>>> {
        let keys = |w: &str| -> Vec<u32> { if w.chars().count() < 4 { return vec![]; } text::deletes(w).iter().map(|d| crc(d.as_bytes())).chain([crc(w.as_bytes())]).collect() };
        let all: Vec<u32> = words.iter().flat_map(|w| keys(w)).collect();
        if all.is_empty() { return Ok(vec![vec![]; words.len()]); }
        let pages = self.pages(F::Hint, self.meta.hint_pages, true, &all)?;
        words.iter().map(|w| {
            let far = if w.chars().count() >= 8 { 2 } else { 1 };
            let mut best: HashMap<String, (usize, u32)> = HashMap::new();
            for k in keys(w) {
                for raw in &pages[&page_of(k, self.meta.hint_pages)] {
                    let mut c = Cur(raw);
                    while !c.0.is_empty() {
                        let (x, n) = (String::from_utf8_lossy(c.str()?).into_owned(), peers_of(c.u8()?));
                        let d = text::osa_str(w, &x, far);
                        if d <= far { best.insert(x, (d, n)); }
                    }
                }
            }
            let mut v: Vec<(String, (usize, u32))> = best.into_iter().collect();
            v.sort_by(|a, b| (a.1 .0, std::cmp::Reverse(a.1 .1), &a.0).cmp(&(b.1 .0, std::cmp::Reverse(b.1 .1), &b.0)));
            Ok(v.into_iter().map(|(w, (d, n))| (w, n, d)).collect())
        }).collect()
    }

    pub fn groups(&mut self, gids: &[u32]) -> Result<Vec<Group>> {
        let got = self.read(&gids.iter().map(|g| (F::Rec, (g / SLOTS) as u64 * SECTOR as u64, SECTOR)).collect::<Vec<_>>())?;
        gids.iter().zip(got).map(|(g, b)| sector(&b)?.into_iter().nth((g % SLOTS) as usize).context("no such group")).collect()
    }
}
