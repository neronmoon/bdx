//! Releases and chats that a node keeps: a journal on the disk, and in memory what is needed to find things in it.
use crate::release::{verify, Msg, Release, Want};
use crate::store::{part_of, Ih};
use anyhow::{bail, ensure, Context, Result};
use bdx_index::bencode::B;
use bdx_index::codec::crc;
use bdx_net::Seg;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

/// Messages of one chat, and of one key in it.
const CHAT: usize = 256;
const ONE: usize = 16;
const HIDES: usize = 512;
const DAY: u64 = 86400;
pub const ABOUT_MAX: usize = 64 << 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Kind { Release, Msg, Del, Hide, /// the description of one torrent
    About }
const KINDS: [Kind; 5] = [Kind::Release, Kind::Msg, Kind::Del, Kind::Hide, Kind::About];
impl Kind {
    pub fn name(self) -> &'static str { match self { Kind::Release => "release", Kind::Msg => "msg", Kind::Del => "del", Kind::Hide => "hide", Kind::About => "about" } }
    pub fn read(s: &str) -> Option<Kind> { KINDS.into_iter().find(|k| k.name() == s) }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Put { New, Updated, Same, /// there is a newer one
    Old }

/// Any document, checked.
#[derive(Clone, Debug)]
pub enum Doc { Release(Release), Msg(Msg), Del { to: Ih, id: Ih, k: [u8; 32], doc: B }, Hide { to: Ih, id: Ih, k: [u8; 32], on: bool, v: i64, doc: B },
    /// d: what the torrent itself must say, in info.bdx.d
    About { ih: Ih, d: [u8; 32], doc: B } }

impl Doc {
    pub fn read(kind: Kind, doc: B) -> Result<Doc> {
        let id = |k: &str| -> Result<Ih> { Ok(doc.get(k).and_then(|i| i.bytes()).with_context(|| format!("no {k}"))?.try_into()?) };
        Ok(match kind {
            Kind::Release => Doc::Release(Release::read(doc)?),
            Kind::Msg => Doc::Msg(Msg::read(doc)?),
            Kind::About => {
                ensure!(matches!(&doc, B::Dict(d) if d.len() == 2), "a bad document");
                let t = doc.get("text").and_then(|t| t.text()).context("no text")?;
                ensure!(!t.trim().is_empty() && t.len() <= ABOUT_MAX && !bdx_index::banned::name(t), "a text that cannot be kept");
                Doc::About { ih: id("ih")?, d: Sha256::digest(t).into(), doc }
            }
            Kind::Del | Kind::Hide => {
                ensure!(matches!(&doc, B::Dict(d) if d.len() <= 6), "a bad document");
                let k: [u8; 32] = doc.get("k").and_then(|k| k.bytes()).context("no key")?.try_into()?;
                verify(kind.name(), &doc, &k)?;
                let (to, id) = (id("to")?, id("id")?);
                if kind == Kind::Del { Doc::Del { to, id, k, doc } } else { Doc::Hide { to, id, k, on: doc.get("on").and_then(|o| o.int()) == Some(1), v: doc.get("v").and_then(|v| v.int()).context("no v")?, doc } }
            }
        })
    }
    pub fn kind(&self) -> Kind { match self { Doc::Release(_) => Kind::Release, Doc::Msg(_) => Kind::Msg, Doc::Del { .. } => Kind::Del, Doc::Hide { .. } => Kind::Hide, Doc::About { .. } => Kind::About } }
    /// Decides who keeps it.
    pub fn part(&self) -> u16 { part_of(match self { Doc::Release(r) => &r.id, Doc::Msg(m) => &m.to, Doc::Del { to, .. } | Doc::Hide { to, .. } => to, Doc::About { ih, .. } => ih }) }
    pub fn b(&self) -> &B { match self { Doc::Release(r) => &r.doc, Doc::Msg(m) => &m.doc, Doc::Del { doc, .. } | Doc::Hide { doc, .. } | Doc::About { doc, .. } => doc } }
}

/// What a neighbour needs to see whether it has the same: kind, key, version, hash.
pub type Line = (Kind, Ih, i64, [u8; 8]);

/// A release without its text, which stays on the disk.
struct Card { k: [u8; 32], v: i64, sum: [u8; 8], items: Vec<Ih>, words: Vec<u32>, seen: u64, at: u64, len: u32 }

#[derive(Default)]
struct Chat { msgs: BTreeMap<Ih, (Msg, u64)>, dels: HashMap<Ih, B>, hides: HashMap<Ih, (i64, bool, B)>, read: u64 }

/// sure: the torrent itself was asked, and this is its text.
struct About { sum: [u8; 8], sure: bool, seen: u64, at: u64, len: u32 }

#[derive(Default)]
struct State { abouts: BTreeMap<Ih, About>, cards: BTreeMap<Ih, Card>, chats: BTreeMap<Ih, Chat>, /// no longer wanted here: a neighbour must not bring them back
    graves: HashMap<Ih, (u64, i64)>, end: u64, used: u64 }

pub struct Docs { path: PathBuf, state: Mutex<State>, log: Mutex<std::fs::File> }

fn line(kind: &str, seen: u64, doc: &B) -> Vec<u8> { let e = B::dict([("d", doc.clone()), ("k", B::str(kind)), ("t", B::Int(seen as i64))]).encode(); [&(e.len() as u32).to_le_bytes()[..], &crc(&e).to_le_bytes(), &e].concat() }

impl State {
    /// at: where its line is in the journal.
    fn put(&mut self, d: &Doc, seen: u64, at: u64, len: u32) -> Put {
        match d {
            Doc::Release(r) => {
                if self.graves.get(&r.id).is_some_and(|g| r.v <= g.1) { return Put::Old; }
                let new = match self.cards.get(&r.id) {
                    Some(c) if c.sum == r.sum => return Put::Same,
                    // two cards with one version: everyone keeps the same one of them
                    Some(c) if (r.v, std::cmp::Reverse(r.sum)) < (c.v, std::cmp::Reverse(c.sum)) => return Put::Old,
                    c => c.is_none(),
                };
                let words = r.words().iter().map(|w| crc(w.as_bytes())).collect();
                if let Some(o) = self.cards.insert(r.id, Card { k: r.k, v: r.v, sum: r.sum, items: r.items.clone(), words, seen, at, len }) { self.used -= o.len as u64; }
                self.used += len as u64;
                if new { Put::New } else { Put::Updated }
            }
            Doc::Msg(m) => {
                if self.graves.contains_key(&m.id) { return Put::Old; }
                let c = self.chats.entry(m.to).or_default();
                if c.read == 0 { c.read = seen; }
                if c.msgs.contains_key(&m.id) { return Put::Same; }
                if let Some(d) = c.dels.get(&m.id) { if d.get("k").and_then(|k| k.bytes()) == Some(&m.k) { return Put::Old; } c.dels.remove(&m.id); }
                c.msgs.insert(m.id, (m.clone(), seen));
                self.used += len as u64;
                // too many: the oldest leave, first of the one who wrote most
                let oldest = |c: &Chat, k: Option<[u8; 32]>| c.msgs.values().filter(|x| k.is_none_or(|k| x.0.k == k)).min_by_key(|x| (x.1, x.0.id)).map(|x| x.0.id);
                let over = if c.msgs.values().filter(|x| x.0.k == m.k).count() > ONE { oldest(c, Some(m.k)) } else if c.msgs.len() > CHAT { oldest(c, None) } else { None };
                if let Some(o) = over { c.msgs.remove(&o); self.graves.insert(o, (seen, 0)); }
                Put::New
            }
            Doc::About { ih, d, .. } => {
                let sum = d[..8].try_into().unwrap();
                match self.abouts.get(ih) { Some(a) if a.sum == sum => return Put::Same, Some(_) => return Put::Old, None => {} }
                self.abouts.insert(*ih, About { sum, sure: false, seen, at, len });
                self.used += len as u64;
                Put::New
            }
            Doc::Del { to, id, k, doc } => {
                let c = self.chats.entry(*to).or_default();
                if c.dels.contains_key(id) { return Put::Same; }
                // of someone else's message; of one that we have never seen it is kept, and looked at when the message comes
                if c.msgs.get(id).is_some_and(|m| m.0.k != *k) || c.dels.len() >= CHAT * 4 { return Put::Old; }
                c.msgs.remove(id);
                c.dels.insert(*id, doc.clone());
                self.used += len as u64;
                Put::New
            }
            Doc::Hide { to, id, on, v, doc, .. } => {
                let c = self.chats.entry(*to).or_default();
                match c.hides.get(id) { Some(h) if h.0 == *v => return Put::Same, Some(h) if h.0 > *v => return Put::Old, None if c.hides.len() >= HIDES => return Put::Old, _ => {} }
                c.hides.insert(*id, (*v, *on, doc.clone()));
                self.used += len as u64;
                Put::New
            }
        }
    }

    fn lines(&self, part: u16) -> Vec<Line> {
        let (mut a, mut b) = ([0; 20], [0xff; 20]);
        a[..2].copy_from_slice(&part.to_be_bytes());
        b[..2].copy_from_slice(&part.to_be_bytes());
        let mut v: Vec<Line> = self.cards.range(a..=b).map(|(id, c)| (Kind::Release, *id, c.v, c.sum)).collect();
        v.extend(self.abouts.range(a..=b).map(|(id, c)| (Kind::About, *id, 0, c.sum)));
        for (_, c) in self.chats.range(a..=b) {
            v.extend(c.msgs.keys().map(|i| (Kind::Msg, *i, 0, [0; 8])));
            v.extend(c.dels.keys().map(|i| (Kind::Del, *i, 0, [0; 8])));
            v.extend(c.hides.iter().map(|(i, h)| (Kind::Hide, *i, h.0, [0; 8])));
        }
        v.sort_unstable();
        v
    }
}

impl Docs {
    pub fn open(path: &Path) -> Result<Docs> {
        let raw = std::fs::read(path).unwrap_or_default();
        let (mut s, mut at) = (State::default(), 0);
        while let Some(h) = raw.get(at..at + 8) {
            let n = u32::from_le_bytes(h[..4].try_into()?) as usize;
            let Some(e) = raw.get(at + 8..at + 8 + n).filter(|e| crc(e).to_le_bytes() == h[4..]) else { break };
            let b = B::decode(e)?;
            let (t, d) = (b.get("t").and_then(|t| t.int()).unwrap_or(0) as u64, b.get("d").context("a broken journal")?);
            match b.get("k").and_then(|k| k.text()).unwrap_or("") {
                "gone" => { let id: Ih = d.get("id").and_then(|i| i.bytes()).context("no id")?.try_into()?; s.bury(&id, t); }
                "read" => { let id: Ih = d.bytes().context("no id")?.try_into()?; if let Some(c) = s.chats.get_mut(&id) { c.read = c.read.max(t); } }
                k => {
                    let d = Doc::read(Kind::read(k).context("an unknown kind")?, d.clone())?;
                    // a second text of one torrent was written because the first had turned out to be false
                    if let Doc::About { ih, .. } = &d { s.forget(ih); }
                    s.put(&d, t, at as u64, n as u32 + 8);
                }
            }
            at += 8 + n;
        }
        s.end = at as u64;
        let log = std::fs::OpenOptions::new().create(true).append(true).read(true).open(path)?;
        if at < raw.len() { crate::store::cut(path, at as u64)?; }
        Ok(Docs { path: path.into(), state: Mutex::new(s), log: Mutex::new(log) })
    }

    pub fn put(&self, d: &Doc, now: u64) -> Result<Put> {
        let l = line(d.kind().name(), now, d.b());
        let mut s = self.state.lock().unwrap();
        let at = s.end;
        let r = s.put(d, now, at, l.len() as u32);
        if matches!(r, Put::New | Put::Updated) { self.log.lock().unwrap().write_all(&l)?; s.end += l.len() as u64; }
        Ok(r)
    }

    pub fn about(&self, ih: &Ih) -> Result<Option<B>> { let s = self.state.lock().unwrap(); s.abouts.get(ih).map(|a| self.raw(a.at, a.len)).transpose() }
    pub fn abouts(&self) -> Vec<(Ih, u64)> { self.state.lock().unwrap().abouts.iter().map(|(i, a)| (*i, a.seen)).collect() }
    /// The torrent is gone, and its text with it.
    pub fn forget(&self, ih: &Ih) { self.state.lock().unwrap().forget(ih); }
    /// The torrent itself has been asked which text is its own: this one, or the one that we have.
    pub fn settle(&self, d: &Doc, true_: bool, now: u64) -> Result<Put> {
        let Doc::About { ih, .. } = d else { bail!("not a text") };
        if true_ && self.state.lock().unwrap().abouts.get(ih).is_some_and(|a| !a.sure) { let same = matches!(self.put(d, now)?, Put::Same); if !same { self.forget(ih); } }
        let r = if true_ { self.put(d, now)? } else { Put::Old };
        if let Some(a) = self.state.lock().unwrap().abouts.get_mut(ih) { a.sure = true; }
        Ok(r)
    }

    fn load(&self, at: u64, len: u32) -> Result<Release> { Release::read(self.raw(at, len)?) }
    fn raw(&self, at: u64, len: u32) -> Result<B> {
        let mut b = vec![0; len as usize];
        { let mut f = self.log.lock().unwrap(); f.seek(SeekFrom::Start(at))?; f.read_exact(&mut b)?; }
        Ok(B::decode(&b[8..])?.get("d").context("a broken journal")?.clone())
    }

    pub fn release(&self, id: &Ih) -> Result<Option<Release>> { let s = self.state.lock().unwrap(); s.cards.get(id).map(|c| self.load(c.at, c.len)).transpose() }
    pub fn author(&self, id: &Ih) -> Option<([u8; 32], Vec<Ih>)> { self.state.lock().unwrap().cards.get(id).map(|c| (c.k, c.items.clone())) }
    pub fn len(&self) -> (usize, usize) { let s = self.state.lock().unwrap(); (s.cards.len(), s.chats.values().map(|c| c.msgs.len()).sum()) }

    /// Cards that answer, the newest first; since: only those that came after.
    pub fn find(&self, w: &Want, parts: Seg, limit: usize, since: u64) -> Result<Vec<Release>> {
        let need: Vec<Vec<u32>> = w.terms.iter().map(|t| t.iter().map(|w| crc(bdx_index::text::key(w).as_bytes())).collect()).collect();
        let s = self.state.lock().unwrap();
        let mut v: Vec<&Card> = s.cards.iter().filter(|(id, c)| parts.has(part_of(id)) && c.seen >= since && w.key.is_none_or(|k| k == **id) && w.author.is_none_or(|a| a == c.k) && w.item.is_none_or(|i| c.items.contains(&i))
            && need.iter().all(|t| t.iter().any(|x| c.words.binary_search(x).is_ok() || c.words.contains(x)))).map(|x| x.1).collect();
        v.sort_by_key(|c| std::cmp::Reverse(c.seen));
        let mut out = vec![];
        // fields are looked at in the card itself; not without end
        for c in v.into_iter().take(5000) {
            if out.len() >= limit { break; }
            let r = self.load(c.at, c.len)?;
            if w.matches(&r, |x| c.words.contains(&crc(x.as_bytes()))) { out.push(r); }
        }
        Ok(out)
    }

    /// Messages and marks of a chat that came after a moment. Whoever reads a chat prolongs its life.
    pub fn chat(&self, to: &Ih, since: u64, now: u64) -> Result<Vec<(Kind, B)>> {
        let mut s = self.state.lock().unwrap();
        let Some(c) = s.chats.get_mut(to) else { return Ok(vec![]) };
        let v = c.msgs.values().filter(|m| m.1 >= since).map(|m| (Kind::Msg, m.0.doc.clone())).chain(c.hides.values().map(|h| (Kind::Hide, h.2.clone()))).collect();
        if now > c.read + DAY {
            c.read = now;
            let l = line("read", now, &B::str(to));
            self.log.lock().unwrap().write_all(&l)?;
            s.end += l.len() as u64;
        }
        Ok(v)
    }

    pub fn last_read(&self, to: &Ih) -> u64 { self.state.lock().unwrap().chats.get(to).map_or(0, |c| c.read) }

    /// Chats that nobody has read here for so long.
    pub fn unread(&self, before: u64) -> Vec<Ih> { self.state.lock().unwrap().chats.iter().filter(|(_, c)| c.read < before && !c.msgs.is_empty()).map(|c| *c.0).collect() }
    pub fn cards(&self) -> Vec<(Ih, Vec<Ih>)> { self.state.lock().unwrap().cards.iter().map(|(i, c)| (*i, c.items.clone())).collect() }

    /// A card or a whole chat leaves for good.
    pub fn remove(&self, id: &Ih, now: u64) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        s.bury(id, now);
        let l = line("gone", now, &B::dict([("id", B::str(id))]));
        s.end += l.len() as u64;
        Ok(self.log.lock().unwrap().write_all(&l)?)
    }

    pub fn lines(&self, part: u16) -> Vec<Line> { self.state.lock().unwrap().lines(part) }

    pub fn sums(&self, seg: Seg) -> Vec<[u8; 8]> {
        let s = self.state.lock().unwrap();
        (0..seg.len).map(|i| {
            let v = s.lines(seg.from.wrapping_add(i as u16));
            if v.is_empty() { return [0; 8]; }
            let mut h = Sha256::new();
            for l in v { h.update([l.0 as u8]); h.update(l.1); h.update(l.2.to_be_bytes()); h.update(l.3); }
            h.finalize()[..8].try_into().unwrap()
        }).collect()
    }

    /// Of what a neighbour has: what we need from it.
    pub fn lack(&self, part: u16, theirs: &[Line]) -> Vec<(Kind, Ih)> {
        let s = self.state.lock().unwrap();
        let ours: HashMap<(Kind, Ih), (i64, [u8; 8])> = s.lines(part).into_iter().map(|l| ((l.0, l.1), (l.2, l.3))).collect();
        let gone: HashSet<&Ih> = s.chats.iter().filter(|c| part_of(c.0) == part).flat_map(|c| c.1.dels.keys()).collect();
        theirs.iter().filter(|l| if l.0 == Kind::About && ours.contains_key(&(l.0, l.1)) { s.abouts.get(&l.1).is_some_and(|a| !a.sure && a.sum != l.3) } else { true }).filter(|l| match ours.get(&(l.0, l.1)) { Some(_) if l.0 == Kind::About => true, Some(o) => (l.2, std::cmp::Reverse(l.3)) > (o.0, std::cmp::Reverse(o.1)), None => !(l.0 == Kind::Msg && gone.contains(&l.1)) && s.graves.get(&l.1).is_none_or(|g| l.0 == Kind::Release && l.2 > g.1) }).map(|l| (l.0, l.1)).collect()
    }

    pub fn get(&self, part: u16, want: &[(Kind, Ih)]) -> Result<Vec<(Kind, B)>> {
        let mut out = vec![];
        let mut rel = vec![];
        {
            let s = self.state.lock().unwrap();
            let chats: Vec<&Chat> = s.chats.iter().filter(|c| part_of(c.0) == part).map(|c| c.1).collect();
            for (k, id) in want {
                match k {
                    Kind::Release => if let Some(c) = s.cards.get(id) { rel.push((c.at, c.len)); },
                    Kind::About => if let Some(a) = s.abouts.get(id) { out.push((*k, self.raw(a.at, a.len)?)); },
                    Kind::Msg => out.extend(chats.iter().find_map(|c| c.msgs.get(id)).map(|m| (*k, m.0.doc.clone()))),
                    Kind::Del => out.extend(chats.iter().find_map(|c| c.dels.get(id)).map(|m| (*k, m.clone()))),
                    Kind::Hide => out.extend(chats.iter().find_map(|c| c.hides.get(id)).map(|m| (*k, m.2.clone()))),
                }
            }
            for (at, len) in rel { out.push((Kind::Release, self.load(at, len)?.doc)); }
        }
        Ok(out)
    }

    /// Writes the journal anew without what was replaced, removed or is not of our segment any more.
    pub fn tidy(&self, seg: Seg, now: u64) -> Result<()> {
        let mut s = self.state.lock().unwrap();
        s.graves.retain(|_, g| g.0 + 90 * DAY > now);
        if s.end < 1 << 20 || s.end < 2 * s.used { return Ok(()); }
        let t = self.path.with_extension("new");
        let mut out = std::fs::File::create(&t)?;
        let mut n = State { graves: std::mem::take(&mut s.graves), ..Default::default() };
        let mut add = |n: &mut State, d: Doc, seen: u64| -> Result<()> { let l = line(d.kind().name(), seen, d.b()); let at = n.end; if matches!(n.put(&d, seen, at, l.len() as u32), Put::New | Put::Updated) { out.write_all(&l)?; n.end += l.len() as u64; } Ok(()) };
        for (id, c) in &s.cards { if seg.has(part_of(id)) { add(&mut n, Doc::Release(self.load(c.at, c.len)?), c.seen)?; } }
        for (id, a) in &s.abouts { if seg.has(part_of(id)) { add(&mut n, Doc::read(Kind::About, self.raw(a.at, a.len)?)?, a.seen)?; if let Some(x) = n.abouts.get_mut(id) { x.sure = a.sure; } } }
        let mut rest = vec![];
        for (to, c) in &s.chats {
            if !seg.has(part_of(to)) { continue; }
            for (m, seen) in c.msgs.values() { add(&mut n, Doc::Msg(m.clone()), *seen)?; }
            for h in c.hides.values() { add(&mut n, Doc::read(Kind::Hide, h.2.clone())?, 0)?; }
            for d in c.dels.values() { add(&mut n, Doc::read(Kind::Del, d.clone())?, 0)?; }
            n.chats.entry(*to).or_default().read = c.read;
            rest.push(line("read", c.read, &B::str(to)));
        }
        for l in rest { out.write_all(&l)?; n.end += l.len() as u64; }
        for id in n.graves.keys().copied().collect::<Vec<_>>() { let l = line("gone", now, &B::dict([("id", B::str(id))])); out.write_all(&l)?; n.end += l.len() as u64; }
        out.sync_all()?;
        std::fs::rename(&t, &self.path)?;
        *self.log.lock().unwrap() = std::fs::OpenOptions::new().append(true).read(true).open(&self.path)?;
        *s = n;
        Ok(())
    }
}

impl State {
    fn forget(&mut self, ih: &Ih) { if let Some(a) = self.abouts.remove(ih) { self.used -= a.len as u64; } }
    fn bury(&mut self, id: &Ih, now: u64) {
        let v = self.cards.remove(id).map_or(0, |c| { self.used -= c.len as u64; c.v });
        self.graves.insert(*id, (now, v));
        if let Some(c) = self.chats.remove(id) { for m in c.msgs.into_keys() { self.graves.insert(m, (now, 0)); } }
    }
}

/// How the lines go over the network.
pub fn put_lines(v: &[Line]) -> B { B::Bytes(v.iter().flat_map(|l| [&[l.0 as u8][..], &l.1, &l.2.to_be_bytes(), &l.3].concat()).collect()) }
pub fn read_lines(b: &[u8]) -> Result<Vec<Line>> {
    if b.len() % 37 != 0 { bail!("a broken list"); }
    // kinds of a later version are passed over
    b.chunks_exact(37).filter_map(|c| Some((kind_of(c[0])?, c))).map(|(k, c)| Ok((k, c[1..21].try_into()?, i64::from_be_bytes(c[21..29].try_into()?), c[29..].try_into()?))).collect()
}
pub fn put_keys(v: &[(Kind, Ih)]) -> B { B::Bytes(v.iter().flat_map(|l| [&[l.0 as u8][..], &l.1].concat()).collect()) }
pub fn read_keys(b: &[u8]) -> Result<Vec<(Kind, Ih)>> { if b.len() % 21 != 0 { bail!("a broken list"); } b.chunks_exact(21).filter_map(|c| Some((kind_of(c[0])?, c))).map(|(k, c)| Ok((k, c[1..].try_into()?))).collect() }
fn kind_of(n: u8) -> Option<Kind> { KINDS.get(n as usize).copied() }

#[cfg(test)]
mod tests {
    use super::*;
    use crate::release::{del, hide, tests::card};
    use ed25519_dalek::SigningKey;

    #[test]
    fn journal() {
        let p = std::env::temp_dir().join(format!("bdx-docs-{}", std::process::id()));
        let _ = std::fs::remove_file(&p);
        let d = Docs::open(&p).unwrap();
        let (a, b) = (SigningKey::from_bytes(&[1; 32]), SigningKey::from_bytes(&[2; 32]));
        let r = |v, t| card(&a, 1, v, t, 2);
        let (old, new) = (r(1, "Old name"), r(2, "New name"));
        assert_eq!(d.put(&Doc::Release(old.clone()), 10).unwrap(), Put::New);
        assert_eq!(d.put(&Doc::Release(new.clone()), 20).unwrap(), Put::Updated);
        assert_eq!(d.put(&Doc::Release(old.clone()), 30).unwrap(), Put::Old);
        assert_eq!(d.put(&Doc::Release(new.clone()), 30).unwrap(), Put::Same);
        let all = Seg { from: 0, len: 65536 };
        let m = Msg::make(&b, new.id, Some([0; 20]), 5, "hi").unwrap();
        let m2 = Msg::make(&b, new.id, Some([0; 20]), 6, "spam").unwrap();
        for x in [&m, &m2] { assert_eq!(d.put(&Doc::Msg(x.clone()), 40).unwrap(), Put::New); }
        // someone else cannot take it back
        assert_eq!(d.put(&Doc::read(Kind::Del, del(&a, new.id, m.id)).unwrap(), 50).unwrap(), Put::Old);
        assert_eq!(d.put(&Doc::read(Kind::Del, del(&b, new.id, m.id)).unwrap(), 50).unwrap(), Put::New);
        assert_eq!(d.put(&Doc::Msg(m.clone()), 60).unwrap(), Put::Old);
        assert_eq!(d.put(&Doc::read(Kind::Hide, hide(&a, new.id, m2.id, true, 1)).unwrap(), 60).unwrap(), Put::New);
        let sums = d.sums(all);
        drop(d);
        // half a line at the end
        std::fs::OpenOptions::new().append(true).open(&p).unwrap().write_all(&[1, 2, 3]).unwrap();
        let d = Docs::open(&p).unwrap();
        assert_eq!((d.len(), d.sums(all)), ((1, 1), sums));
        assert_eq!(d.find(&Want::text("new"), all, 10, 0).unwrap()[0].v, 2);
        assert!(d.find(&Want::text("old"), all, 10, 0).unwrap().is_empty() && d.find(&Want::text("new"), all, 10, 21).unwrap().is_empty());
        assert_eq!(d.chat(&new.id, 0, 70).unwrap().len(), 2);
        // what a neighbour lacks and what it must not get back
        let e = Docs::open(&p.with_extension("b")).unwrap();
        e.put(&Doc::Release(old), 1).unwrap();
        let part = part_of(&new.id);
        let want = e.lack(part, &read_lines(put_lines(&d.lines(part)).bytes().unwrap()).unwrap());
        for (k, b) in d.get(part, &want).unwrap() { e.put(&Doc::read(k, b).unwrap(), 5).unwrap(); }
        assert_eq!(e.release(&new.id).unwrap().unwrap().v, 2);
        assert!(d.lack(part, &e.lines(part)).is_empty());
        // one key writes too much
        for i in 0..20 { d.put(&Doc::Msg(Msg::make(&b, new.id, None, i, &format!("m{i}")).unwrap()), 100 + i as u64).unwrap(); }
        assert_eq!(d.len().1, ONE);
        d.remove(&new.id, 200).unwrap();
        assert_eq!(d.len(), (0, 0));
        assert_eq!(d.put(&Doc::Release(new.clone()), 300).unwrap(), Put::Old);
        drop(d);
        assert_eq!(Docs::open(&p).unwrap().len(), (0, 0));
        for x in [p.clone(), p.with_extension("b")] { let _ = std::fs::remove_file(x); }
    }
}
