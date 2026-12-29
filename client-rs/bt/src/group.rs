//! One file shared by several torrents (the same bytes in different swarms: a season pack and a single episode,
//! two packs, a renamed copy). Every member writes the blocks it gets into one group file, in file coordinates;
//! readers read from it. A member's bytes are served only once they matched bytes of a proven member somewhere
//! (the primary, the version the user picked, is proven from the start; two members that agree prove each other);
//! a member that disagrees twice is dropped. Members split the work: a range one proven member requested is
//! left to it for a while (late urgent blocks excepted), and ranges another member filled are copied into a
//! member's own torrent (and checked by its own piece hashes) instead of being downloaded again.

use crate::torrent::{Reader, Torrent};
use std::collections::BTreeMap;
use std::os::unix::fs::FileExt;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// How long a requested range is left to its member before others may take it (the urgent window is never left).
const CLAIM: Duration = Duration::from_secs(12);
/// Agreeing bytes needed to prove a member.
const PROOF: u64 = 4096;

pub struct Member {
    pub t: Arc<Torrent>,
    pub fi: usize,
    pub proven: bool,
    pub bad: bool,
    strikes: u32,
    pub got: u64,
}

struct GSt {
    members: Vec<Member>,
    /// filled ranges: start -> (end, member); non-overlapping
    filled: BTreeMap<u64, (u64, usize)>,
    /// requested ranges: start -> (end, member, when)
    claims: BTreeMap<u64, (u64, usize, Instant)>,
}

pub struct Group {
    pub size: u64,
    file: std::fs::File,
    st: Mutex<GSt>,
    pub data: Notify,
}

/// What a member should do with a range.
#[derive(PartialEq, Debug)]
pub enum Cover { Free, Claimed, Filled }

impl Group {
    /// The torrents that take part (those with other content are out).
    pub fn torrents(&self) -> Vec<Arc<Torrent>> { self.st.lock().unwrap().members.iter().filter(|m| !m.bad).map(|m| m.t.clone()).collect() }

    /// Takes the members back after a release.
    pub fn rejoin(self: &Arc<Self>) {
        let ms: Vec<(usize, Arc<Torrent>, usize)> = self.st.lock().unwrap().members.iter().enumerate().filter(|(_, m)| !m.bad).map(|(i, m)| (i, m.t.clone(), m.fi)).collect();
        for (i, t, fi) in ms { t.group_attach(fi, self.clone(), i); t.want_file(fi); }
    }

    /// Frees the disk space of the shared copy; the group is not used after that.
    pub fn wipe(&self) {
        self.st.lock().unwrap().filled.clear();
        let _ = self.file.set_len(0);
    }

    /// Drops what lies outside these ranges (sorted, apart from each other), and frees its disk space.
    pub fn trim(&self, keep: &[(u64, u64)]) {
        let mut st = self.st.lock().unwrap();
        let gone: Vec<(u64, u64)> = st.filled.iter().map(|(s, x)| (*s, x.0))
            .filter(|(s, z)| { let i = keep.partition_point(|k| k.1 <= *s); !keep.get(i).is_some_and(|k| k.0 < *z) }).collect();
        for (s, _) in &gone { st.filled.remove(s); }
        for (a, b) in crate::torrent::runs(gone) { crate::torrent::punch(&self.file, a, b); }
    }

    /// Every torrent's file in the group.
    pub fn files(&self) -> Vec<(Arc<Torrent>, usize)> { self.st.lock().unwrap().members.iter().map(|m| (m.t.clone(), m.fi)).collect() }

    pub fn new(dir: &Path, size: u64) -> std::io::Result<Arc<Group>> {
        std::fs::create_dir_all(dir)?;
        let file = std::fs::OpenOptions::new().read(true).write(true).create(true).truncate(false).open(dir.join("data"))?;
        Ok(Arc::new(Group { size, file, data: Notify::new(),
            st: Mutex::new(GSt { members: vec![], filled: BTreeMap::new(), claims: BTreeMap::new() }) }))
    }

    /// Adds a torrent's file (same size) as a member; the first one added is proven.
    pub fn add(self: &Arc<Self>, t: Arc<Torrent>, fi: usize) {
        let m = {
            let mut st = self.st.lock().unwrap();
            if st.members.iter().any(|x| Arc::ptr_eq(&x.t, &t) && x.fi == fi) { return; }
            let proven = st.members.is_empty();
            st.members.push(Member { t: t.clone(), fi, proven, bad: false, strikes: 0, got: 0 });
            st.members.len() - 1
        };
        t.group_attach(fi, self.clone(), m);
        t.want_file(fi);
    }

    /// (members, proven, bad, bytes each member filled)
    pub fn summary(&self) -> Vec<(String, bool, bool, u64)> {
        let st = self.st.lock().unwrap();
        st.members.iter().map(|m| (crate::hex(&m.t.ih)[..8].to_string(), m.proven, m.bad, m.got)).collect()
    }

    pub fn is_bad(&self, m: usize) -> bool { self.st.lock().unwrap().members.get(m).map_or(true, |x| x.bad) }

    /// Bytes from member m at file offset off (called by the member's torrent for every block it gets).
    pub fn fill(&self, m: usize, off: u64, data: &[u8]) {
        let end = off + data.len() as u64;
        let mut dropped = None;
        // test hook: BDX_GROUP_CORRUPT=<member> flips that member's bytes (a same-size file with other content)
        let flipped;
        let data = match std::env::var("BDX_GROUP_CORRUPT").ok().and_then(|x| x.parse::<usize>().ok()) {
            Some(c) if c == m => { flipped = data.iter().map(|x| x ^ 0x5a).collect::<Vec<u8>>(); &flipped[..] }
            _ => data,
        };
        {
            let mut st = self.st.lock().unwrap();
            if st.members.get(m).map_or(true, |x| x.bad) || end > self.size { return; }
            // overlaps with what others filled: compare (proof or disproof), then fill only the gaps
            let over: Vec<(u64, u64, usize)> = st.filled.range(..end).rev()
                .take_while(|(_, (e, _))| *e > off.saturating_sub(16 << 20))
                .filter(|(s, (e, _))| **s < end && *e > off).map(|(s, (e, k))| (*s, *e, *k)).collect();
            let mut gaps = vec![(off, end)];
            for &(s, e, k) in &over {
                let (a, b) = (s.max(off), e.min(end));
                if k != m && b > a {
                    let mut have = vec![0u8; (b - a) as usize];
                    if self.file.read_exact_at(&mut have, a).is_ok() {
                        let same = have == data[(a - off) as usize..(b - off) as usize];
                        let (pk, pm) = (st.members[k].proven, st.members[m].proven);
                        if same && b - a >= PROOF.min(data.len() as u64) {
                            if !pm || !pk {
                                st.members[m].proven = true;
                                st.members[k].proven = true;
                                if std::env::var_os("BDX_DEBUG").is_some() { eprintln!("group: members {k} and {m} agree at {:.1} MB", a as f64 / 1048576.0); }
                            }
                        } else if !same {
                            // the unproven side is the suspect
                            let who = if pk && !pm { m } else if pm && !pk { k } else { m };
                            st.members[who].strikes += 1;
                            if std::env::var_os("BDX_DEBUG").is_some() { eprintln!("group: member {who} disagrees at {:.1} MB", a as f64 / 1048576.0); }
                            if st.members[who].strikes >= 2 && who != 0 && !st.members[who].bad {
                                st.members[who].bad = true;
                                dropped = Some((st.members[who].t.clone(), st.members[who].fi));
                            }
                        }
                    }
                }
                gaps = gaps.into_iter().flat_map(|(ga, gb)| {
                    let mut v = vec![];
                    if ga < s.min(gb) { v.push((ga, s.min(gb))); }
                    if gb > e.max(ga) { v.push((e.max(ga), gb)); }
                    v
                }).collect();
            }
            for (a, b) in gaps {
                if b <= a { continue; }
                if self.file.write_all_at(&data[(a - off) as usize..(b - off) as usize], a).is_err() { continue; }
                st.filled.insert(a, (b, m));
                st.members[m].got += b - a;
            }
            // filled ranges need no claim
            let cl: Vec<u64> = st.claims.range(off.saturating_sub(1 << 20)..end).filter(|(s, (e, _, _))| **s < end && *e > off).map(|(s, _)| *s).collect();
            for s in cl { st.claims.remove(&s); }
        }
        // outside the group lock: torrents take it under theirs
        if let Some((t, fi)) = dropped { t.group_detach(fi); }
        self.data.notify_waiters();
    }

    fn filled_by_proven(st: &GSt, a: u64, b: u64) -> bool {
        let mut pos = a;
        while pos < b {
            match st.filled.range(..=pos).next_back() {
                Some((s, (e, k))) if *s <= pos && *e > pos && st.members[*k].proven => pos = *e,
                _ => return false,
            }
        }
        true
    }

    /// For member m and file range [a, b): filled already (copy it), claimed by another proven member (skip), or free.
    pub fn cover(&self, m: usize, a: u64, b: u64, urgent: bool) -> Cover {
        let st = self.st.lock().unwrap();
        match st.members.get(m) {
            None => return Cover::Free,
            Some(x) if x.bad => return Cover::Free,
            // unproven: download anything, bytes already here first, so they can be compared
            Some(x) if !x.proven => return Cover::Free,
            _ => {}
        }
        if Self::filled_by_proven(&st, a, b) { return Cover::Filled; }
        // the urgent window just after a reader is raced by every swarm (a claim there would wait for the slowest)
        if urgent { return Cover::Free; }
        let now = Instant::now();
        let ttl = CLAIM;
        let claimed = st.claims.range(a.saturating_sub(64 << 10)..b)
            .any(|(s, (e, k, t))| *s < b && *e > a && *k != m && st.members[*k].proven && !st.members[*k].bad && now.duration_since(*t) < ttl);
        if claimed { Cover::Claimed } else { Cover::Free }
    }

    pub fn claim(&self, m: usize, a: u64, b: u64) {
        let mut st = self.st.lock().unwrap();
        st.claims.insert(a, (b, m, Instant::now()));
        if st.claims.len() > 200_000 {
            let old = Instant::now() - CLAIM;
            st.claims.retain(|_, (_, _, t)| *t > old);
        }
    }

    /// Copies a proven-filled range out (for a member's own cache).
    pub fn copy(&self, a: u64, buf: &mut [u8]) -> bool {
        let ok = { let st = self.st.lock().unwrap(); Self::filled_by_proven(&st, a, a + buf.len() as u64) };
        ok && self.file.read_exact_at(buf, a).is_ok()
    }

    /// Proven bytes readable at pos: the length of the run of proven fills from pos.
    fn ready(&self, pos: u64, max: u64) -> u64 {
        let st = self.st.lock().unwrap();
        let end = (pos + max).min(self.size);
        let mut p = pos;
        while p < end {
            match st.filled.range(..=p).next_back() {
                Some((s, (e, k))) if *s <= p && *e > p && st.members[*k].proven => p = *e,
                _ => break,
            }
        }
        p.min(end) - pos
    }

    /// A reader of the group for one stream: each stream has its own position in every member,
    /// as a player reads several places at once (the start and an index at the end).
    pub fn reader(self: &Arc<Self>) -> GroupReader { GroupReader { g: self.clone(), rs: Mutex::new(vec![]) } }
}

pub struct GroupReader {
    g: Arc<Group>,
    /// one reader per member (None: the member was dropped)
    rs: Mutex<Vec<Option<Arc<Reader>>>>,
}

impl GroupReader {
    /// Reads at a file offset; every member downloads around it. Bytes come from the group file, or from a
    /// proven member's own cache (data it had before the group existed).
    pub async fn read(&self, off: u64, buf: &mut [u8], limit: Duration) -> std::io::Result<usize> {
        let g = &self.g;
        if off >= g.size { return Ok(0); }
        // (no torrent lock under the group lock: torrents take the group lock under theirs)
        let members: Vec<(Arc<Torrent>, usize, bool, bool)> = {
            let st = g.st.lock().unwrap();
            st.members.iter().map(|m| (m.t.clone(), m.fi, m.proven && !m.bad, m.bad)).collect()
        };
        let readers: Vec<Arc<Reader>> = {
            let mut rs = self.rs.lock().unwrap();
            while rs.len() < members.len() { let (t, fi, _, _) = &members[rs.len()]; rs.push(Some(Arc::new(t.reader(*fi)))); }
            for (r, m) in rs.iter_mut().zip(&members) { if m.3 { *r = None; } }
            rs.iter().flatten().cloned().collect()
        };
        for r in &readers { r.touch(off); }
        let max = (buf.len() as u64).min(g.size - off);
        let end = Instant::now() + limit;
        loop {
            let n = g.data.notified();
            tokio::pin!(n);
            n.as_mut().enable();
            let r = g.ready(off, max);
            if r > 0 {
                g.file.read_exact_at(&mut buf[..r as usize], off)?;
                for r2 in &readers { r2.touch(off + r); }
                return Ok(r as usize);
            }
            for (t, fi, ok, _) in &members {
                if !ok { continue; }
                let got = t.read_cached(*fi, off, &mut buf[..max as usize]);
                if got > 0 { return Ok(got); }
            }
            let left = end.saturating_duration_since(Instant::now());
            if left.is_zero() { return Err(std::io::Error::other("timed out waiting for data")); }
            let _ = tokio::time::timeout(left.min(Duration::from_millis(250)), n).await;
        }
    }
}
