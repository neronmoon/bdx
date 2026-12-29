//! A session: one DHT node and the torrents in use, with a cache directory for metadata and data.

use crate::dht::Dht;
use crate::torrent::Torrent;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

/// A file of a torrent.
pub type Key = ([u8; 20], usize);

#[derive(Default)]
struct Windows { play: Vec<(Key, u64, u64)>, whole: Vec<Key> }

pub struct Session {
    pub dht: Arc<Dht>,
    pub cache: PathBuf,
    pub peer_id: [u8; 20],
    torrents: Mutex<HashMap<[u8; 20], Arc<Torrent>>>,
    port: u16,
    /// uTP socket shared by all torrents (outgoing uTP, holepunch)
    pub utp: Option<Arc<crate::utp::Utp>>,
    groups: Mutex<HashMap<([u8; 20], usize), Arc<crate::group::Group>>>,
    windows: Mutex<Windows>,
}

impl Session {
    pub async fn start(cache: PathBuf, port: u16) -> std::io::Result<Arc<Session>> {
        std::fs::create_dir_all(&cache)?;
        // group files only live while a session plays them: what they held is in the members' own caches
        let _ = std::fs::remove_dir_all(cache.join("groups"));
        let dht = Dht::start(port, Some(cache.join("dht_nodes.txt"))).await?;
        let mut peer_id = *b"-BX0001-000000000000";
        for b in peer_id[8..].iter_mut() { *b = b"0123456789abcdefghijklmnopqrstuvwxyz"[rand::random::<usize>() % 36]; }
        // the same port every run: peers remember where they saw us
        let pf = cache.join("port");
        let old: u16 = std::fs::read_to_string(&pf).ok().and_then(|s| s.trim().parse().ok()).unwrap_or(0);
        let utp = if std::env::var_os("BDX_NO_UTP").is_some() { None } else {
            match crate::utp::Utp::bind(old, false).await { Ok(u) => Some(u), Err(_) => crate::utp::Utp::bind(0, false).await.ok() }
        };
        if let Some(u) = &utp { if u.port() != old { let _ = std::fs::write(&pf, u.port().to_string()); } }
        let s = Arc::new(Session { dht, cache, peer_id, torrents: Mutex::new(HashMap::new()), port, utp, groups: Mutex::new(HashMap::new()), windows: Default::default() });
        let me = Arc::downgrade(&s);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                let Some(me) = me.upgrade() else { return };
                me.trim();
            }
        });
        s.listen();
        Ok(s)
    }

    /// Takes connections peers open to us (uTP, and TCP on the same port number) and answers to knocks.
    fn listen(self: &Arc<Self>) {
        let Some(u) = self.utp.clone() else { return };
        let (tx, mut rx) = tokio::sync::mpsc::channel(256);
        u.listen(tx);
        let me = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some((a, s)) = rx.recv().await {
                let Some(me) = me.upgrade() else { return };
                tokio::spawn(crate::peer::incoming(me, Box::new(s), a, crate::peer::Tr::Utp));
            }
        });
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        u.on_knock_reply(tx);
        let me = Arc::downgrade(self);
        tokio::spawn(async move {
            while let Some(a) = rx.recv().await {
                let Some(me) = me.upgrade() else { return };
                let ts: Vec<_> = me.torrents.lock().unwrap().values().cloned().collect();
                for t in ts { t.knock_reply(a); }
            }
        });
        let l = (|| {
            let s = tokio::net::TcpSocket::new_v4().ok()?;
            s.set_reuseaddr(true).ok()?;
            s.set_reuseport(true).ok()?;
            s.bind(([0, 0, 0, 0], u.port()).into()).ok()?;
            s.listen(128).ok()
        })();
        let Some(l) = l else { return };
        let me = Arc::downgrade(self);
        tokio::spawn(async move {
            loop {
                let Ok((s, a)) = l.accept().await else { tokio::time::sleep(std::time::Duration::from_millis(200)).await; continue };
                let Some(me) = me.upgrade() else { return };
                let _ = s.set_nodelay(true);
                tokio::spawn(crate::peer::incoming(me, Box::new(s), a, crate::peer::Tr::Tcp));
            }
        });
    }

    /// The files in `play` are kept only so many bytes behind and ahead of the place they are read at, in all torrents they
    /// come from. Those in `whole`
    /// are never cut, even when they turn out to be the same file.
    pub fn set_windows(&self, play: Vec<(Key, u64, u64)>, whole: Vec<Key>) {
        *self.windows.lock().unwrap() = Windows { play, whole };
        self.apply_windows();
    }

    /// The torrents that keep the file of a key: its group, or the torrent itself.
    fn copies(&self, k: &Key) -> (Option<Arc<crate::group::Group>>, Vec<(Arc<Torrent>, usize)>) {
        let g = self.groups.lock().unwrap().get(k).cloned();
        let v = match &g { Some(g) => g.files(), None => self.get(&k.0).map(|t| (t, k.1)).into_iter().collect() };
        (g, v)
    }

    /// Tells the torrents which of their files have a window; returns those to trim, with the shared copy at its keeper.
    pub(crate) fn apply_windows(&self) -> Vec<(Arc<Torrent>, usize, Option<Arc<crate::group::Group>>)> {
        let w = self.windows.lock().unwrap();
        let whole: HashSet<Key> = w.whole.iter().flat_map(|k| self.copies(k).1.into_iter().map(|(t, f)| (t.ih, f)).chain([*k])).collect();
        let mut cut = vec![];
        let mut files: HashMap<[u8; 20], HashMap<usize, (u64, u64)>> = HashMap::new();
        for (k, behind, ahead) in &w.play {
            let (g, v) = self.copies(k);
            for (i, (t, f)) in v.into_iter().enumerate() { if !whole.contains(&(t.ih, f)) { files.entry(t.ih).or_default().insert(f, (*behind, *ahead)); cut.push((t, f, g.clone().filter(|_| i == 0))); } }
        }
        let ts: Vec<Arc<Torrent>> = self.torrents.lock().unwrap().values().cloned().collect();
        let none = HashMap::new();
        for t in ts { t.set_windows(files.get(&t.ih).unwrap_or(&none)); }
        cut
    }

    fn trim(&self) { for (t, f, g) in self.apply_windows() { t.trim(f, g.as_deref()); } }

    /// Peers connected now, and bytes received and sent since the start, in all torrents.
    pub fn traffic(&self) -> (usize, u64, u64) {
        let ts: Vec<Arc<Torrent>> = self.torrents.lock().unwrap().values().cloned().collect();
        let (mut n, mut down) = (0, 0);
        for t in ts { n += t.st.lock().unwrap().conns.len(); down += t.downloaded(); }
        (n, down, crate::peer::STATS[17].load(std::sync::atomic::Ordering::Relaxed) << 10)
    }

    pub fn infohashes(&self) -> Vec<[u8; 20]> { self.torrents.lock().unwrap().keys().copied().collect() }

    /// The torrent of an infohash; added (and its peers searched for) on first use.
    pub fn torrent(&self, ih: [u8; 20]) -> Arc<Torrent> {
        let t = self.torrents.lock().unwrap().entry(ih)
            .or_insert_with(|| Torrent::new(ih, self.peer_id, &self.cache, self.dht.clone(), self.port, self.utp.clone()))
            .clone();
        t.peek.store(false, std::sync::atomic::Ordering::Relaxed);
        t.keep();
        t
    }

    /// The same for a caller that only wants the file list: with few connections, and not for long.
    pub fn peek(&self, ih: [u8; 20]) -> Arc<Torrent> {
        if let Some(t) = self.get(&ih) { return t; }
        let t = self.torrent(ih);
        t.peek.store(true, std::sync::atomic::Ordering::Relaxed);
        t
    }

    /// Stops the download of a file in all its swarms. What came is kept; opening the file again goes on from there.
    pub fn release(&self, ih: &[u8; 20], fi: usize) {
        let g = self.groups.lock().unwrap().get(&(*ih, fi)).cloned();
        if let Some(g) = &g { for (t, f) in g.files() { t.leave(f, Some(g)); } }
        if let Some(t) = self.get(ih) { t.leave(fi, None); }
    }

    /// Stops the download of a file and deletes what came of it: the shared copy, and all data of the torrents in `wipe`
    /// (those nothing else is downloaded from).
    pub fn forget(&self, ih: &[u8; 20], fi: usize, wipe: &[[u8; 20]]) {
        self.release(ih, fi);
        let g = self.groups.lock().unwrap().remove(&(*ih, fi));
        if let Some(g) = g { g.wipe(); }
        let _ = std::fs::remove_dir_all(self.cache.join("groups").join(format!("{}-{fi}", crate::hex(ih))));
        for h in wipe {
            match self.get(h) { Some(t) => t.wipe(), None => { let _ = std::fs::remove_dir_all(self.cache.join(crate::hex(h))); } }
        }
    }

    pub fn get(&self, ih: &[u8; 20]) -> Option<Arc<Torrent>> { self.torrents.lock().unwrap().get(ih).cloned() }

    /// The torrent that keeps the whole copy of a shared file, and the file's index in it.
    pub fn holder(&self, ih: &[u8; 20], fi: usize) -> Option<(Arc<Torrent>, usize)> {
        let g = self.groups.lock().unwrap().get(&(*ih, fi)).cloned()?;
        g.files().into_iter().next()
    }

    /// Connections in all swarms a file is taken from: those of `hashes` and those that joined.
    pub fn file_peers(&self, ih: &[u8; 20], fi: usize, hashes: &[[u8; 20]]) -> usize {
        let g = self.groups.lock().unwrap().get(&(*ih, fi)).cloned();
        let mut ts: HashMap<[u8; 20], Arc<Torrent>> = g.map_or(vec![], |g| g.torrents()).into_iter().map(|t| (t.ih, t)).collect();
        for h in hashes.iter().chain([ih]) { if let Some(t) = self.get(h) { ts.insert(*h, t); } }
        ts.values().map(|t| t.st.lock().unwrap().conns.len()).sum()
    }

    /// The group of a file named by `key` (the same file in other torrents), created with `t` as its first member: the
    /// one that keeps the copy. That is any of the torrents, not always the one in the key.
    pub fn group(&self, key: ([u8; 20], usize), t: &Arc<Torrent>, fi: usize, size: u64) -> std::io::Result<Arc<crate::group::Group>> {
        let mut gs = self.groups.lock().unwrap();
        if let Some(g) = gs.get(&key).cloned() { drop(gs); g.rejoin(); return Ok(g); }
        let g = crate::group::Group::new(&self.cache.join("groups").join(format!("{}-{}", crate::hex(&key.0), key.1)), size)?;
        gs.insert(key, g.clone());
        drop(gs);
        g.add(t.clone(), fi);
        Ok(g)
    }
}
