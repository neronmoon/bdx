//! A session: one DHT node and the torrents in use, with a cache directory for metadata and data.

use crate::dht::Dht;
use crate::torrent::Torrent;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

pub struct Session {
    pub dht: Arc<Dht>,
    pub cache: PathBuf,
    pub peer_id: [u8; 20],
    torrents: Mutex<HashMap<[u8; 20], Arc<Torrent>>>,
    port: u16,
    /// uTP socket shared by all torrents (outgoing uTP, holepunch)
    pub utp: Option<Arc<crate::utp::Utp>>,
    groups: Mutex<HashMap<([u8; 20], usize), Arc<crate::group::Group>>>,
}

impl Session {
    pub async fn start(cache: PathBuf, port: u16) -> std::io::Result<Arc<Session>> {
        std::fs::create_dir_all(&cache)?;
        // group files only live while a session plays them: what they held is in the members' own caches
        let _ = std::fs::remove_dir_all(cache.join("groups"));
        let dht = Dht::start(port, Some(cache.join("dht_nodes.txt"))).await?;
        let mut peer_id = *b"-BX0001-000000000000";
        for b in peer_id[8..].iter_mut() { *b = b"0123456789abcdefghijklmnopqrstuvwxyz"[rand::random::<usize>() % 36]; }
        let utp = if std::env::var_os("BDX_NO_UTP").is_some() { None } else { crate::utp::Utp::bind(0, false).await.ok() };
        Ok(Arc::new(Session { dht, cache, peer_id, torrents: Mutex::new(HashMap::new()), port, utp, groups: Mutex::new(HashMap::new()) }))
    }

    /// The torrent of an infohash; added (and its peers searched for) on first use.
    pub fn torrent(&self, ih: [u8; 20]) -> Arc<Torrent> {
        self.torrents.lock().unwrap().entry(ih)
            .or_insert_with(|| Torrent::new(ih, self.peer_id, &self.cache, self.dht.clone(), self.port, self.utp.clone()))
            .clone()
    }

    pub fn get(&self, ih: &[u8; 20]) -> Option<Arc<Torrent>> { self.torrents.lock().unwrap().get(ih).cloned() }

    /// The group of a primary torrent's file (the same file in other torrents), created with the primary as its first member.
    pub fn group(&self, t: &Arc<Torrent>, fi: usize, size: u64) -> std::io::Result<Arc<crate::group::Group>> {
        let mut gs = self.groups.lock().unwrap();
        if let Some(g) = gs.get(&(t.ih, fi)) { return Ok(g.clone()); }
        let g = crate::group::Group::new(&self.cache.join("groups").join(format!("{}-{fi}", crate::hex(&t.ih))), size)?;
        gs.insert((t.ih, fi), g.clone());
        drop(gs);
        g.add(t.clone(), fi);
        Ok(g)
    }
}
