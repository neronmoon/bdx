//! The same file in other torrents, and peers known for a torrent, from the index.
//! Same size is only a candidate: a stream group proves copies by their bytes before it serves them.

use crate::{hex, Index};
use anyhow::Result;
use bdx_cdn::How;
use bdx_index::search::{Query, Term};
use std::net::SocketAddr;

/// A torrent that holds a file of the asked size, with peers the index knows for it.
#[derive(Clone, Debug)]
pub struct Copy {
    /// infohash, hex lowercase
    pub ih: String,
    pub fi: u32,
    pub peers: Vec<SocketAddr>,
}

/// Torrents whose peers are looked up.
const PEERS_OF: usize = 16;

impl Index {
    /// Torrents in the index with a file of exactly this size (at most cap; the index has sizes from 1 MiB on), the most
    /// popular first, with peers of the first ones.
    pub fn same_size(&self, size: u64, cap: usize) -> Result<Vec<Copy>> {
        let cdn = self.cdn();
        let q = Query { terms: vec![Term { any: vec![format!("size:{size}")] }], ..Default::default() };
        let hits = cdn.find_as(&q, cap, &How { stop: crate::http::current(), ..Default::default() })?.hits;
        let peers: Vec<Vec<SocketAddr>> = std::thread::scope(|s| {
            let jobs: Vec<_> = hits.iter().take(PEERS_OF).map(|h| { let cdn = &cdn; s.spawn(move || cdn.addresses(&h.ih)) }).collect();
            jobs.into_iter().map(|j| j.join().ok().and_then(|r| r.ok()).unwrap_or_default().into_iter().map(SocketAddr::V4).collect()).collect()
        });
        let mut peers = peers.into_iter();
        Ok(hits.iter().flat_map(|h| {
            let p = peers.next().unwrap_or_default();
            h.files.iter().filter(|f| f.size == size).map(move |f| Copy { ih: hex(&h.ih), fi: f.no, peers: p.clone() })
        }).take(cap).collect())
    }

    /// Peers that had the torrent when the crawler found it.
    pub fn peers(&self, ih: &[u8; 20]) -> Result<Vec<SocketAddr>> { Ok(self.cdn().addresses(ih)?.into_iter().map(SocketAddr::V4).collect()) }
}
