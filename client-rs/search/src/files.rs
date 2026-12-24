//! The same file in other torrents, and peers known for a torrent, from the index (segments that have them).
//!
//! Segments built since 2026-12-23 carry two extra tables:
//! - "size": file size -> every (torrent id, file index) of that size in the segment (files of at least 1 MiB);
//!   bucketed by h64(size as decimal), entries: str key, varint n, n x (varint tid, varint fi);
//! - "peers": peers.bin, peer_slots x 6 bytes per torrent id (IPv4 address + port, big endian; zeros = empty):
//!   peers that had the torrent when the crawler got its metadata, the one that answered first.
//! Same size is only a candidate: a stream group proves copies by their bytes before it serves them.

use crate::common::{h64, unpack_sizes};
use crate::http::{par_map, Counters, Req};
use crate::Index;
use anyhow::{anyhow, Result};
use std::collections::HashSet;
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};

/// A torrent that holds a file of the asked size, with peers the index knows for it.
#[derive(Clone, Debug)]
pub struct Copy {
    /// infohash, hex lowercase
    pub ih: String,
    pub fi: u32,
    pub peers: Vec<SocketAddr>,
}

fn varint(b: &[u8], i: &mut usize) -> Option<u64> {
    let (mut n, mut sh) = (0u64, 0);
    loop {
        let x = *b.get(*i)?;
        *i += 1;
        n |= ((x & 0x7f) as u64) << sh;
        if x < 0x80 { return Some(n); }
        sh += 7;
        if sh > 63 { return None; }
    }
}

/// (file, offset, length) of the bucket holding key in a bucket table of root.json.
fn bucket(t: &serde_json::Value, key: &str) -> Result<Option<(String, u64, u64)>> {
    let nb = t["B"].as_u64().ok_or_else(|| anyhow!("table without B"))? as usize;
    let sizes = unpack_sizes(t["sizes"].as_str().ok_or_else(|| anyhow!("table without sizes"))?, nb)?;
    let b = (h64(key) % nb as u64) as usize;
    if sizes[b] == 0 { return Ok(None); }
    let shards = t["shards"].as_array().ok_or_else(|| anyhow!("table without shards"))?;
    // the shard that starts at or before b; the offset is the sum of the sizes from its start
    let (mut start, mut name) = (0usize, "");
    for s in shards {
        let bi = s[0].as_u64().unwrap_or(0) as usize;
        if bi <= b && bi >= start { start = bi; name = s[1].as_str().unwrap_or(""); }
    }
    if name.is_empty() { return Ok(None); }
    let off: u64 = sizes[start..b].iter().sum();
    Ok(Some((name.to_string(), off, sizes[b])))
}

fn peers_of(b: &[u8]) -> Vec<SocketAddr> {
    b.chunks_exact(6).filter(|c| c.iter().any(|&x| x != 0)).map(|c| {
        SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::new(c[0], c[1], c[2], c[3]), u16::from_be_bytes([c[4], c[5]])))
    }).filter(|a| a.port() != 0).collect()
}

impl Index {
    /// Every torrent in the index with a file of exactly this size (at most cap), with its peers. Two rounds of
    /// parallel range reads over all segments: the size buckets, then infohashes and peers of the matches.
    pub fn same_size(&self, size: u64, cap: usize) -> Result<Vec<Copy>> {
        let key = size.to_string();
        let si: Vec<usize> = (0..self.cls.len()).filter(|&i| self.cls[i].root.get("size").is_some()).collect();
        let found = par_map(&si, si.len().max(1), |&i| {
            let c = &self.cls[i];
            let Some((f, o, l)) = bucket(&c.root["size"], &key)? else { return Ok(vec![]) };
            let b = c.rem.round(&[(f, o, Some(l))], &mut Counters::default())?.pop().unwrap_or_default();
            let mut out = vec![];
            let mut p = 0;
            while p < b.len() {
                let Some(kl) = varint(&b, &mut p) else { break };
                let k = b.get(p..p + kl as usize).unwrap_or_default();
                p += kl as usize;
                let Some(n) = varint(&b, &mut p) else { break };
                let hit = k == key.as_bytes();
                for _ in 0..n {
                    let (Some(t), Some(fi)) = (varint(&b, &mut p), varint(&b, &mut p)) else { break };
                    if hit { out.push((i, t, fi as u32)); }
                }
            }
            Ok(out)
        })?;
        let mut hits: Vec<(usize, u64, u32)> = found.into_iter().flatten().collect();
        hits.truncate(cap.max(1) * 2);
        // infohashes (tors.bin) and peers (peers.bin) of the matches, one round per segment
        let mut segs: Vec<usize> = hits.iter().map(|h| h.0).collect();
        segs.sort_unstable();
        segs.dedup();
        let got = par_map(&segs, segs.len().max(1), |&i| {
            let c = &self.cls[i];
            let tors = c.root["tors"].as_str().ok_or_else(|| anyhow!("root without tors"))?.to_string();
            let slots = c.root["peer_slots"].as_u64().unwrap_or(0);
            let pf = c.root["peers"].as_str().map(|s| s.to_string());
            let mine: Vec<&(usize, u64, u32)> = hits.iter().filter(|h| h.0 == i).collect();
            let mut reqs: Vec<Req> = mine.iter().map(|h| (tors.clone(), h.1 * 20, Some(20))).collect();
            if let Some(pf) = &pf { reqs.extend(mine.iter().map(|h| (pf.clone(), h.1 * slots * 6, Some(slots * 6)))); }
            let bs = c.rem.round(&reqs, &mut Counters::default())?;
            Ok(mine.iter().enumerate().map(|(j, h)| Copy {
                ih: bs[j].iter().map(|x| format!("{x:02x}")).collect(),
                fi: h.2,
                peers: if pf.is_some() { peers_of(&bs[mine.len() + j]) } else { vec![] },
            }).collect::<Vec<_>>())
        })?;
        // one entry per (torrent, file); torrents with known peers first
        let mut seen = HashSet::new();
        let mut out: Vec<Copy> = got.into_iter().flatten().filter(|c| seen.insert((c.ih.clone(), c.fi))).collect();
        out.sort_by_key(|c| c.peers.is_empty());
        out.truncate(cap);
        Ok(out)
    }
}
