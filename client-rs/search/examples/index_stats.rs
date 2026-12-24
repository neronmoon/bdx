//! index_stats [out.json]: statistics of the live index (torrents, files, same-size groups, peers) as JSON.
//! Reads every segment's tors.bin, peers.bin and size table (whole files, ~30 MB per 250k torrents) and reports:
//! torrents (unique by infohash), files, files of >= 1 MiB, and copies by size — a file size seen in two or more
//! different torrents. Same size is a candidate for gluing swarms (the client proves copies by bytes); below
//! 50 MiB unrelated files share sizes too often, so the glue numbers count files of >= 50 MiB.
//! The size table keeps at most 256 (torrent, file) per size per segment, so the biggest groups are undercounted.
use bdx_search::common::unpack_sizes;
use bdx_search::http::{agent, par_map, Remote};
use serde_json::{json, Value};
use std::collections::HashMap;

const BIG: u64 = 50 << 20;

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

/// Whole file in 8 MB ranges (the agent has a 30 s global timeout).
fn whole(rem: &Remote, name: &str, len: u64) -> anyhow::Result<Vec<u8>> {
    let mut out = Vec::with_capacity(len as usize);
    let mut o = 0;
    while o < len {
        let l = (len - o).min(8 << 20);
        out.extend(rem.get(name, o, Some(l))?);
        o += l;
    }
    Ok(out)
}

struct Seg { id: String, t1: u64, ntor: usize, ihs: Vec<[u8; 20]>, peered: Vec<bool>, has_peers: bool, sizes: Vec<(u64, u32)> }

fn main() -> anyhow::Result<()> {
    let out = std::env::args().nth(1);
    let base = std::env::var("BDX_BASE").unwrap_or_else(|_| bdx_search::BASE.to_string());
    let ag = agent();
    let t = std::time::Instant::now();
    let mf: Value = serde_json::from_slice(&Remote::new(ag.clone(), &base, 1)?.get(&format!("manifest.json?{}", std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs()), 0, None)?)?;
    let ids: Vec<(String, u64)> = mf["segments"].as_array().unwrap().iter().map(|s| (s["id"].as_str().unwrap().to_string(), s["t1"].as_u64().unwrap_or(0))).collect();
    let segs: Vec<Seg> = par_map(&ids, 6, |(id, t1)| {
        let rem = Remote::new(ag.clone(), &format!("{base}/{id}"), 4)?;
        let root: Value = serde_json::from_slice(&rem.get("root.json", 0, None)?)?;
        let ntor = root["ntorrents"].as_u64().unwrap_or(0) as usize;
        let tb = whole(&rem, root["tors"].as_str().unwrap_or("tors.bin"), ntor as u64 * 20)?;
        let ihs: Vec<[u8; 20]> = tb.chunks_exact(20).map(|c| c.try_into().unwrap()).collect();
        let (mut peered, mut has_peers) = (vec![false; ntor], false);
        if let Some(pf) = root["peers"].as_str() {
            let sl = root["peer_slots"].as_u64().unwrap_or(8) as usize * 6;
            let pb = whole(&rem, pf, (ntor * sl) as u64)?;
            for (i, c) in pb.chunks_exact(sl).enumerate() { peered[i] = c[..6].iter().any(|&x| x != 0); }
            has_peers = true;
        }
        let mut sizes = vec![];
        if let Some(st) = root.get("size") {
            let nb = st["B"].as_u64().unwrap_or(0) as usize;
            let bs = unpack_sizes(st["sizes"].as_str().unwrap_or(""), nb)?;
            let shards = st["shards"].as_array().cloned().unwrap_or_default();
            for (k, s) in shards.iter().enumerate() {
                let a = s[0].as_u64().unwrap_or(0) as usize;
                let b = shards.get(k + 1).and_then(|x| x[0].as_u64()).map_or(nb, |x| x as usize);
                let len: u64 = bs[a..b].iter().sum();
                let buf = whole(&rem, s[1].as_str().unwrap_or(""), len)?;
                let mut p = 0;
                while p < buf.len() {
                    let Some(kl) = varint(&buf, &mut p) else { break };
                    let key = std::str::from_utf8(buf.get(p..p + kl as usize).unwrap_or_default()).unwrap_or("0").parse::<u64>().unwrap_or(0);
                    p += kl as usize;
                    let Some(n) = varint(&buf, &mut p) else { break };
                    for _ in 0..n {
                        let (Some(tid), Some(_fi)) = (varint(&buf, &mut p), varint(&buf, &mut p)) else { break };
                        sizes.push((key, tid as u32));
                    }
                }
            }
        }
        eprintln!("{id}: {ntor} torrents, {} sized files", sizes.len());
        Ok(Seg { id: id.clone(), t1: *t1, ntor, ihs, peered, has_peers, sizes })
    })?;
    // unique torrents by infohash
    let mut gid: HashMap<[u8; 20], u32> = HashMap::new();
    let mut seg_g: Vec<Vec<u32>> = vec![];
    for s in &segs {
        seg_g.push(s.ihs.iter().map(|ih| { let n = gid.len() as u32; *gid.entry(*ih).or_insert(n) }).collect());
    }
    let ntor = gid.len();
    let mut peered = vec![false; ntor];
    let mut peer_known = vec![false; ntor];
    for (s, g) in segs.iter().zip(&seg_g) {
        for (i, &x) in g.iter().enumerate() { if s.has_peers { peer_known[x as usize] = true; if s.peered[i] { peered[x as usize] = true; } } }
    }
    let mut all: Vec<(u64, u32)> = segs.iter().zip(&seg_g).flat_map(|(s, g)| s.sizes.iter().filter_map(move |&(z, t)| g.get(t as usize).map(|&x| (z, x)))).collect();
    all.sort_unstable();
    all.dedup(); // one per (size, torrent)
    let files_1m = all.len();
    // groups: same size in >= 2 torrents
    let (mut groups, mut groups_big, mut files_in_groups, mut files_big, mut files_big_grouped) = (0u64, 0u64, 0u64, 0u64, 0u64);
    let mut hist = [0u64; 6]; // big groups by torrents: 2, 3-5, 6-10, 11-50, 51-255, 256+
    let mut glued = vec![false; ntor];
    let mut top: Vec<(usize, u64)> = vec![];
    let mut i = 0;
    while i < all.len() {
        let mut j = i;
        while j < all.len() && all[j].0 == all[i].0 { j += 1; }
        let n = j - i;
        let big = all[i].0 >= BIG;
        if big { files_big += n as u64; }
        if n >= 2 {
            groups += 1; files_in_groups += n as u64;
            if big {
                groups_big += 1; files_big_grouped += n as u64;
                hist[match n { 2 => 0, 3..=5 => 1, 6..=10 => 2, 11..=50 => 3, 51..=255 => 4, _ => 5 }] += 1;
                for k in i..j { glued[all[k].1 as usize] = true; }
                top.push((n, all[i].0));
            }
        }
        i = j;
    }
    top.sort_unstable_by(|a, b| b.cmp(a));
    top.truncate(15);
    let nglued = glued.iter().filter(|&&x| x).count();
    let ndocs: u64 = mf["ndocs"].as_u64().unwrap_or(0);
    let r = json!({
        "at": std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs(),
        "segments": segs.len(),
        "segments_detail": segs.iter().map(|s| json!({"id": s.id, "t1": s.t1, "ntorrents": s.ntor})).collect::<Vec<_>>(),
        "torrents_listed": segs.iter().map(|s| s.ntor).sum::<usize>(),
        "torrents": ntor,
        "files": ndocs,
        "files_1m": files_1m,
        "files_50m": files_big,
        "size_groups": groups, "files_in_size_groups": files_in_groups,
        "glue_groups": groups_big, "glue_files": files_big_grouped,
        "glue_torrents": nglued,
        "glue_hist": {"2": hist[0], "3-5": hist[1], "6-10": hist[2], "11-50": hist[3], "51-255": hist[4], "256+": hist[5]},
        "glue_top": top.iter().map(|(n, z)| json!({"size": z, "torrents": n})).collect::<Vec<_>>(),
        "peer_known_torrents": peer_known.iter().filter(|&&x| x).count(),
        "peered_torrents": peered.iter().filter(|&&x| x).count(),
        "secs": t.elapsed().as_secs_f64(),
    });
    let s = serde_json::to_string_pretty(&r)?;
    match out { Some(p) => std::fs::write(p, s)?, None => println!("{s}") }
    Ok(())
}
