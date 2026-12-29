//! An index as an ordinary torrent (BEP 3), so that any client can keep it and share it; the copy is its web seed (BEP 19).
use crate::circle::Part;
use anyhow::{Context, Result};
use sha1::{Digest, Sha1};
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

const PIECE: u64 = 256 << 10;

/// The torrent of the files of a part, which are in dir; url: the address of the copy. The infohash depends on the files only.
pub fn make(dir: &Path, part: &Part, url: &str) -> Result<([u8; 20], Vec<u8>)> {
    use rayon::prelude::*;
    let mut at = 0;
    let files: Vec<(u64, &crate::circle::Piece)> = part.pieces.iter().map(|p| { let a = at; at += p.size; (a, p) }).collect();
    let hashes: Vec<[u8; 20]> = (0..at.div_ceil(PIECE)).into_par_iter().map(|i| {
        let (from, to) = (i * PIECE, ((i + 1) * PIECE).min(at));
        let mut b = Vec::with_capacity((to - from) as usize);
        for (a, p) in &files[files.partition_point(|(a, p)| a + p.size <= from)..] {
            if *a >= to { break; }
            let start = from.max(*a) - a;
            let mut f = std::fs::File::open(dir.join(&p.name))?;
            f.seek(SeekFrom::Start(start))?;
            let n = to.min(a + p.size) - a - start;
            anyhow::ensure!(f.take(n).read_to_end(&mut b)? as u64 == n, "{} is shorter than it was", p.name);
        }
        Ok(Sha1::digest(&b).into())
    }).collect::<Result<_>>()?;
    // by hand: it is short, and the order of keys is what makes the infohash
    let name = part.path.rsplit('/').next().context("no name")?;
    let mut info = b"d5:filesl".to_vec();
    for p in &part.pieces { info.extend(format!("d6:lengthi{}e4:pathl{}:{}ee", p.size, p.name.len(), p.name).bytes()); }
    info.extend(format!("e4:name{}:{name}12:piece lengthi{PIECE}e6:pieces{}:", name.len(), hashes.len() * 20).bytes());
    info.extend(hashes.concat());
    info.push(b'e');
    // a client adds the name and the path of a file
    let seed = format!("{}/{}", url.trim_end_matches('/'), &part.path[..part.path.len() - name.len()]);
    let mut out = b"d4:info".to_vec();
    out.extend(&info);
    out.extend(format!("8:url-listl{}:{seed}ee", seed.len()).bytes());
    Ok((Sha1::digest(&info).into(), out))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bencode::B;

    #[test]
    fn pieces_across_files() {
        let d = std::env::temp_dir().join(format!("bdx-torrent-{}", std::process::id()));
        std::fs::create_dir_all(&d).unwrap();
        let all: Vec<u8> = (0..700_001u32).map(|i| (i * 7 + i / 251) as u8).collect();
        let (mut pieces, mut at) = (vec![], 0);
        // one of them is empty, two end in the middle of a piece, one is on its border
        for (i, n) in [100_000, 0, 162_144, 300_000, 137_857].into_iter().enumerate() {
            let name = format!("{i}.bin");
            std::fs::write(d.join(&name), &all[at..at + n]).unwrap();
            pieces.push(crate::circle::Piece { name, size: n as u64, sha256: [0; 32] });
            at += n;
        }
        assert_eq!(at, all.len());
        let part = Part { path: "ix/abc".into(), meta: Default::default(), pieces, btih: None };
        let (ih, raw) = make(&d, &part, "https://a.example/net/").unwrap();
        let t = B::decode(&raw).unwrap();
        assert_eq!(t.encode(), raw);
        let info = t.get("info").unwrap();
        assert_eq!(ih, <[u8; 20]>::from(Sha1::digest(info.encode())));
        let want: Vec<u8> = all.chunks(PIECE as usize).flat_map(|c| <[u8; 20]>::from(Sha1::digest(c))).collect();
        assert_eq!(info.get("pieces").unwrap().bytes().unwrap(), want);
        assert_eq!(t.get("url-list").unwrap().list().unwrap()[0].text(), Some("https://a.example/net/ix/"));
        assert_eq!(make(&d, &part, "https://b.example").unwrap().0, ih);
        let _ = std::fs::remove_dir_all(&d);
    }
}
