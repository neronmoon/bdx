//! v1 .torrent files with BEP 19 web seeds: every index segment (and snapshot of the manifest) is also a torrent,
//! so it can be fetched from peers as well as from any HTTP mirror listed in url-list.
use sha1::Digest;
use std::io::Read;

fn bs(o: &mut Vec<u8>, s: &[u8]) { o.extend(format!("{}:", s.len()).bytes()); o.extend_from_slice(s); }

/// Torrent of the files `names` in `dir` (multi-file, the torrent named `name`; single-file when `single`).
/// Returns the .torrent bytes and the infohash.
pub fn make(dir: &str, name: &str, names: &[String], plen: usize, webseeds: &[String], single: bool) -> std::io::Result<(Vec<u8>, [u8; 20])> {
    let mut pieces = vec![];
    let mut cur: Vec<u8> = Vec::with_capacity(plen);
    let mut lens = vec![];
    let mut buf = vec![0u8; 1 << 20];
    for n in names {
        let mut f = std::fs::File::open(format!("{dir}/{n}"))?;
        let mut len = 0u64;
        loop {
            let k = f.read(&mut buf)?;
            if k == 0 { break; }
            len += k as u64;
            let mut s = &buf[..k];
            while !s.is_empty() {
                let take = (plen - cur.len()).min(s.len());
                cur.extend_from_slice(&s[..take]);
                s = &s[take..];
                if cur.len() == plen { pieces.extend_from_slice(&sha1::Sha1::digest(&cur)); cur.clear(); }
            }
        }
        lens.push(len);
    }
    if !cur.is_empty() { pieces.extend_from_slice(&sha1::Sha1::digest(&cur)); }
    let mut info = b"d".to_vec();
    if single {
        info.extend(format!("6:lengthi{}e", lens[0]).bytes());
    } else {
        info.extend_from_slice(b"5:filesl");
        for (n, l) in names.iter().zip(&lens) {
            info.extend(format!("d6:lengthi{l}e4:pathl").bytes());
            for p in n.split('/') { bs(&mut info, p.as_bytes()); }
            info.extend_from_slice(b"ee");
        }
        info.push(b'e');
    }
    info.extend_from_slice(b"4:name");
    bs(&mut info, name.as_bytes());
    info.extend(format!("12:piece lengthi{plen}e6:pieces").bytes());
    bs(&mut info, &pieces);
    info.push(b'e');
    let ih: [u8; 20] = sha1::Sha1::digest(&info).into();
    let mut t = b"d4:info".to_vec();
    t.extend_from_slice(&info);
    t.extend_from_slice(b"8:url-listl");
    for w in webseeds { bs(&mut t, w.as_bytes()); }
    t.extend_from_slice(b"ee");
    Ok((t, ih))
}
