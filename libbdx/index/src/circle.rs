//! circle.bin: what a copy of the index consists of, signed. The only file besides mirrors.bin that changes in place.
use crate::bencode::B;
use crate::records::Records;
use crate::search::Meta;
use anyhow::{bail, Context, Result};
use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::path::Path;

#[derive(Clone, Debug, PartialEq)]
pub struct Piece { pub name: String, pub size: u64, pub sha256: [u8; 32] }

/// One index: the large one, or a layer with what came later.
#[derive(Clone, Debug)]
pub struct Part { pub path: String, pub meta: Meta, pub pieces: Vec<Piece>, /// the infohash of the same files as a torrent, which lies at path.torrent
    pub btih: Option<[u8; 20]> }

#[derive(Clone, Debug)]
pub struct Circle { pub time: i64, pub key: [u8; 32], pub parts: Vec<Part>, pub records: Option<Records>, /// still in the parts, but removed since
    pub gone: HashSet<[u8; 20]> }

const META: [&str; 9] = ["dict", "files", "groups", "hint_pages", "rules", "sectors", "term_pages", "torrents", "v"];

/// A folder with an index as it goes to a copy: the path has the hash of all files, so nothing there ever changes.
pub fn part(dir: &Path) -> Result<Part> {
    use rayon::prelude::*;
    let v: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(dir.join("seg.json"))?)?;
    let meta = Meta::new(|k| v[k].as_u64())?;
    let mut names: Vec<String> = std::fs::read_dir(dir)?.map(|f| Ok(f?.file_name().to_string_lossy().into_owned())).collect::<Result<_>>()?;
    // keys.bin is what a node keeps for itself
    names.retain(|n| n.ends_with(".bin") && n != "keys.bin");
    names.sort();
    let pieces: Vec<Piece> = names.into_par_iter().map(|name| {
        let mut f = std::fs::File::open(dir.join(&name))?;
        let mut h = Sha256::new();
        let size = std::io::copy(&mut f, &mut h)?;
        Ok(Piece { name, size, sha256: h.finalize().into() })
    }).collect::<Result<_>>()?;
    let mut h = Sha256::new();
    for p in &pieces { h.update(&p.name); h.update(p.sha256); }
    let id: String = h.finalize()[..10].iter().map(|b| format!("{b:02x}")).collect();
    Ok(Part { path: format!("ix/{id}"), meta, pieces, btih: None })
}

impl Circle {
    pub fn sign(parts: Vec<Part>, records: Option<Records>, time: i64, key: &SigningKey) -> Vec<u8> { Circle::sign_without(parts, records, &[], time, key) }

    /// The same when some torrents of the parts are not to be shown any more.
    pub fn sign_without(parts: Vec<Part>, records: Option<Records>, gone: &[[u8; 20]], time: i64, key: &SigningKey) -> Vec<u8> {
        let list = parts.iter().map(|p| {
            let m = &p.meta;
            let vals = [m.dict as i64, m.files as i64, m.groups as i64, m.hint_pages as i64, m.rules as i64, m.sectors as i64, m.term_pages as i64, m.torrents as i64, 1];
            let mut d = B::dict([
                ("files", B::List(p.pieces.iter().map(|f| B::List(vec![B::str(&f.name), B::Int(f.size as i64), B::str(f.sha256)])).collect())),
                ("meta", B::Dict(META.iter().zip(vals).map(|(k, v)| (k.as_bytes().to_vec(), B::Int(v))).collect())),
                ("path", B::str(&p.path)),
            ]);
            if let Some(h) = p.btih { d.set("btih", B::str(h)); }
            d
        }).collect();
        let mut b = B::dict([("key", B::str(key.verifying_key().as_bytes())), ("parts", B::List(list)), ("t", B::Int(time)), ("v", B::Int(1))]);
        if let Some(r) = records { let mut d = B::dict([("heads", B::Bytes(r.heads.concat()))]); if !r.path.is_empty() { d.set("path", B::str(r.path)); } b.set("records", d); }
        if !gone.is_empty() { b.set("gone", B::Bytes(gone.concat())); }
        b.set("sig", B::str(key.sign(&b.encode()).to_bytes()));
        b.encode()
    }

    /// Checks the signature; whether to trust the key is up to the caller.
    pub fn read(raw: &[u8]) -> Result<Circle> {
        let mut b = B::decode(raw)?;
        let sig = b.remove("sig").context("no signature")?;
        let key: [u8; 32] = b.get("key").and_then(|k| k.bytes()).context("no key")?.try_into()?;
        VerifyingKey::from_bytes(&key)?.verify_strict(&b.encode(), &Signature::from_slice(sig.bytes().context("no signature")?)?)?;
        if b.get("v").and_then(|v| v.int()) != Some(1) { bail!("a copy of another version"); }
        let parts = b.get("parts").and_then(|p| p.list()).context("no parts")?.iter().map(|p| {
            let m = p.get("meta").context("no meta")?;
            let meta = Meta::new(|k| m.get(k).and_then(|v| v.int()).map(|v| v as u64))?;
            let pieces = p.get("files").and_then(|f| f.list()).context("no files")?.iter().map(|f| {
                let f = f.list().filter(|f| f.len() >= 3).context("a bad file")?;
                Ok(Piece { name: f[0].text().context("a bad name")?.into(), size: f[1].int().context("no size")? as u64, sha256: f[2].bytes().context("no hash")?.try_into()? })
            }).collect::<Result<_>>()?;
            Ok(Part { path: p.get("path").and_then(|p| p.text()).context("no path")?.into(), meta, pieces, btih: p.get("btih").and_then(|h| h.bytes()).and_then(|h| h.try_into().ok()) })
        }).collect::<Result<_>>()?;
        let records = b.get("records").map(|r| {
            let heads = r.get("heads").and_then(|h| h.bytes()).filter(|h| h.len() == 256 * 32).context("bad heads")?;
            Ok::<_, anyhow::Error>(Records { path: r.get("path").map_or(Some(""), |p| p.text()).context("a bad path")?.into(), heads: heads.chunks(32).map(|h| h.try_into().unwrap()).collect() })
        }).transpose()?;
        Ok(Circle { gone: b.get("gone").and_then(|g| g.bytes()).unwrap_or(&[]).chunks_exact(20).map(|g| g.try_into().unwrap()).collect(), records, time: b.get("t").and_then(|t| t.int()).context("no time")?, key, parts })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn signature() {
        let k = SigningKey::from_bytes(&[7; 32]);
        let meta = Meta { rules: crate::text::RULES, dict: crate::codec::dict_id(), torrents: 5, term_pages: 64, ..Default::default() };
        let raw = Circle::sign(vec![Part { path: "ix/a".into(), meta, pieces: vec![Piece { name: "rec.000.bin".into(), size: 9, sha256: [1; 32] }], btih: Some([5; 20]) }], Some(Records::new(vec![[3; 32]; 256])), 100, &k);
        let c = Circle::read(&raw).unwrap();
        assert_eq!((c.time, c.parts[0].meta.torrents, c.parts[0].pieces[0].size), (100, 5, 9));
        assert_eq!(c.parts[0].btih, Some([5; 20]));
        assert_eq!(c.records.unwrap().heads[255], [3; 32]);
        for i in (0..raw.len()).step_by(7) { let mut x = raw.clone(); x[i] ^= 1; assert!(Circle::read(&x).is_err(), "byte {i}"); }
    }
}
