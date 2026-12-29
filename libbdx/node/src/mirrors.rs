//! Copies of the index that others keep: how one hears of them, from neighbours, from a copy, or through the DHT.
use crate::release::{sign, verify};
use anyhow::{ensure, Context, Result};
use bdx_index::bencode::B;
use bdx_net::{Dht, Net};
use ed25519_dalek::SigningKey;
use rand::seq::SliceRandom;
use sha1::{Digest, Sha1};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// Under this hash those who keep a copy are announced in the DHT.
pub fn place() -> [u8; 20] { Sha1::digest("bdx1/mirrors").into() }

const MOST: usize = 50;
/// A copy that nobody has signed anew for so long is no longer there.
const OLD: i64 = 30 * 86400;

/// { k, sig, t, url }: whoever signs the copy says where it is.
#[derive(Clone, Debug)]
pub struct Mirror { pub url: String, pub key: [u8; 32], pub t: i64, pub doc: B }

/// An address in the open network. A stranger must not send us to the devices at home.
fn open(url: &str, local: bool) -> bool {
    if local && url.starts_with("http://127.0.0.1:") { return true; }
    let Some(r) = url.strip_prefix("https://") else { return false };
    let host = r.split('/').next().unwrap_or("");
    let name = host.rsplit_once(':').map_or(host, |h| h.0);
    url.len() <= 300 && url.bytes().all(|c| c.is_ascii_graphic() && !b"@?#\\\"<>".contains(&c)) && name.contains('.') && name.rsplit('.').next().is_some_and(|z| z.len() > 1 && z.bytes().all(|c| c.is_ascii_alphabetic()) && !matches!(z, "local" | "lan" | "home" | "internal" | "localhost"))
}

impl Mirror {
    pub fn make(url: &str, t: i64, key: &SigningKey, local: bool) -> Result<Mirror> {
        let mut b = B::dict([("k", B::str(key.verifying_key().as_bytes())), ("t", B::Int(t)), ("url", B::str(url.trim_end_matches('/')))]);
        sign("mirror", &mut b, key);
        Mirror::read(&b, t, local)
    }
    pub fn read(b: &B, now: i64, local: bool) -> Result<Mirror> {
        ensure!(matches!(b, B::Dict(d) if d.len() == 4), "a bad card of a copy");
        let key: [u8; 32] = b.get("k").and_then(|k| k.bytes()).context("no key")?.try_into()?;
        let (url, t) = (b.get("url").and_then(|u| u.text()).context("no url")?, b.get("t").and_then(|t| t.int()).context("no time")?);
        ensure!(open(url, local), "a bad address of a copy");
        ensure!(t > now - OLD && t < now + 86400, "an old card of a copy");
        verify("mirror", b, &key)?;
        Ok(Mirror { url: url.into(), key, t, doc: b.clone() })
    }
}

pub struct Mirrors { known: Mutex<HashMap<[u8; 32], Mirror>>, file: PathBuf, /// addresses on this computer are good too; only for tests
    local: bool, /// some copy is known, given or found
    pub on: Arc<AtomicBool>, stop: AtomicBool }

fn now() -> i64 { crate::social::now() as i64 }

impl Mirrors {
    pub fn start(net: &Arc<Net>, dht: Option<Arc<Dht>>, file: PathBuf, given: bool, every: Duration, local: bool) -> Arc<Mirrors> {
        let m = Arc::new(Mirrors { known: Default::default(), file, local, on: Arc::new(AtomicBool::new(given)), stop: Default::default() });
        if let Some(B::List(l)) = std::fs::read(&m.file).ok().and_then(|b| B::decode(&b).ok()) { m.learn(&l); }
        let (w, n) = (Arc::downgrade(&m), Arc::downgrade(net));
        tokio::spawn(async move { let mut round = 0u32; loop {
            tokio::time::sleep(if round < 5 { every / 10 } else { every }).await;
            let (Some(m), Some(n)) = (w.upgrade(), n.upgrade()) else { return };
            if m.stop.load(Relaxed) { return; }
            m.known.lock().unwrap().retain(|_, x| x.t > now() - OLD);
            let p = n.peers().choose(&mut rand::thread_rng()).cloned();
            if let Some(p) = p { if let Ok(r) = p.ask("mirrors", B::dict([]), Duration::from_secs(5)).await { m.learn(r.get("mirrors").and_then(|l| l.list()).unwrap_or(&[])); } }
            // nobody has told us of any
            if let (false, Some(d), true) = (m.on.load(Relaxed), &dht, round % 6 == 0) { for b in d.mirrors(place()).await { m.learn(&[b]); } }
            if let Some(d) = &dht { d.offer(m.docs()); }
            round += 1;
        } });
        m
    }

    pub fn learn(&self, l: &[B]) {
        let mut new = false;
        for b in l.iter().take(MOST) {
            let Ok(x) = Mirror::read(b, now(), self.local) else { continue };
            let mut k = self.known.lock().unwrap();
            if k.get(&x.key).is_some_and(|h| h.t >= x.t) { continue; }
            // no room: the one that was signed longest ago goes
            if k.len() >= MOST && !k.contains_key(&x.key) { let o = k.values().min_by_key(|m| m.t).unwrap().clone(); if o.t >= x.t { continue; } k.remove(&o.key); }
            k.insert(x.key, x);
            new = true;
        }
        if new { self.on.store(true, Relaxed); let t = self.file.with_extension("new"); if std::fs::write(&t, B::List(self.docs()).encode()).is_ok() { let _ = std::fs::rename(t, &self.file); } }
    }

    /// The freshest first.
    pub fn list(&self) -> Vec<Mirror> { let mut v: Vec<Mirror> = self.known.lock().unwrap().values().cloned().collect(); v.sort_by_key(|m| (std::cmp::Reverse(m.t), m.key)); v }
    pub fn docs(&self) -> Vec<B> { self.list().into_iter().map(|m| m.doc).collect() }
    pub fn stop(&self) { self.stop.store(true, Relaxed); }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn cards() {
        for (u, ok) in [("https://bdx.example.org/net", true), ("https://a.example:8443/x", true), ("http://a.example/x", false), ("https://192.168.1.1/x", false), ("https://router.lan/", false), ("https://localhost/x", false), ("https://[::1]/x", false), ("https://a.example@10.0.0.1/", false), ("http://127.0.0.1:80/x", false)] { assert_eq!(open(u, false), ok, "{u}"); }
        let k = SigningKey::from_bytes(&[3; 32]);
        let m = Mirror::make("https://a.example/net/", 10 * OLD, &k, false).unwrap();
        assert_eq!(m.url, "https://a.example/net");
        assert!(Mirror::read(&m.doc, 10 * OLD + OLD, false).is_err());
        let mut b = m.doc.clone();
        b.set("url", B::str("https://b.example/net"));
        assert!(Mirror::read(&b, 10 * OLD, false).is_err());
    }
}
