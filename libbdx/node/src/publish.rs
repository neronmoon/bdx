//! A node that keeps the whole circle lays its index out as plain files, for a web server or a CDN.
//! Its layers are already in the form that readers of a copy expect, so only new layers are sent.
use crate::mirrors::{Mirror, Mirrors};
use crate::store::Store;
use anyhow::{ensure, Context, Result};
use bdx_cdn::s3::S3;
use bdx_index::bencode::B;
use bdx_index::circle::{self, Circle};
use ed25519_dalek::SigningKey;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone)]
pub enum Where { Folder(PathBuf), Store { url: String, id: String, secret: String, region: String } }

/// Without the secret: this may get into a log.
impl std::fmt::Debug for Where { fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { match self { Where::Folder(d) => write!(f, "{}", d.display()), Where::Store { url, .. } => write!(f, "{url}") } } }

#[derive(Clone, Debug)]
pub struct Publish { pub to: Where, /// how others reach it
    pub url: String, pub every: Duration, /// replaced files stay for those who still read by the old list
    pub keep: Duration }

const FOREVER: &str = "public, max-age=31536000, immutable";
const MINUTE: &str = "public, max-age=60";

enum Out { Folder(PathBuf), S3(S3) }

impl Out {
    async fn put(&self, name: &str, body: Vec<u8>, cache: &str) -> Result<()> {
        match self {
            Out::S3(s) => s.put(name, body, cache).await,
            Out::Folder(d) => {
                let p = d.join(name);
                tokio::fs::create_dir_all(p.parent().unwrap()).await?;
                // a reader sees the old file or the new one, never a part
                let t = p.with_extension("new");
                tokio::fs::write(&t, body).await?;
                Ok(tokio::fs::rename(t, p).await?)
            }
        }
    }
    async fn delete(&self, name: &str) -> Result<()> {
        match self { Out::S3(s) => s.delete(name).await, Out::Folder(d) => { let p = d.join(name); let _ = tokio::fs::remove_file(&p).await; let _ = tokio::fs::remove_dir(p.parent().unwrap()).await; Ok(()) } }
    }
}

/// What lies there: path of an index -> its files, and since when it is not needed (0: it is).
type Laid = HashMap<String, (Vec<String>, i64)>;

fn read(p: &Path) -> Laid {
    let Some(B::List(l)) = std::fs::read(p).ok().and_then(|b| B::decode(&b).ok()) else { return HashMap::new() };
    l.iter().filter_map(|x| { let x = x.list()?; Some((x.first()?.text()?.into(), (x.get(1)?.list()?.iter().filter_map(|f| f.text().map(String::from)).collect(), x.get(2)?.int()?))) }).collect()
}
fn write(p: &Path, l: &Laid) -> Result<()> {
    let b = B::List(l.iter().map(|(k, (f, t))| B::List(vec![B::str(k), B::List(f.iter().map(B::str).collect()), B::Int(*t)])).collect());
    let n = p.with_extension("new");
    std::fs::write(&n, b.encode())?;
    Ok(std::fs::rename(n, p)?)
}

pub struct Publisher { store: Arc<Store>, mirrors: Arc<Mirrors>, how: Publish, out: Out, key: SigningKey, file: PathBuf, local: bool, parts: tokio::sync::Mutex<HashMap<u32, circle::Part>> }

impl Publisher {
    pub fn new(store: Arc<Store>, mirrors: Arc<Mirrors>, how: Publish, key: SigningKey, file: PathBuf, local: bool) -> Result<Publisher> {
        let out = match &how.to { Where::Folder(d) => Out::Folder(d.clone()), Where::Store { url, id, secret, region } => Out::S3(S3::new(url, id, secret, region)?) };
        // told at the start, not after the first gigabytes
        Mirror::make(&how.url, crate::social::now() as i64, &key, local)?;
        Ok(Publisher { store, mirrors, how, out, key, file, local, parts: Default::default() })
    }

    /// Sends what is new. false: this node does not have the whole circle yet.
    pub async fn once(&self) -> Result<bool> {
        if self.store.ready().len != 65536 { return Ok(false); }
        let mut parts = self.parts.lock().await;
        let s = self.store.clone();
        tokio::task::spawn_blocking(move || s.compact(false)).await??;
        // layers of the store stay where they are until this is dropped
        let held = self.store.hold();
        ensure!(!held.layers.is_empty(), "nothing to publish");
        let t = crate::social::now() as i64;
        let mut laid = read(&self.file);
        let mut list = vec![];
        parts.retain(|id, _| held.layers.iter().any(|l| l.0 == *id));
        for (id, dir) in &held.layers {
            if !parts.contains_key(id) { let d = dir.clone(); parts.insert(*id, tokio::task::spawn_blocking(move || circle::part(&d)).await??); }
            let p = &parts[id];
            // a time there says that the upload was cut short, or that the files may be half removed
            if laid.get(&p.path).is_none_or(|x| x.1 != 0) {
                // written down first: what an upload that was cut short has left is removed some day too
                laid.insert(p.path.clone(), (p.pieces.iter().map(|x| x.name.clone()).collect(), t));
                write(&self.file, &laid)?;
                for x in &p.pieces { self.out.put(&format!("{}/{}", p.path, x.name), tokio::fs::read(dir.join(&x.name)).await?, FOREVER).await?; }
                laid.get_mut(&p.path).unwrap().1 = 0;
                write(&self.file, &laid)?;
            }
            list.push(p.clone());
        }
        let now: Vec<String> = list.iter().map(|p| p.path.clone()).collect();
        self.out.put("circle.bin", Circle::sign_without(list, None, &held.gone, t, &self.key), MINUTE).await.context("circle.bin")?;
        self.mirrors.learn(&[Mirror::make(&self.how.url, t, &self.key, self.local)?.doc]);
        self.out.put("mirrors.bin", B::List(self.mirrors.docs()).encode(), MINUTE).await?;
        for (p, x) in &mut laid { if x.1 == 0 && !now.contains(p) { x.1 = t; } }
        let old: Vec<String> = laid.iter().filter(|(_, x)| x.1 > 0 && t - x.1 >= self.how.keep.as_secs() as i64).map(|x| x.0.clone()).collect();
        for p in old { for f in &laid[&p].0 { self.out.delete(&format!("{p}/{f}")).await?; } laid.remove(&p); }
        write(&self.file, &laid)?;
        Ok(true)
    }
    pub fn every(&self) -> Duration { self.how.every }
}
