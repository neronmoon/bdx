//! A node that keeps the whole circle lays its index out as plain files, for a web server or a CDN.
//! Its layers are already in the form that readers of a copy expect, so only new layers are sent.
use crate::mirrors::{Mirror, Mirrors};
use crate::store::Store;
use anyhow::{ensure, Context, Result};
use bdx_cdn::s3::S3;
use bdx_index::bencode::B;
use bdx_index::circle::{self, Circle};
use bdx_index::records::{self, Records};
use bdx_index::torrent;
use bdx_net::way::Way;
use bdx_net::Seg;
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
    pub keep: Duration, /// also the records themselves, for new nodes: how long an area may lag behind (this doubles the size)
    pub records: Option<Duration> }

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

/// What lies there: path of an index -> its files (a torrent is a file itself), and since when it is not needed (0: it is).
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

/// An area of the records that lies there: its head, what it was made of, when.
type Areas = Vec<Option<([u8; 32], [u8; 32], i64)>>;

fn read_areas(p: &Path) -> Areas {
    let l = match std::fs::read(p).ok().and_then(|b| B::decode(&b).ok()) { Some(B::List(l)) if l.len() == 256 => l, _ => return vec![None; 256] };
    l.iter().map(|x| { let x = x.list()?; Some((x.first()?.bytes()?.try_into().ok()?, x.get(1)?.bytes()?.try_into().ok()?, x.get(2)?.int()?)) }).collect()
}
fn write_areas(p: &Path, a: &Areas) -> Result<()> {
    let n = p.with_extension("new");
    std::fs::write(&n, B::List(a.iter().map(|x| B::List(x.iter().flat_map(|x| [B::str(x.0), B::str(x.1), B::Int(x.2)]).collect())).collect()).encode())?;
    Ok(std::fs::rename(n, p)?)
}

pub struct Publisher { store: Arc<Store>, mirrors: Arc<Mirrors>, how: Publish, out: Out, key: SigningKey, file: PathBuf, local: bool, parts: tokio::sync::Mutex<HashMap<u32, (circle::Part, Vec<u8>)>> }

impl Publisher {
    pub fn new(store: Arc<Store>, mirrors: Arc<Mirrors>, how: Publish, key: SigningKey, file: PathBuf, local: bool, way: &Way) -> Result<Publisher> {
        let out = match &how.to { Where::Folder(d) => Out::Folder(d.clone()), Where::Store { url, id, secret, region } => Out::S3(S3::new(url, id, secret, region, way)?) };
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
            if !parts.contains_key(id) { let (d, u) = (dir.clone(), self.how.url.clone()); parts.insert(*id, tokio::task::spawn_blocking(move || -> Result<_> { let mut p = circle::part(&d)?; let (h, t) = torrent::make(&d, &p, &u)?; p.btih = Some(h); Ok((p, t)) }).await??); }
            let (p, tor) = &parts[id];
            // a time there says that the upload was cut short, or that the files may be half removed
            if laid.get(&p.path).is_none_or(|x| x.1 != 0) {
                self.begin(&mut laid, &p.path, p.pieces.iter().map(|x| x.name.clone()).collect(), t)?;
                for x in &p.pieces { self.out.put(&format!("{}/{}", p.path, x.name), tokio::fs::read(dir.join(&x.name)).await?, FOREVER).await?; }
                self.done(&mut laid, &p.path)?;
            }
            let name = format!("{}.torrent", p.path);
            if laid.get(&name).is_none_or(|x| x.1 != 0) {
                self.begin(&mut laid, &name, vec![], t)?;
                self.out.put(&name, tor.clone(), FOREVER).await?;
                self.done(&mut laid, &name)?;
            }
            list.push(p.clone());
        }
        let mut now: Vec<String> = list.iter().flat_map(|p| [p.path.clone(), format!("{}.torrent", p.path)]).collect();
        let file = self.file.with_extension("areas");
        let mut areas = if self.how.records.is_some() { read_areas(&file) } else { vec![None; 256] };
        let sign = |a: &Areas| {
            let heads: Vec<[u8; 32]> = a.iter().flatten().map(|a| a.0).collect();
            Circle::sign_without(list.clone(), (heads.len() == 256).then(|| Records { path: String::new(), heads }), &held.gone, t, &self.key)
        };
        // searches come first: the records may take hours
        self.out.put("circle.bin", sign(&areas), MINUTE).await.context("circle.bin")?;
        if let Some(lag) = self.how.records {
            if self.records(&mut areas, &mut laid, &file, lag, t).await? { self.out.put("circle.bin", sign(&areas), MINUTE).await.context("circle.bin")?; }
            now.extend(areas.iter().enumerate().filter_map(|(i, a)| Some(records::alone(i as u8, &a.as_ref()?.0))));
        }
        self.mirrors.learn(&[Mirror::make(&self.how.url, t, &self.key, self.local)?.doc]);
        self.out.put("mirrors.bin", B::List(self.mirrors.docs()).encode(), MINUTE).await?;
        for (p, x) in &mut laid { if x.1 == 0 && !now.contains(p) { x.1 = t; } }
        let old: Vec<String> = laid.iter().filter(|(_, x)| x.1 > 0 && t - x.1 >= self.how.keep.as_secs() as i64).map(|x| x.0.clone()).collect();
        for p in old { if p.ends_with(".torrent") { self.out.delete(&p).await?; } for f in &laid[&p].0 { self.out.delete(&format!("{p}/{f}")).await?; } laid.remove(&p); }
        write(&self.file, &laid)?;
        Ok(true)
    }
    pub fn every(&self) -> Duration { self.how.every }

    /// Written down first: what an upload that was cut short has left is removed some day too.
    fn begin(&self, laid: &mut Laid, path: &str, files: Vec<String>, t: i64) -> Result<()> { laid.insert(path.into(), (files, t)); write(&self.file, laid) }
    fn done(&self, laid: &mut Laid, path: &str) -> Result<()> { laid.get_mut(path).unwrap().1 = 0; write(&self.file, laid) }

    /// Areas that have changed and whose time has come, the oldest first; what does not fit into half of the time between two
    /// passes waits for the next one. true: something was replaced.
    async fn records(&self, areas: &mut Areas, laid: &mut Laid, file: &Path, lag: Duration, t: i64) -> Result<bool> {
        let start = std::time::Instant::now();
        let mut due: Vec<usize> = (0..256).filter(|i| areas[*i].is_none_or(|a| t - a.2 >= lag.as_secs() as i64)).collect();
        due.sort_by_key(|i| areas[*i].map_or(0, |a| a.2));
        let mut new = false;
        for i in due {
            if start.elapsed() > self.how.every / 2 { break; }
            let (s, had) = (self.store.clone(), areas[i].map(|a| a.1));
            let made = tokio::task::spawn_blocking(move || -> Result<_> {
                let seg = Seg { from: (i as u16) << 8, len: 256 };
                let sum = s.root(seg).1;
                if had == Some(sum) { return Ok(None); }
                let mut tors = vec![];
                for p in 0..256 { for (ih, _) in s.list(seg.from + p) { tors.extend(s.get(&ih)?); } }
                Ok(Some((sum, records::area(&tors.iter().collect::<Vec<_>>(), i as u8)?)))
            }).await??;
            let Some((sum, (head, files))) = made else { areas[i].as_mut().unwrap().2 = t; continue };
            let path = records::alone(i as u8, &head);
            if laid.get(&path).is_none_or(|x| x.1 != 0) {
                self.begin(laid, &path, files.iter().map(|f| f.0.clone()).collect(), t)?;
                for (n, b) in files { self.out.put(&format!("{path}/{n}"), b, FOREVER).await?; }
                self.done(laid, &path)?;
            }
            areas[i] = Some((head, sum, t));
            write_areas(file, areas)?;
            new = true;
        }
        write_areas(file, areas)?;
        Ok(new)
    }
}
