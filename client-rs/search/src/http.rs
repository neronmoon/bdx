//! Blocking HTTP range reads with keep-alive and retries (port of HttpRemote in client/client.py).

use anyhow::{anyhow, bail, Result};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

static THROTTLED: AtomicUsize = AtomicUsize::new(0);
static FAILED: AtomicUsize = AtomicUsize::new(0);

/// Process-wide (429/5xx answers, transport errors) seen so far; every one was retried.
pub fn retries() -> (usize, usize) {
    (THROTTLED.load(Ordering::Relaxed), FAILED.load(Ordering::Relaxed))
}

/// One read: file name (relative to the remote's base path, or absolute "/..."), offset, length (None = whole file).
pub type Req = (String, u64, Option<u64>);

pub fn agent() -> ureq::Agent {
    ureq::Agent::config_builder()
        .timeout_global(Some(Duration::from_secs(30)))
        // a dropped SYN costs 1 s, 3 s, 7 s, 15 s of kernel retransmits: give up early and retry instead
        .timeout_connect(Some(Duration::from_millis(1500)))
        .http_status_as_error(false)
        .max_idle_connections(4096)
        .max_idle_connections_per_host(4096)
        .max_idle_age(Duration::from_secs(300))
        .user_agent("bdx-client")
        .build()
        .into()
}

/// A base URL ("https://host/path") served by Range-capable HTTP.
/// One mirror of a remote: origin, path of the remote under it, and the mirror's root path for absolute names.
#[derive(Clone)]
struct Base {
    origin: String,
    path: String,
    root: String,
}

fn split_url(base: &str) -> Result<(String, String)> {
    let (scheme, rest) = base.split_once("://").ok_or_else(|| anyhow!("bad url {base}"))?;
    let (host, path) = match rest.find('/') {
        Some(i) => (&rest[..i], &rest[i..]),
        None => (rest, ""),
    };
    Ok((format!("{scheme}://{host}"), path.trim_end_matches('/').to_string()))
}

#[derive(Clone)]
pub struct Remote {
    agent: ureq::Agent,
    bases: Vec<Base>,
    /// absolute names under this path (the feed's own prefix, e.g. "/live") are read from the mirror's root instead
    canon: String,
    cur: std::sync::Arc<AtomicUsize>,
    threads: usize,
    /// the same files over BitTorrent: used once every mirror has failed (`p2p` set), or alone without mirrors
    swarm: Option<crate::p2p::Swarm>,
    p2p: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// a mirror has answered: errors are likely passing, worth retrying before the swarm is asked
    up: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// whole files are kept here between runs: they never change under their name
    disk: Option<std::path::PathBuf>,
}

/// Counters of one search on one remote.
#[derive(Default, Clone, Copy, Debug)]
pub struct Counters {
    pub rounds: u32,
    pub reqs: u32,
    pub bytes: u64,
}

impl Remote {
    pub fn new(agent: ureq::Agent, base: &str, threads: usize) -> Result<Remote> {
        let (origin, path) = split_url(base)?;
        Ok(Remote { agent, bases: vec![Base { origin, path: path.clone(), root: path }], canon: String::new(), cur: Default::default(), threads, swarm: None, p2p: Default::default(), up: Default::default(), disk: None })
    }

    /// A remote served by several mirrors (tried in order, the next one on errors): `roots` are the mirrors' bases
    /// of the whole feed, `sub` the path of this remote under them, `canon` the feed's own prefix path.
    pub fn mirrors(agent: ureq::Agent, roots: &[String], sub: &str, canon: &str, threads: usize) -> Result<Remote> {
        let bases = roots.iter().map(|r| {
            let (origin, root) = split_url(r)?;
            let path = if sub.is_empty() { root.clone() } else { format!("{root}/{sub}") };
            Ok(Base { origin, path, root })
        }).collect::<Result<Vec<_>>>()?;
        Ok(Remote { agent, bases, canon: canon.trim_end_matches('/').to_string(), cur: Default::default(), threads, swarm: None, p2p: Default::default(), up: Default::default(), disk: None })
    }

    /// Keep whole files (root.json, files.json, dictionaries) in this directory.
    pub fn with_disk(mut self, d: Option<std::path::PathBuf>) -> Remote { self.disk = d; self }

    /// Absolute names (dictionaries) are shared by the segments and live next to their directories.
    fn on_disk(&self, name: &str, ln: Option<u64>) -> Option<std::path::PathBuf> {
        let d = self.disk.as_ref().filter(|_| ln.is_none())?;
        Some(match name.strip_prefix('/') { Some(n) => d.parent()?.join(format!("@{}", n.replace('/', "@"))), None => d.join(name) })
    }

    /// Is this remote read over BitTorrent now?
    pub fn over_p2p(&self) -> bool { self.swarm.is_some() && (self.bases.is_empty() || self.p2p.load(Ordering::Relaxed)) }

    /// `up`: a mirror has just served the manifest.
    pub fn with_swarm(mut self, s: Option<crate::p2p::Swarm>, up: bool) -> Remote { self.swarm = s; self.up.store(up, Ordering::Relaxed); self }

    fn url_at(&self, b: &Base, name: &str) -> String {
        if let Some(rest) = name.strip_prefix('/') {
            let name = format!("/{rest}");
            match (!self.canon.is_empty()).then(|| name.strip_prefix(&format!("{}/", self.canon))).flatten() {
                Some(r) => format!("{}{}/{r}", b.origin, b.root),
                None => format!("{}{}", b.origin, name),
            }
        } else {
            format!("{}{}/{}", b.origin, b.path, name)
        }
    }

    /// The next mirror after a failure (no-op with one).
    fn failover(&self, from: usize) {
        if self.bases.len() > 1 {
            let _ = self.cur.compare_exchange(from, (from + 1) % self.bases.len(), Ordering::Relaxed, Ordering::Relaxed);
        }
    }

    pub fn get(&self, name: &str, off: u64, ln: Option<u64>) -> Result<Vec<u8>> {
        let Some(p) = self.on_disk(name, ln) else { return self.read(name, off, ln) };
        if let Ok(b) = std::fs::read(&p) { return Ok(b); }
        let b = self.read(name, off, ln)?;
        // written aside first: another client may be reading. A cache that can't be written is only slower.
        static N: AtomicUsize = AtomicUsize::new(0);
        let tmp = p.with_extension(format!("tmp{}-{}", std::process::id(), N.fetch_add(1, Ordering::Relaxed)));
        let _ = std::fs::create_dir_all(p.parent().unwrap());
        if std::fs::write(&tmp, &b).and_then(|_| std::fs::rename(&tmp, &p)).is_err() { let _ = std::fs::remove_file(&tmp); }
        Ok(b)
    }

    fn read(&self, name: &str, off: u64, ln: Option<u64>) -> Result<Vec<u8>> {
        let Some(sw) = &self.swarm else { return self.http_get(name, off, ln) };
        if !self.bases.is_empty() && !self.p2p.load(Ordering::Relaxed) {
            match self.http_get(name, off, ln) {
                Ok(b) => return Ok(b),
                Err(e) => {
                    let b = sw.get(name, off, ln).map_err(|p| anyhow!("{e}; over BitTorrent: {p}"))?;
                    // the swarm works and the mirrors do not: stay with it
                    self.p2p.store(true, Ordering::Relaxed);
                    return Ok(b);
                }
            }
        }
        sw.get(name, off, ln)
    }

    fn http_get(&self, name: &str, off: u64, ln: Option<u64>) -> Result<Vec<u8>> {
        if self.bases.is_empty() { bail!("{name}: no mirrors"); }
        // dead mirrors and a swarm to fall back on: no point in insisting
        let tries = if self.swarm.is_some() && !self.up.load(Ordering::Relaxed) { 2 } else { 6u32 }.max(2 * self.bases.len() as u32);
        for att in 0..tries {
            let at = self.cur.load(Ordering::Relaxed) % self.bases.len();
            // with mirrors, every failure moves on to the next one
            if att > 0 && self.bases.len() > 1 { self.failover(at); }
            let at = self.cur.load(Ordering::Relaxed) % self.bases.len();
            let url = self.url_at(&self.bases[at], name);
            let t0 = std::time::Instant::now();
            let mut rq = self.agent.get(&url);
            if let Some(ln) = ln {
                rq = rq.header("Range", format!("bytes={}-{}", off, off + ln - 1));
            }
            let mut r = match rq.call() {
                Ok(r) => r,
                Err(e) => {
                    if std::env::var_os("BDX_HTTP_DEBUG").is_some() {
                        eprintln!("http: {name} attempt {att}: {e}");
                    }
                    FAILED.fetch_add(1, Ordering::Relaxed);
                    std::thread::sleep(Duration::from_millis(200 * (att as u64 + 1)));
                    continue;
                }
            };
            let st = r.status().as_u16();
            if std::env::var_os("BDX_HTTP_DEBUG").is_some() && t0.elapsed() > Duration::from_millis(1500) {
                eprintln!("http: {name} slow answer {st} after {:?}", t0.elapsed());
            }
            if st == 429 || st >= 500 {
                THROTTLED.fetch_add(1, Ordering::Relaxed);
                let _ = r.body_mut().with_config().limit(1 << 20).read_to_vec();
                std::thread::sleep(Duration::from_millis(500 << att));
                continue;
            }
            if st != 200 && st != 206 {
                // a lagging or broken mirror: try the next one; with a single base it is an answer
                if self.bases.len() > 1 && att + 1 < tries {
                    continue;
                }
                bail!("{name}: HTTP {st}");
            }
            let b = match r.body_mut().with_config().limit(1 << 34).read_to_vec() {
                Ok(b) => b,
                Err(_) => {
                    std::thread::sleep(Duration::from_millis(200 * (att as u64 + 1)));
                    continue;
                }
            };
            if let (Some(ln), 200) = (ln, st) {
                let a = (off as usize).min(b.len());
                let e = (off + ln).min(b.len() as u64) as usize;
                return Ok(b[a..e].to_vec());
            }
            return Ok(b);
        }
        bail!("{name}: the mirrors do not answer")
    }

    /// One round: all reads in parallel (up to `threads` at once), results in request order.
    pub fn round(&self, reqs: &[Req], cnt: &mut Counters) -> Result<Vec<Vec<u8>>> {
        cnt.rounds += 1;
        let out = par_map(reqs, self.threads, |(n, o, l)| self.get(n, *o, *l))?;
        cnt.reqs += reqs.len() as u32;
        cnt.bytes += out.iter().map(|b| b.len() as u64).sum::<u64>();
        Ok(out)
    }
}

/// Map over items with up to `threads` scoped worker threads, keeping order; the first error wins.
pub fn par_map<T: Sync, R: Send>(items: &[T], threads: usize, f: impl Fn(&T) -> Result<R> + Sync) -> Result<Vec<R>> {
    if items.len() <= 1 {
        return items.iter().map(&f).collect();
    }
    let next = AtomicUsize::new(0);
    let mut slots: Vec<Option<Result<R>>> = (0..items.len()).map(|_| None).collect();
    let results = std::sync::Mutex::new(&mut slots);
    std::thread::scope(|s| {
        for _ in 0..threads.max(1).min(items.len()) {
            s.spawn(|| loop {
                let i = next.fetch_add(1, Ordering::Relaxed);
                if i >= items.len() {
                    break;
                }
                let r = f(&items[i]);
                results.lock().unwrap()[i] = Some(r);
            });
        }
    });
    slots.into_iter().map(|r| r.expect("worker filled every slot")).collect()
}
