//! HTTP/2 to the servers of the index. A search is hundreds of small reads at once: over HTTP/1.1 each needs a connection
//! of its own, and one lost handshake of hundreds holds the whole search for seconds. Here they share a few connections,
//! and a read that hangs is asked again over another one.

use reqwest::{Client, Version};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Condvar, LazyLock, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tokio::task::{AbortHandle, JoinSet};

/// Servers allow about 100 reads at once on a connection.
const CONNS: usize = 4;
const TRIES: usize = 5;
/// A connection silent for so long has a problem; one that brings something is only busy: on a slow line reads wait for each
/// other, and asking again would make it slower still.
const SILENT: u64 = 400;
/// A read alone may hang too, at the server.
const LATE: Duration = Duration::from_secs(6);
/// The whole read, all tries together.
const LIMIT: Duration = Duration::from_secs(30);

struct Net { rt: tokio::runtime::Runtime, conns: Vec<Client> }

static NET: LazyLock<Option<Net>> = LazyLock::new(|| {
    if std::env::var_os("BDX_HTTP1").is_some() { return None; }
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(2).thread_name("bdx-http").enable_all().build().ok()?;
    let conns = (0..CONNS).map(|_| {
        Client::builder().http2_prior_knowledge().user_agent("bdx-client").connect_timeout(Duration::from_secs(3))
            .http2_initial_stream_window_size(4 << 20).http2_initial_connection_window_size(32 << 20)
            // notices a connection that died silently
            .http2_keep_alive_interval(Duration::from_secs(5)).http2_keep_alive_timeout(Duration::from_secs(3)).http2_keep_alive_while_idle(true)
            .pool_idle_timeout(Duration::from_secs(300)).build().ok()
    }).collect::<Option<Vec<_>>>()?;
    Some(Net { rt, conns })
});

/// Does the origin speak HTTP/2; absent: not known yet.
static SPEAKS: LazyLock<Mutex<HashMap<String, bool>>> = LazyLock::new(Default::default);
static NEXT: AtomicUsize = AtomicUsize::new(0);
/// Usual time of a small read, ms; 0: none yet.
static USUAL: AtomicU64 = AtomicU64::new(0);

/// How long a read may take before it is asked for again elsewhere; twice as long after every try.
fn patience(len: Option<u64>, n: usize) -> Duration {
    let ms = match (len, USUAL.load(Relaxed)) {
        (None, _) => 3000,
        (Some(l), 0) => 1000 + l / 500,
        (Some(l), t) => (4 * t).clamp(300, 3000) + l / 500,
    };
    Duration::from_millis(ms << n.min(4))
}

static START: LazyLock<Instant> = LazyLock::new(Instant::now);
/// When each connection last brought something, ms since START.
static HEARD: [AtomicU64; CONNS] = [const { AtomicU64::new(0) }; CONNS];
fn now() -> u64 { START.elapsed().as_millis() as u64 }

async fn once(c: Client, at: usize, url: String, range: Option<(u64, u64)>) -> reqwest::Result<(u16, Vec<u8>)> {
    let mut rq = c.get(&url).version(Version::HTTP_2);
    if let Some((off, ln)) = range { rq = rq.header("Range", format!("bytes={}-{}", off, off + ln - 1)); }
    let t = Instant::now();
    let mut r = rq.send().await?;
    HEARD[at].store(now(), Relaxed);
    let st = r.status().as_u16();
    let mut b = Vec::with_capacity(r.content_length().unwrap_or(0).min(1 << 24) as usize);
    while let Some(x) = r.chunk().await? { HEARD[at].store(now(), Relaxed); b.extend_from_slice(&x); }
    if range.is_some_and(|x| x.1 < 1 << 18) {
        let (ms, u) = ((t.elapsed().as_millis() as u64).max(1), USUAL.load(Relaxed));
        USUAL.store(if u == 0 { ms } else { (7 * u + ms).div_ceil(8) }, Relaxed);
    }
    Ok((st, b))
}

async fn read(net: &'static Net, url: String, range: Option<(u64, u64)>, tries: usize) -> Result<(u16, Vec<u8>), String> {
    let at = NEXT.fetch_add(1, Relaxed);
    let mut run = JoinSet::new();
    let (mut n, mut err, mut busy) = (0, "no answer".to_string(), false);
    let mut asked = Instant::now();
    loop {
        if n < tries && !busy { let i = (at + n) % CONNS; run.spawn(once(net.conns[i].clone(), i, url.clone(), range)); n += 1; asked = Instant::now(); }
        if run.is_empty() { return Err(err); }
        let wait = if busy { Duration::from_millis(100) } else if n < tries { patience(range.map(|r| r.1), n - 1) } else { LIMIT };
        busy = false;
        match tokio::time::timeout(wait, run.join_next()).await {
            Ok(Some(Ok(Ok(r)))) => return Ok(r),
            Ok(Some(Ok(Err(e)))) => { err = format!("{e:?}"); }
            Ok(_) => {}
            Err(_) if n < tries && asked.elapsed() < LATE && now().saturating_sub(HEARD[(at + n - 1) % CONNS].load(Relaxed)) < SILENT => busy = true,
            Err(_) => if std::env::var_os("BDX_HTTP_DEBUG").is_some() { eprintln!("h2: {url} try {n}: nothing in {:?}", asked.elapsed()); },
        }
    }
}

type Answer = Result<(u16, Vec<u8>), String>;

/// A read that runs, with all who wait for it.
#[derive(Default)]
struct Slot { answer: Mutex<Option<Answer>>, came: Condvar, users: AtomicUsize, started: AtomicBool, job: Mutex<Option<AbortHandle>> }
type Key = (String, Option<(u64, u64)>);
static RUNS: LazyLock<Mutex<HashMap<Key, Arc<Slot>>>> = LazyLock::new(Default::default);

/// Bytes asked for at the moment. On a slow line few: the rest can still be given up when the query changes.
static ACTIVE: AtomicUsize = AtomicUsize::new(0);
static FREE: Notify = Notify::const_new();
fn room() -> usize { match USUAL.load(Relaxed) { 0..250 => 4 << 20, _ => 768 << 10 } }

struct Turn(usize);
impl Turn {
    async fn get(range: Option<(u64, u64)>) -> Turn {
        // with what the headers take
        let cost = range.map_or(64 << 10, |r| r.1 as usize) + 300;
        loop {
            let free = FREE.notified();
            if ACTIVE.try_update(Relaxed, Relaxed, |n| (n < room()).then_some(n + cost)).is_ok() {
                // one waits less for each that ends, and more when the line turns out to be fast
                if ACTIVE.load(Relaxed) < room() { FREE.notify_one(); }
                return Turn(cost);
            }
            free.await;
        }
    }
}
impl Drop for Turn { fn drop(&mut self) { ACTIVE.fetch_sub(self.0, Relaxed); FREE.notify_one(); } }

/// Joins the read when it runs already. One that nobody waits for any more is finished, for the memory of pieces (the next query
/// often needs the same), unless it has not begun.
fn shared(net: &'static Net, url: &str, range: Option<(u64, u64)>, tries: usize) -> Answer {
    let key: Key = (url.to_string(), range);
    let slot = {
        let mut runs = RUNS.lock().unwrap();
        let slot = runs.entry(key.clone()).or_insert_with(|| {
            let (slot, k) = (Arc::new(Slot::default()), key.clone());
            let s = slot.clone();
            let job = net.rt.spawn(async move {
                let _turn = Turn::get(k.1).await;
                s.started.store(true, Relaxed);
                let r = tokio::time::timeout(LIMIT, read(net, k.0.clone(), k.1, tries)).await.unwrap_or_else(|_| Err("timeout".into()));
                if let (Ok((206, b)), Some(at)) = (&r, k.1) { crate::http::keep(&k.0, at, b); }
                RUNS.lock().unwrap().remove(&k);
                *s.answer.lock().unwrap() = Some(r);
                s.came.notify_all();
            });
            *slot.job.lock().unwrap() = Some(job.abort_handle());
            slot
        }).clone();
        slot.users.fetch_add(1, Relaxed);
        slot
    };
    let mut a = slot.answer.lock().unwrap();
    loop {
        if let Some(r) = &*a { return r.clone(); }
        a = slot.came.wait_timeout(a, Duration::from_millis(50)).unwrap().0;
        if a.is_none() && crate::http::stopped() {
            drop(a);
            let mut runs = RUNS.lock().unwrap();
            if slot.users.fetch_sub(1, Relaxed) == 1 && !slot.started.load(Relaxed) {
                if let Some(j) = slot.job.lock().unwrap().take() { j.abort(); }
                runs.remove(&key);
            }
            return Err("stopped".into());
        }
    }
}

/// Status and body; None: this origin is not read over HTTP/2.
pub(crate) fn get(url: &str, range: Option<(u64, u64)>) -> Option<Answer> {
    let rest = url.strip_prefix("https://")?;
    let origin = rest.split('/').next()?;
    let known = SPEAKS.lock().unwrap().get(origin).copied();
    if known == Some(false) { return None; }
    let r = shared(NET.as_ref()?, url, range, if known.is_some() { TRIES } else { 3 });
    if crate::http::stopped() { return Some(r); }
    if known.is_none() {
        // others may have found out meanwhile
        let ok = *SPEAKS.lock().unwrap().entry(origin.to_string()).and_modify(|v| *v |= r.is_ok()).or_insert(r.is_ok());
        if !ok { return None; }
    }
    if let (Err(e), true) = (&r, std::env::var_os("BDX_HTTP_DEBUG").is_some()) { eprintln!("h2: {url}: {e}"); }
    Some(r)
}
