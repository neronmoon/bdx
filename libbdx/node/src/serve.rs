//! Answers to the neighbours.
use crate::store::{pack, Ih, Store};
use crate::meter::Meter;
use crate::wire;
use bdx_index::bencode::B;
use bdx_net::{Net, Peer, Refusal, Seg};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use tokio::sync::Semaphore;

/// Queries that the disk serves at once; the others wait, and when too many wait, they are sent elsewhere.
const AT_ONCE: usize = 4;
const WAITING: usize = 200;
const ROWS: usize = 200;

pub struct Served { /// Takes new torrents, if this node does it.
    pub gather: std::sync::OnceLock<Arc<crate::gather::Gather>>, /// Releases, chats and subscriptions.
    pub social: std::sync::OnceLock<Arc<crate::social::Social>>, /// Copies of the index that we know.
    pub mirrors: std::sync::OnceLock<Arc<crate::mirrors::Mirrors>>, store: Arc<Store>, turn: Semaphore, waiting: Semaphore, pub meter: Meter }

fn seg_of(b: &B, k: &str) -> Result<Seg, Refusal> { Seg::read(b.get(k).ok_or_else(|| Refusal::Bad(format!("no {k}")))?).map_err(Refusal::bad) }
fn ihs(b: &B, k: &str, most: usize) -> Result<Vec<Ih>, Refusal> {
    let b = b.get(k).and_then(|b| b.bytes()).filter(|b| b.len() % 20 == 0 && b.len() / 20 <= most).ok_or_else(|| Refusal::Bad(format!("no {k}")))?;
    Ok(b.chunks_exact(20).map(|c| c.try_into().unwrap()).collect())
}

/// What two segments share, as seen from the first; when they meet at both ends, the first stretch.
pub fn common(a: Seg, b: Seg) -> Seg {
    if a.len == 65536 { return b; }
    if b.len == 65536 { return a; }
    let off = b.from.wrapping_sub(a.from) as u32;
    if off < a.len { return Seg { from: b.from, len: b.len.min(a.len - off) }; }
    let back = a.from.wrapping_sub(b.from) as u32;
    if back < b.len { return Seg { from: a.from, len: a.len.min(b.len - back) }; }
    Seg::default()
}

impl Served {
    pub fn start(net: &Net, store: Arc<Store>, upload: u64) -> Arc<Served> {
        let s = Arc::new(Served { gather: Default::default(), social: Default::default(), mirrors: Default::default(), store, turn: Semaphore::new(AT_ONCE), waiting: Semaphore::new(WAITING), meter: Meter::new(upload) });
        let me = s.clone();
        net.serve(Arc::new(move |p, b| { let me = me.clone(); Box::pin(async move { me.answer(p, b).await }) }));
        s
    }

    async fn work<T: Send + 'static>(&self, f: impl FnOnce(&Store) -> anyhow::Result<T> + Send + 'static) -> Result<T, Refusal> {
        let _w = self.waiting.try_acquire().map_err(|_| Refusal::Busy)?;
        let _t = self.turn.acquire().await.map_err(|_| Refusal::Busy)?;
        let store = self.store.clone();
        // our own trouble is no fault of the one who asks: another node will do
        tokio::task::spawn_blocking(move || f(&store)).await.map_err(|_| Refusal::Busy)?.map_err(|_| Refusal::Busy)
    }

    async fn answer(&self, p: Arc<Peer>, b: B) -> Result<B, Refusal> {
        // the home network is not the way out
        let counted = self.meter.rate.load(Relaxed) > 0 && (bdx_net::global(p.addr().ip()) || self.meter.all.load(Relaxed));
        if counted && b.get("q").and_then(|q| q.text()) == Some("get") { tokio::time::sleep(self.meter.wait().ok_or(Refusal::Busy)?).await; }
        let r = self.reply(p, b, if counted { self.meter.most() } else { 8 << 20 }).await?;
        if counted { self.meter.sent(r.encode().len()); }
        Ok(r)
    }

    async fn reply(&self, p: Arc<Peer>, b: B, most: usize) -> Result<B, Refusal> {
        let n = |k: &str, most: i64| b.get(k).and_then(|n| n.int()).unwrap_or(0).clamp(0, most) as usize;
        match b.get("q").and_then(|q| q.text()).unwrap_or("") {
            "find" => {
                let q = wire::read_query(b.get("what").ok_or(Refusal::Bad("no what".into()))?).map_err(Refusal::bad)?;
                let (k, skip, want) = (n("k", ROWS as i64).max(1), n("skip", 10_000), seg_of(&b, "parts")?);
                self.work(move |s| {
                    let seg = s.ready();
                    let parts = common(want, seg);
                    if parts.len == 0 { return Ok(None); }
                    let f = s.find(&q, parts, skip + k)?;
                    let mut r = wire::found(&f, skip);
                    r.set("parts", parts.encode());
                    r.set("seg", seg.encode());
                    Ok(Some(r))
                }).await?.ok_or(Refusal::NotMine)
            }
            "get" => {
                let keys = ihs(&b, "keys", 1000)?;
                self.work(move |s| {
                    let (mut out, mut bytes) = (vec![], 0);
                    // as many as fit into an answer; the rest is asked for again
                    for k in keys { if let Some(t) = s.get(&k)? { bytes += t.body().len() + 100; if bytes > most && !out.is_empty() { break; } out.push(pack(&t)); } }
                    Ok(B::dict([("docs", B::List(out))]))
                }).await
            }
            "near" => {
                let l = b.get("words").and_then(|w| w.list()).filter(|l| l.len() <= 32).ok_or(Refusal::Bad("no words".into()))?;
                let words = l.iter().map(|w| w.text().filter(|w| w.len() <= 100).map(String::from)).collect::<Option<Vec<_>>>().ok_or(Refusal::Bad("a bad word".into()))?;
                self.work(move |s| {
                    let v = s.near(&words.iter().map(|w| w.as_str()).collect::<Vec<_>>())?;
                    Ok(B::dict([("near", B::List(v.into_iter().map(|v| B::List(v.into_iter().take(12).map(|n| B::List(vec![B::str(n.0), B::Int(n.1 as i64), B::Int(n.2 as i64)])).collect())).collect()))]))
                }).await
            }
            "have" => {
                let v = ihs(&b, "ih", 5000)?;
                Ok(B::dict([("have", B::Bytes(v.iter().map(|ih| self.store.has(ih).is_some() as u8).collect()))]))
            }
            "sync" => {
                let want = seg_of(&b, "parts")?;
                let theirs = b.get("root").and_then(|r| r.bytes()).unwrap_or(b"").to_vec();
                self.work(move |s| {
                    let parts = common(want, s.seg());
                    let (count, root) = s.root(parts);
                    let mut r = B::dict([("count", B::Int(count as i64)), ("parts", parts.encode())]);
                    // it has not got everything itself yet
                    if common(parts, s.ready()) != parts { r.set("raw", B::Int(1)); }
                    if parts == want && theirs == root { return Ok(r); }
                    // digests of parts, cut to 8 bytes: enough to see which differ
                    r.set("sums", B::Bytes(s.sums(parts).iter().flat_map(|x| x.1[..8].iter().copied()).collect()));
                    Ok(r)
                }).await
            }
            "list" => {
                let p = n("part", 65535) as u16;
                if !self.store.seg().has(p) { return Err(Refusal::NotMine); }
                self.work(move |s| Ok(B::dict([("keys", B::Bytes(s.list(p).iter().flat_map(|x| x.0.iter().copied().chain(x.1)).collect()))]))).await
            }
            "mirrors" => Ok(B::dict([("mirrors", B::List(self.mirrors.get().map_or(vec![], |m| m.docs())))])),
            q @ ("offer" | "record" | "check" | "checked") => match self.gather.get() { Some(g) => g.answer(&p, q, &b).await, None => Err(Refusal::NotMine) },
            q @ ("releases" | "put" | "msgs" | "read" | "dsync" | "dlist" | "dget" | "sub" | "unsub" | "event") => match self.social.get() { Some(s) => s.answer(&p, q, &b).await, None => Err(Refusal::NotMine) },
            q => Err(Refusal::Bad(format!("no such request: {q}"))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared() {
        let s = |from, len| Seg { from, len };
        assert_eq!(common(s(10, 20), s(20, 100)), s(20, 10));
        assert_eq!(common(s(20, 100), s(10, 20)), s(20, 10));
        assert_eq!(common(s(65530, 20), s(0, 5)), s(0, 5));
        assert_eq!(common(s(0, 5), s(65530, 20)), s(0, 5));
        assert_eq!(common(s(0, 5), s(5, 5)).len, 0);
        assert_eq!(common(s(7, 65536), s(3, 9)), s(3, 9));
    }
}
