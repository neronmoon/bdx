//! Connections between bdx nodes. A node is an Ed25519 key; nodes talk over QUIC, directly, on one UDP port.
//!
//! A way to a node behind a router is found like this: IPv6, then the address from its card, then with the help of the node
//! that gave the card: both begin at once and each router takes the other for an answer. When one of the two routers gives
//! every connection a new port, its side opens many ports and the other one tries many.
mod dht;
pub mod proto;
pub mod router;
mod sock;
pub mod way;
mod tls;

pub use dht::{Dht, Samples};
pub use proto::{Card, Refusal, Seg};
pub use tls::Id;

use anyhow::{bail, Context, Result};
use bdx_index::bencode::B;
use ed25519_dalek::SigningKey;
use sock::{plain, Mux};
use way::Way as Exit;
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering::Relaxed};
use std::sync::{Arc, Mutex, RwLock, Weak};
use std::time::{Duration, Instant};
use tokio::sync::{broadcast, mpsc};
use tokio::time::{sleep, timeout};

pub type Answer = std::result::Result<B, Refusal>;
pub type Handler = Arc<dyn Fn(Arc<Peer>, B) -> Pin<Box<dyn Future<Output = Answer> + Send>> + Send + Sync>;

/// How a router treats this node.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Nat { /// not known yet
    Unknown, /// no router, or it lets anyone in
    Open, /// the same port for everyone
    Cone, /// a new port for every address
    Symmetric }

impl Nat {
    fn text(self) -> &'static str { match self { Nat::Unknown => "?", Nat::Open => "open", Nat::Cone => "cone", Nat::Symmetric => "sym" } }
    fn read(b: Option<&B>) -> Nat { match b.and_then(|b| b.text()) { Some("open") => Nat::Open, Some("cone") => Nat::Cone, Some("sym") => Nat::Symmetric, _ => Nat::Unknown } }
}

pub struct Config {
    pub key: SigningKey,
    /// 0: any
    pub port: u16,
    pub seg: Seg,
    /// Connections in all, both ways.
    pub most: usize,
    /// Addresses known from elsewhere: a port opened on the router.
    pub addr: Vec<SocketAddr>,
    /// How packets may leave.
    pub way: Exit,
}

/// A node we are connected to.
pub struct Peer {
    pub id: Id,
    pub conn: quinn::Connection,
    /// We began it.
    pub ours: bool,
    card: RwLock<Card>,
    since: Instant,
}

impl Peer {
    pub fn card(&self) -> Card { self.card.read().unwrap().clone() }
    pub fn addr(&self) -> SocketAddr { plain(self.conn.remote_address()) }
    pub fn rtt(&self) -> Duration { self.conn.rtt() }
    pub fn alive(&self) -> bool { self.conn.close_reason().is_none() }

    /// Asks and waits for the answer; a refusal comes as an error of type Refusal.
    pub async fn ask(&self, what: &str, mut b: B, wait: Duration) -> Result<B> {
        b.set("q", B::str(what));
        let r = timeout(wait, async {
            let (mut tx, mut rx) = self.conn.open_bi().await?;
            proto::write(&mut tx, &b, proto::RECORD_MAX).await?;
            proto::read(&mut rx, proto::RECORD_MAX).await
        }).await.context("no answer in time")??;
        match Refusal::read(&r) { Some(e) => Err(e.into()), None => Ok(r) }
    }
}

/// What came of an attempt, for statistics.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Way { V6, Direct, Met, Guessed }

pub struct Net {
    pub id: Id,
    end: quinn::Endpoint,
    mux: Arc<Mux>,
    me: RwLock<Card>,
    extra: RwLock<Vec<SocketAddr>>,
    peers: RwLock<HashMap<Id, Arc<Peer>>>,
    /// How others see us: who said so and what.
    seen: Mutex<HashMap<Id, SocketAddr>>,
    handler: RwLock<Option<Handler>>,
    most: usize,
    /// Small packets that came through a router: from where, to which socket, with which mark.
    probes: broadcast::Sender<(SocketAddr, usize, [u8; 8])>,
    dht: Mutex<Option<mpsc::UnboundedSender<(SocketAddr, Vec<u8>)>>>,
    /// Marks of the holes we are making now: only their packets are answered.
    marks: Mutex<HashMap<[u8; 8], Instant>>,
    /// Nodes that sent forged records.
    banned: Mutex<HashMap<Id, Instant>>,
    busy: AtomicU32,
    closed: AtomicBool,
}

const PROBE: &[u8; 5] = b"\0bdxp";
const HELLO: Duration = Duration::from_secs(5);
/// How long the next way waits for the one before.
const STEP: Duration = Duration::from_millis(200);
/// Requests served at once, from all together.
const SERVE: u32 = 512;

pub fn global(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(i) => !(i.is_private() || i.is_loopback() || i.is_link_local() || i.is_unspecified() || i.octets()[0] == 100 && i.octets()[1] & 0xc0 == 64),
        IpAddr::V6(i) => i.segments()[0] & 0xe000 == 0x2000,
    }
}

/// Addresses of this computer that others may use, found without sending anything.
fn own(w: &Exit, port: u16) -> Vec<SocketAddr> {
    ["8.8.8.8:53", "[2001:4860:4860::8888]:53"].iter().filter_map(|to| {
        let to: SocketAddr = to.parse().unwrap();
        let s = way::udp_to(w, to.is_ipv4()).ok()?;
        s.connect(to).ok()?;
        Some(SocketAddr::new(s.local_addr().ok()?.ip(), port))
    }).collect()
}

impl Net {
    pub fn start(c: Config) -> Result<Arc<Net>> {
        let (mut server, mut client) = tls::configs(&c.key)?;
        let mut t = quinn::TransportConfig::default();
        t.max_idle_timeout(Some(Duration::from_secs(60).try_into()?)).keep_alive_interval(Some(Duration::from_secs(25)))
            .max_concurrent_bidi_streams(64u32.into()).max_concurrent_uni_streams(0u32.into()).datagram_receive_buffer_size(None)
            .stream_receive_window((2u32 << 20).into()).receive_window((8u32 << 20).into()).send_window(8 << 20)
            // the first packets often go into a hole that is not open yet: try again soon
            .initial_rtt(Duration::from_millis(120));
        let t = Arc::new(t);
        server.transport_config(t.clone()).max_incoming(256);
        client.transport_config(t);
        let (mux, raw) = Mux::bind(c.way, c.port)?;
        let mut ec = quinn::EndpointConfig::default();
        ec.cid_generator(|| Box::new(sock::Cids)).grease_quic_bit(false);
        let mut end = quinn::Endpoint::new_with_abstract_socket(ec, Some(server), mux.clone(), Arc::new(quinn::TokioRuntime))?;
        end.set_default_client_config(client);
        let id = *c.key.verifying_key().as_bytes();
        let n = Arc::new(Net {
            id, end, me: RwLock::new(Card { id, addr: vec![], seg: c.seg }), extra: RwLock::new(c.addr), peers: Default::default(), seen: Default::default(), handler: Default::default(),
            most: c.most, probes: broadcast::channel(256).0, dht: Default::default(), marks: Default::default(), banned: Default::default(), busy: Default::default(), closed: Default::default(), mux,
        });
        n.refresh();
        tokio::spawn(accept(Arc::downgrade(&n), n.end.clone()));
        tokio::spawn(packets(Arc::downgrade(&n), raw));
        let w = Arc::downgrade(&n);
        tokio::spawn(async move { loop { sleep(Duration::from_secs(15)).await; let Some(n) = w.upgrade() else { return }; if n.closed.load(Relaxed) { return; } n.tidy(); } });
        Ok(n)
    }

    pub fn port(&self) -> u16 { self.mux.port() }
    pub fn way(&self) -> &Exit { &self.mux.way }
    pub fn card(&self) -> Card { self.me.read().unwrap().clone() }
    pub fn peers(&self) -> Vec<Arc<Peer>> { self.peers.read().unwrap().values().filter(|p| p.alive()).cloned().collect() }
    pub fn peer(&self, id: &Id) -> Option<Arc<Peer>> { self.peers.read().unwrap().get(id).filter(|p| p.alive()).cloned() }
    /// Who answers requests that this crate does not know.
    pub fn serve(&self, h: Handler) { *self.handler.write().unwrap() = Some(h); }
    /// Packets that are neither QUIC nor ours: DHT.
    pub fn take_dht(&self) -> mpsc::UnboundedReceiver<(SocketAddr, Vec<u8>)> { let (tx, rx) = mpsc::unbounded_channel(); *self.dht.lock().unwrap() = Some(tx); rx }
    pub fn send_dht(&self, to: SocketAddr, b: &[u8]) -> std::io::Result<()> { self.mux.send(0, to, b) }

    /// Has nothing to do with this node for so long.
    pub fn ban(&self, id: Id, long: Duration) { self.banned.lock().unwrap().insert(id, Instant::now() + long); if let Some(p) = self.peer(&id) { p.conn.close(3u32.into(), b"forged"); } }
    pub fn is_banned(&self, id: &Id) -> bool { self.banned.lock().unwrap().get(id).is_some_and(|t| *t > Instant::now()) }

    /// A port that was opened on the router.
    pub fn add_addr(&self, a: SocketAddr) { let mut e = self.extra.write().unwrap(); if !e.contains(&a) { e.push(a); } drop(e); self.refresh(); }

    /// A DHT node says how it sees us.
    fn outside(&self, by: SocketAddr, us: SocketAddr) {
        let mut k = [0xff; 32];
        if let IpAddr::V4(i) = by.ip() { k[..4].copy_from_slice(&i.octets()); }
        let mut s = self.seen.lock().unwrap();
        if s.len() < 16 && global(us.ip()) { s.insert(k, us); drop(s); self.refresh(); }
    }

    pub fn close(&self) { self.closed.store(true, Relaxed); self.end.close(0u32.into(), b"bye"); }

    /// Tells everyone what we keep now.
    pub fn set_seg(self: &Arc<Self>, seg: Seg) {
        { let mut me = self.me.write().unwrap(); if me.seg == seg { return; } me.seg = seg; }
        for p in self.peers() { let n = self.clone(); tokio::spawn(async move { let _ = n.hello(&p.conn).await; }); }
    }

    pub fn nat(&self) -> Nat {
        let seen = self.seen.lock().unwrap();
        // each says it for its own address; the same address twice proves nothing, and IPv6 has no NAT
        let v: Vec<SocketAddr> = seen.values().filter(|a| a.is_ipv4()).copied().collect();
        let mine = own(self.way(), self.port());
        if v.iter().any(|a| mine.contains(a) && global(a.ip())) { return Nat::Open; }
        if v.len() < 2 { return Nat::Unknown; }
        let mut n: HashMap<SocketAddr, usize> = HashMap::new();
        for a in &v { *n.entry(*a).or_default() += 1; }
        if n.values().max().unwrap() * 2 > v.len() { Nat::Cone } else { Nat::Symmetric }
    }

    /// Our addresses: opened ports, what most of the others see, our own global ones.
    fn refresh(&self) {
        let mut a = self.extra.read().unwrap().clone();
        let mut n: HashMap<SocketAddr, usize> = HashMap::new();
        for x in self.seen.lock().unwrap().values() { *n.entry(*x).or_default() += 1; }
        let mut n: Vec<_> = n.into_iter().collect();
        n.sort_by_key(|x| (std::cmp::Reverse(x.1), x.0));
        for v4 in [true, false] { a.extend(n.iter().filter(|x| x.0.is_ipv4() == v4).take(1).map(|x| x.0)); }
        // an address at home helps those who are at home too
        a.extend(own(self.way(), self.port()));
        let mut had = HashSet::new();
        a.retain(|x| had.insert(*x));
        a.truncate(6);
        self.me.write().unwrap().addr = a;
    }

    fn tidy(&self) {
        self.peers.write().unwrap().retain(|_, p| p.alive());
        let live: HashSet<SocketAddr> = self.peers().iter().map(|p| p.addr()).collect();
        self.mux.tidy(Duration::from_secs(30), &live);
        self.banned.lock().unwrap().retain(|_, t| *t > Instant::now());
        self.marks.lock().unwrap().retain(|_, t| t.elapsed() < Duration::from_secs(60));
        let ids: HashSet<Id> = self.peers.read().unwrap().keys().copied().collect();
        // what those who left said is good until someone else says it
        let mut s = self.seen.lock().unwrap();
        if s.keys().filter(|k| ids.contains(*k)).count() >= 3 { s.retain(|k, _| ids.contains(k)); }
        drop(s);
        self.refresh();
    }

    fn hello_body(&self, to: SocketAddr) -> B { B::dict([("card", self.card().encode()), ("versions", B::List(vec![B::Int(1)])), ("you", proto::put_addr(to))]) }

    /// Introduces us; returns the card of the other side.
    async fn hello(&self, conn: &quinn::Connection) -> Result<Card> {
        let id = tls::peer_id(conn).context("no key")?;
        let (mut tx, mut rx) = conn.open_bi().await?;
        let mut b = self.hello_body(plain(conn.remote_address()));
        b.set("q", B::str("hello"));
        proto::write(&mut tx, &b, proto::MESSAGE_MAX).await?;
        let r = proto::read(&mut rx, proto::MESSAGE_MAX).await?;
        if let Some(e) = Refusal::read(&r) { return Err(e.into()); }
        self.heard(id, &r)
    }

    /// What a hello says.
    fn heard(&self, id: Id, b: &B) -> Result<Card> {
        let card = Card::read(b.get("card").context("no card")?)?;
        if card.id != id { bail!("a card of someone else"); }
        if let Some(a) = b.get("you").and_then(proto::read_addr) {
            let new = self.seen.lock().unwrap().insert(id, a) != Some(a);
            if new { self.refresh(); }
        }
        if let Some(p) = self.peer(&id) { *p.card.write().unwrap() = card.clone(); }
        Ok(card)
    }

    fn keep(self: &Arc<Self>, conn: quinn::Connection, card: Card, ours: bool) -> Arc<Peer> {
        let id = card.id;
        let p = Arc::new(Peer { id, conn, ours, card: RwLock::new(card), since: Instant::now() });
        let mut m = self.peers.write().unwrap();
        if let Some(old) = m.get(&id).filter(|o| o.alive()).cloned() {
            // both began at once: both sides must keep the same connection, the one that the smaller key began
            let good = |x: &Peer| x.ours == (self.id < id);
            let (stay, go) = if good(&old) || !good(&p) && old.since.elapsed() < Duration::from_secs(5) { (old, p) } else { (p, old) };
            m.insert(id, stay.clone());
            tokio::spawn(async move { sleep(Duration::from_secs(3)).await; go.conn.close(1u32.into(), b"twice"); });
            return stay;
        }
        m.insert(id, p.clone());
        p
    }

    async fn dial(self: &Arc<Self>, to: SocketAddr, want: Option<Id>) -> Result<Arc<Peer>> {
        let conn = self.end.connect(to, "bdx")?.await?;
        let id = tls::peer_id(&conn).context("no key")?;
        if self.is_banned(&id) { conn.close(3u32.into(), b"forged"); bail!("a banned node"); }
        if id == self.id || want.is_some_and(|w| w != id) { conn.close(2u32.into(), b"another"); bail!("another node at this address"); }
        tokio::spawn(streams(Arc::downgrade(self), conn.clone()));
        let card = timeout(HELLO, self.hello(&conn)).await.context("no hello")??;
        Ok(self.keep(conn, card, true))
    }

    /// Connects to an address whose owner is not known yet.
    pub async fn connect_to(self: &Arc<Self>, to: SocketAddr) -> Result<Arc<Peer>> { timeout(Duration::from_secs(6), self.dial(plain(to), None)).await.context("no answer")? }

    /// Connects to a node by its card, all ways one after another; via: who gave the card and is connected to it.
    pub async fn connect(self: &Arc<Self>, card: &Card, via: Option<Arc<Peer>>) -> Result<(Arc<Peer>, Way)> {
        if card.id == self.id { bail!("it is us"); }
        if let Some(p) = self.peer(&card.id) { return Ok((p, Way::Direct)); }
        let mut run = tokio::task::JoinSet::new();
        let mine = own(self.way(), self.port());
        let has6 = mine.iter().any(|a| a.is_ipv6() && global(a.ip()));
        let out: HashSet<IpAddr> = self.card().addr.iter().map(|a| a.ip()).collect();
        let mut delay = Duration::ZERO;
        for (v6, way) in [(true, Way::V6), (false, Way::Direct)] {
            // a home address is worth a try only at the same home
            let home = card.addr.iter().any(|a| out.contains(&a.ip()));
            let to: Vec<SocketAddr> = card.addr.iter().filter(|a| a.is_ipv6() == v6 && (!v6 || has6) && (global(a.ip()) || home || a.ip().is_loopback())).copied().collect();
            if to.is_empty() { continue; }
            for a in to { let (n, id) = (self.clone(), card.id); run.spawn(async move { sleep(delay).await; Ok::<_, anyhow::Error>((n.dial(a, Some(id)).await?, way)) }); }
            delay += STEP;
        }
        if let Some(via) = via.filter(|v| v.id != card.id) { let (n, id) = (self.clone(), card.id); run.spawn(async move { sleep(delay).await; n.meet(id, via).await }); }
        let mut err = anyhow::anyhow!("no address");
        let r = timeout(Duration::from_secs(15), async {
            while let Some(r) = run.join_next().await { match r { Ok(Ok(p)) => return Ok(p), Ok(Err(e)) => err = e, Err(_) => {} } }
            Err(err)
        }).await.context("no way in")?;
        // it may have come to us meanwhile
        r.or_else(|e| self.peer(&card.id).map(|p| (p, Way::Met)).ok_or(e))
    }

    fn mark(&self) -> [u8; 8] { let m = rand::random(); self.marks.lock().unwrap().insert(m, Instant::now()); m }

    fn probe(&self, from: usize, to: SocketAddr, mark: [u8; 8], answer: bool) {
        let mut b = PROBE.to_vec();
        b.push(answer as u8);
        b.extend_from_slice(&mark);
        let _ = self.mux.send(from, to, &b);
    }

    /// Asks the node in the middle to tell the other one about us; then both knock at once and we connect.
    async fn meet(self: Arc<Self>, id: Id, via: Arc<Peer>) -> Result<(Arc<Peer>, Way)> {
        let mark = self.mark();
        let mut hits = self.probes.subscribe();
        let nat = self.nat();
        let r = via.ask("meet", B::dict([("id", B::str(id)), ("mark", B::str(mark)), ("nat", B::str(nat.text())), ("addr", B::List(self.card().addr.iter().map(|a| proto::put_addr(*a)).collect()))]), HELLO).await?;
        let (to, theirs) = (proto::addrs(r.get("addr")), Nat::read(r.get("nat")));
        let mut run = tokio::task::JoinSet::new();
        for a in &to { let (n, a) = (self.clone(), *a); run.spawn(async move { Ok::<_, anyhow::Error>((n.dial(a, Some(id)).await?, Way::Met)) }); }
        // a packet came from a port that nobody knew: that is the way
        let n = self.clone();
        run.spawn(async move {
            let until = Instant::now() + Duration::from_secs(12);
            while let Ok(Ok((from, sock, m))) = timeout(until.saturating_duration_since(Instant::now()), hits.recv()).await {
                if m != mark || to.contains(&from) && sock == 0 { continue; }
                n.mux.route(from, sock);
                if let Ok(Ok(p)) = timeout(Duration::from_secs(5), n.dial(from, Some(id))).await { return Ok((p, Way::Guessed)); }
            }
            bail!("nothing came through")
        });
        let (n, to) = (self.clone(), proto::addrs(r.get("addr")));
        let knock = tokio::spawn(async move { n.knock(&to, mark, nat, theirs).await });
        let mut err = anyhow::anyhow!("no address");
        while let Some(r) = run.join_next().await { match r { Ok(Ok(p)) => { knock.abort(); return Ok(p); } Ok(Err(e)) => err = e, Err(_) => {} } }
        Err(err)
    }

    /// Opens our router for the other side. nat: ours, theirs.
    async fn knock(&self, to: &[SocketAddr], mark: [u8; 8], nat: Nat, theirs: Nat) {
        for _ in 0..3 { for a in to { self.probe(0, *a, mark, false); } sleep(Duration::from_millis(60)).await; }
        let Some(a) = to.iter().find(|a| a.is_ipv4() && (global(a.ip()) || a.ip().is_loopback())).copied() else { return };
        match (nat == Nat::Symmetric, theirs == Nat::Symmetric) {
            // 256 ports of ours against 1024 tries of theirs: one of them meets in 98 cases of 100
            (true, false) => {
                let socks = self.mux.more(256);
                for round in 0..4 { for (i, s) in socks.iter().enumerate() { self.probe(*s, a, mark, false); if i % 32 == 31 { sleep(Duration::from_millis(5)).await; } } sleep(Duration::from_millis(700 << round)).await; }
            }
            (false, true) => {
                let mut ports: Vec<u16> = (0..1024).map(|_| rand::random::<u16>().max(1024)).collect();
                // many routers count: the ports next to the one that is known come first
                for i in 0..64u16 { ports[i as usize] = a.port().wrapping_add(i).wrapping_sub(16).max(1024); }
                // give the other side time to open its ports: a packet that comes too early may close the hole
                sleep(Duration::from_millis(150)).await;
                for (i, p) in ports.iter().enumerate() { self.probe(0, SocketAddr::new(a.ip(), *p), mark, false); if i % 32 == 31 { sleep(Duration::from_millis(50)).await; } }
            }
            _ => {}
        }
    }

    async fn answer(self: Arc<Self>, p: Option<Arc<Peer>>, conn: &quinn::Connection, b: B) -> Answer {
        let what = b.get("q").and_then(|q| q.text()).ok_or(Refusal::Bad("no q".into()))?.to_string();
        if what == "hello" {
            if !b.get("versions").and_then(|v| v.list()).is_some_and(|v| v.contains(&B::Int(1))) { return Err(Refusal::Version); }
            let id = tls::peer_id(conn).ok_or(Refusal::Bad("no key".into()))?;
            if self.is_banned(&id) { conn.close(3u32.into(), b"forged"); return Err(Refusal::Busy); }
            let full = self.peers.read().unwrap().len() >= self.most;
            if full && self.peer(&id).is_none() { return Err(Refusal::Busy); }
            let card = self.heard(id, &b).map_err(Refusal::bad)?;
            if self.peers.read().unwrap().get(&id).is_none_or(|p| p.conn.stable_id() != conn.stable_id()) { self.keep(conn.clone(), card, false); }
            return Ok(self.hello_body(plain(conn.remote_address())));
        }
        let p = p.ok_or(Refusal::Bad("hello first".into()))?;
        match what.as_str() {
            "peers" => {
                let n = b.get("n").and_then(|n| n.int()).unwrap_or(50).clamp(0, 50) as usize;
                let part = b.get("part").and_then(|n| n.int()).map(|n| n as u16);
                let mut v: Vec<Card> = self.peers().iter().filter(|x| x.id != p.id).map(|x| self.shown(x)).filter(|c| part.is_none_or(|k| c.seg.has(k))).collect();
                use rand::seq::SliceRandom;
                v.shuffle(&mut rand::thread_rng());
                v.truncate(n);
                Ok(B::dict([("cards", B::List(v.iter().map(|c| c.encode()).collect()))]))
            }
            "meet" => {
                let id: Id = b.get("id").and_then(|i| i.bytes()).and_then(|i| i.try_into().ok()).ok_or(Refusal::Bad("no id".into()))?;
                let to = self.peer(&id).ok_or(Refusal::NotMine)?;
                let mut fwd = b.clone();
                fwd.set("id", B::str(p.id));
                // the address we see is the one that surely works
                fwd.set("addr", with(p.addr(), proto::addrs(b.get("addr"))));
                let mut r = to.ask("met", fwd, Duration::from_secs(4)).await.map_err(|_| Refusal::NotMine)?;
                let theirs = proto::addrs(r.get("addr"));
                r.set("addr", with(to.addr(), theirs));
                Ok(r)
            }
            "met" => {
                // only by a word of the node in the middle: at most a few dozen holes at a time
                let mark: [u8; 8] = b.get("mark").and_then(|m| m.bytes()).and_then(|m| m.try_into().ok()).ok_or(Refusal::Bad("no mark".into()))?;
                { let mut m = self.marks.lock().unwrap(); if m.len() > 200 { return Err(Refusal::Busy); } m.insert(mark, Instant::now()); }
                let (to, theirs, nat) = (proto::addrs(b.get("addr")), Nat::read(b.get("nat")), self.nat());
                let n = self.clone();
                tokio::spawn(async move { n.knock(&to, mark, nat, theirs).await });
                Ok(B::dict([("addr", B::List(self.card().addr.iter().map(|a| proto::put_addr(*a)).collect())), ("nat", B::str(nat.text()))]))
            }
            _ => {
                let h = self.handler.read().unwrap().clone().ok_or(Refusal::Bad(format!("no such request: {what}")))?;
                h(p, b).await
            }
        }
    }

    /// The card of a neighbour with the address we really see it at.
    fn shown(&self, p: &Peer) -> Card { let mut c = p.card(); if !c.addr.contains(&p.addr()) { c.addr.insert(0, p.addr()); c.addr.truncate(6); } c }
}

fn with(first: SocketAddr, rest: Vec<SocketAddr>) -> B { B::List(std::iter::once(first).chain(rest.into_iter().filter(|a| *a != first)).take(6).map(proto::put_addr).collect()) }

async fn accept(n: Weak<Net>, end: quinn::Endpoint) {
    while let Some(i) = end.accept().await {
        let Some(net) = n.upgrade() else { return };
        if net.closed.load(Relaxed) { return; }
        // a stranger must show that the address is his before it costs us anything
        if !i.remote_address_validated() && net.busy.load(Relaxed) > SERVE / 2 { let _ = i.retry(); continue; }
        let n = n.clone();
        tokio::spawn(async move { if let Ok(Ok(c)) = timeout(Duration::from_secs(10), async { i.await }).await { streams(n, c).await; } });
    }
}

/// Requests of one connection.
async fn streams(n: Weak<Net>, conn: quinn::Connection) {
    while let Ok((mut tx, mut rx)) = conn.accept_bi().await {
        let Some(net) = n.upgrade() else { return };
        let conn = conn.clone();
        tokio::spawn(async move {
            let Ok(Ok(b)) = timeout(Duration::from_secs(20), proto::read(&mut rx, proto::RECORD_MAX)).await else { return };
            let p = tls::peer_id(&conn).and_then(|id| net.peer(&id));
            let r = if net.busy.fetch_add(1, Relaxed) >= SERVE { Err(Refusal::Busy) } else { net.clone().answer(p, &conn, b).await };
            net.busy.fetch_sub(1, Relaxed);
            let _ = timeout(Duration::from_secs(30), proto::write(&mut tx, &r.unwrap_or_else(|e| e.encode()), proto::RECORD_MAX)).await;
        });
    }
}

/// Everything that is not QUIC.
async fn packets(n: Weak<Net>, mut rx: mpsc::UnboundedReceiver<sock::Raw>) {
    while let Some((from, sock, b)) = rx.recv().await {
        let Some(n) = n.upgrade() else { return };
        if let Some(m) = b.strip_prefix(PROBE).filter(|m| m.len() == 9) {
            let mark: [u8; 8] = m[1..].try_into().unwrap();
            if !n.marks.lock().unwrap().contains_key(&mark) { continue; }
            // it came through: say so once, the way back is open too
            if m[0] == 0 { n.probe(sock, from, mark, true); }
            n.mux.route(from, sock);
            let _ = n.probes.send((from, sock, mark));
        } else if sock == 0 {
            if let Some(d) = &*n.dht.lock().unwrap() { let _ = d.send((from, b)); }
        }
    }
}
