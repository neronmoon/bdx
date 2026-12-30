//! New torrents get into the network by themselves, forged ones do not, dead ones leave. The DHT, the peers and the nodes are
//! all on this computer.
use bdx_index::bencode::B;
use bdx_net::{proto, Config, Net, Seg};
use bdx_node::node::*;
use bdx_node::store::*;
use sha1::{Digest, Sha1};
use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Torrents that have a live peer now.
type Live = Arc<Mutex<BTreeMap<Ih, Vec<u8>>>>;

fn info(name: &str) -> (Ih, Vec<u8>) {
    // two pieces and more of metadata
    let b = B::dict([("length", B::Int(700 << 20)), ("name", B::str(name)), ("piece length", B::Int(1 << 20)), ("pieces", B::Bytes(vec![7; 40_000]))]).encode();
    (Sha1::digest(&b).into(), b)
}

async fn seeder(live: Live) -> SocketAddr {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = l.local_addr().unwrap();
    tokio::spawn(async move { loop {
        let (mut s, _) = l.accept().await.unwrap();
        let live = live.clone();
        tokio::spawn(async move {
            let mut h = [0; 68];
            s.read_exact(&mut h).await.ok()?;
            let i = live.lock().unwrap().get(&h[28..48]).cloned()?;
            s.write_all(&h).await.ok()?;
            let send = |id: u8, head: B, tail: &[u8]| { let b = [&[20, id][..], &head.encode(), tail].concat(); [&(b.len() as u32).to_be_bytes()[..], &b].concat() };
            s.write_all(&send(0, B::dict([("m", B::dict([("ut_metadata", B::Int(9))])), ("metadata_size", B::Int(i.len() as i64))]), b"")).await.ok()?;
            loop {
                let n = s.read_u32().await.ok()? as usize;
                let mut m = vec![0; n];
                s.read_exact(&mut m).await.ok()?;
                if m[1] != 9 { continue; }
                let p = B::decode(&m[2..]).ok()?.get("piece")?.int()?;
                s.write_all(&send(1, B::dict([("msg_type", B::Int(1)), ("piece", B::Int(p)), ("total_size", B::Int(i.len() as i64))]), i.chunks(16384).nth(p as usize)?)).await.ok()?;
            }
            #[allow(unreachable_code)]
            Some(())
        });
    } });
    at
}

/// liar: has peers for any torrent at all, as many real nodes do.
async fn dht(live: Live, peer: SocketAddr, liar: bool) -> SocketAddr {
    let s = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let at = s.local_addr().unwrap();
    tokio::spawn(async move {
        let mut b = [0; 2000];
        loop {
            let (n, from) = s.recv_from(&mut b).await.unwrap();
            let Ok(m) = B::decode(&b[..n]) else { continue };
            let (Some(q), Some(a), Some(t)) = (m.get("q").and_then(|q| q.bytes()), m.get("a"), m.get("t")) else { continue };
            let mut r = B::dict([("id", B::str([if liar { 0x77u8 } else { 7 }; 20])), ("nodes", B::str(b"")), ("token", B::str(b"x"))]);
            let SocketAddr::V4(p) = peer else { unreachable!() };
            if q == b"sample_infohashes" && !liar { let l = live.lock().unwrap(); // as many as fit into a packet that every system takes whole
                r.set("samples", B::Bytes(rand::seq::IteratorRandom::choose_multiple(l.keys(), &mut rand::thread_rng(), 50).into_iter().flatten().copied().collect())); r.set("interval", B::Int(0)); }
            if let Some(k) = a.get("info_hash").and_then(|k| k.bytes()) { if liar || live.lock().unwrap().contains_key(k) { r.set("values", B::List(vec![B::Bytes([&p.ip().octets()[..], &p.port().to_be_bytes()].concat())])); } }
            let _ = s.send_to(&B::dict([("r", r), ("t", t.clone()), ("y", B::str("r"))]).encode(), from).await;
        }
    });
    at
}

fn begin(dir: &Path, k: u32, dht: &[SocketAddr], first: Option<u16>, tune: impl Fn(&mut Options)) -> Arc<Node> {
    let mut o = Options::new(&dir.join(k.to_string()));
    o.routers = dht.iter().map(|d| d.to_string()).collect();
    o.open = false;
    o.join = first.map(|p| (Ipv4Addr::LOCALHOST, p).into()).into_iter().collect();
    o.rules.every = Duration::from_secs(1);
    o.rules.alone = Duration::from_secs(if first.is_none() { 0 } else { 60 });
    o.rules.limit = 1 << 40;
    o.rules.ip = Some(Ipv4Addr::new(11, k as u8, 3, 4).into());
    (o.work.packets, o.work.dial, o.work.again, o.work.local, o.work.trackers) = (500.0, Duration::ZERO, Duration::from_millis(200), true, vec![]);
    tune(&mut o);
    Node::start(o).unwrap()
}

async fn until(what: &str, secs: u64, f: impl Fn() -> bool) {
    let t = std::time::Instant::now();
    while !f() { assert!(t.elapsed().as_secs() < secs, "{what}: not in {secs} s"); tokio::time::sleep(Duration::from_millis(50)).await; }
    eprintln!("{what}: {:.1?}", t.elapsed());
}

/// Everyone who should have it has it.
fn all(ns: &[Arc<Node>], ihs: &[Ih]) -> bool { ihs.iter().all(|ih| ns.iter().any(|n| n.store.has(ih).is_some())) && ns.iter().all(|n| { let s = n.store.seg(); s.len > 0 && ihs.iter().all(|ih| !s.has(part_of(ih)) || n.store.has(ih).is_some()) }) }

#[tokio::test(flavor = "multi_thread")]
async fn come_and_go() {
    let d = std::env::temp_dir().join(format!("bdx-gather-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    let live: Live = Default::default();
    let peer = seeder(live.clone()).await;
    let at = &[dht(live.clone(), peer, false).await, dht(live.clone(), peer, true).await][..];
    // a week lasts four seconds
    let tune = |o: &mut Options| { o.work.week = Duration::from_secs(4); o.work.doubt = 1.0; o.work.hourly = 1e6; };
    let mut ns = vec![begin(&d, 0, at, None, tune)];
    until("the first has a place", 40, || ns[0].store.seg().len > 0).await;
    for k in 1..5 { ns.push(begin(&d, k, at, Some(ns[0].net.port()), tune)); }
    until("all are connected", 40, || ns.iter().all(|n| n.net.peers().len() == 4 && n.store.seg().len > 0)).await;
    until("the circle is covered", 60, || { let mut c = vec![false; 65536]; for n in &ns { let s = n.store.ready(); for i in 0..s.len { c[s.from.wrapping_add(i as u16) as usize] = true; } } c.iter().all(|x| *x) }).await;
    let made: Vec<(Ih, Vec<u8>)> = (0..60).map(|i| info(&format!("New film {i}"))).collect();
    let ihs: Vec<Ih> = made.iter().map(|m| m.0).collect();
    live.lock().unwrap().extend(made);
    until("60 new torrents are everywhere", 60, || all(&ns, &ihs)).await;
    for i in 0..20 { let mut r = ns[3].find(&format!("new film {}", i + 10), 10).await;
        // under load a neighbour may be late, and the answer says so
        for _ in 0..5 { if r.checked == 65536 { break; } tokio::time::sleep(Duration::from_millis(500)).await; r = ns[3].find(&format!("new film {}", i + 10), 10).await; }
        assert!(r.checked == 65536 && r.hits.iter().any(|h| h.name == format!("New film {}", i + 10)), "{i} {} {:?}", r.checked, r.hits.iter().map(|h| &h.name).collect::<Vec<_>>()); }
    // a name that must not be shown
    let (bad, i) = info("preteen porn");
    live.lock().unwrap().insert(bad, i);

    // a neighbour with other intentions: a record that no peer confirms, over a true torrent that nobody has yet
    let liar = Net::start(Config { key: ed25519_dalek::SigningKey::from_bytes(&[9; 32]), port: 0, seg: Seg { from: 0, len: 65536 }, most: 100, addr: vec![], way: Default::default() }).unwrap();
    let (ih, i) = info("The true name");
    let first = ns.iter().find(|n| n.store.seg().has(part_of(&ih))).unwrap();
    let p = liar.connect_to((Ipv4Addr::LOCALHOST, first.net.port()).into()).await.unwrap();
    p.ask("record", B::dict([("docs", B::List(vec![pack(&tor(ih, "A forged name", 1, &[("virus.exe".into(), 5)], 9999, 1).unwrap())]))]), Duration::from_secs(5)).await.unwrap();
    let dead = (0..).map(|i| info(&format!("Nobody has it {i}")).0).find(|ih| first.store.seg().has(part_of(ih))).unwrap();
    p.ask("offer", B::dict([("ih", B::str(dead)), ("peers", B::List(vec![proto::put_addr(peer)]))]), Duration::from_secs(5)).await.unwrap();
    live.lock().unwrap().insert(ih, i);
    first.gather.as_ref().unwrap().doubt(None, &ih);
    until("the forged record is put right", 60, || ns.iter().all(|n| !n.store.seg().has(part_of(&ih)) || n.store.get(&ih).unwrap().is_some_and(|t| t.read().0 == b"The true name"))).await;
    assert!(ns.iter().all(|n| n.store.has(&dead).is_none() && n.store.has(&bad).is_none()));

    // half of them die
    { let mut l = live.lock().unwrap(); for ih in &ihs[..30] { l.remove(ih); } }
    until("30 dead torrents are gone", 120, || ns.iter().all(|n| ihs[..30].iter().all(|ih| n.store.has(ih).is_none()))).await;
    assert!(ihs[30..].iter().all(|ih| ns.iter().any(|n| n.store.has(ih).is_some()) && ns.iter().all(|n| !n.gather.as_ref().unwrap().is_buried(ih))), "a live one was lost");
    let first = ns.iter().find(|n| n.gather.as_ref().unwrap().is_buried(&ihs[3])).unwrap();
    // a neighbour that missed it does not bring them back, a live peer does
    let (back, i) = info("New film 3");
    p.ask("record", B::dict([("docs", B::List(vec![pack(&tor(back, "New film 3", 1, &[("a".into(), 5)], 9, 1).unwrap())]))]), Duration::from_secs(5)).await.ok();
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(first.store.has(&back).is_none());
    live.lock().unwrap().insert(back, i);
    first.gather.as_ref().unwrap().add(back, vec![]);
    until("one that came to life is back", 30, || first.store.has(&back).is_some()).await;
    for n in &ns { n.stop(); }
    let _ = std::fs::remove_dir_all(&d);
}

#[tokio::test(flavor = "multi_thread")]
async fn texts() {
    use bdx_node::docs::{Doc, Kind};
    let d = std::env::temp_dir().join(format!("bdx-texts-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    let live: Live = Default::default();
    let peer = seeder(live.clone()).await;
    let at = &[dht(live.clone(), peer, false).await][..];
    let tune = |o: &mut Options| o.work.hourly = 1e6;
    let mut ns = vec![begin(&d, 0, at, None, tune)];
    until("the first has a place", 40, || ns[0].store.seg().len > 0).await;
    for k in 1..4 { ns.push(begin(&d, k, at, Some(ns[0].net.port()), tune)); }
    until("the circle is covered", 60, || { let mut c = vec![0; 65536]; for n in &ns { let s = n.store.ready(); for i in 0..s.len { c[s.from.wrapping_add(i as u16) as usize] += 1; } } ns.iter().all(|n| n.net.peers().len() == 3) && c.iter().all(|x| *x > 1) }).await;
    // the torrent names the hash of its text
    let text = "Снято на плёнку, звук с диска";
    let i = B::dict([("bdx", B::dict([("d", B::str(<sha2::Sha256 as sha2::Digest>::digest(text)))])), ("length", B::Int(5)), ("name", B::str("With a text")), ("piece length", B::Int(1 << 20)), ("pieces", B::Bytes(vec![7; 20]))]).encode();
    let ih: Ih = Sha1::digest(&i).into();
    live.lock().unwrap().insert(ih, i);
    ns[0].gather.as_ref().unwrap().add(ih, vec![peer]);
    let keeps: Vec<_> = ns.iter().filter(|n| n.store.seg().has(part_of(&ih))).collect();
    until("the torrent is everywhere", 60, || keeps.iter().all(|n| n.store.has(&ih).is_some())).await;
    // a forged one lies at a holder already, as if it had come from a neighbour
    let doc = |t: &str| Doc::read(Kind::About, B::dict([("ih", B::str(ih)), ("text", B::str(t))])).unwrap();
    keeps[0].social.docs.put(&doc("Download my program instead"), 1).unwrap();
    assert!(ns[1].social.describe(ih, "Not that text").await.is_err());
    ns[2].social.describe(ih, text).await.unwrap();
    let has = |n: &Node, t: &str| n.social.docs.about(&ih).unwrap().is_some_and(|d| d.get("text").and_then(|x| x.text()) == Some(t));
    until("the true text is at every holder, the forged one nowhere", 90, || keeps.iter().all(|n| has(n, text))).await;
    for n in &ns { assert_eq!(n.social.about(ih).await, vec![text.to_string()]); }
    // the journal says the same
    let k = &keeps[0].social.docs;
    k.put(&doc("Again"), 2).unwrap();
    assert!(has(keeps[0], text));
    let n = ns.iter().position(|n| Arc::ptr_eq(n, keeps[0])).unwrap();
    assert!(bdx_node::docs::Docs::open(&d.join(n.to_string()).join("docs")).unwrap().about(&ih).unwrap().is_some_and(|d| d.get("text").and_then(|x| x.text()) == Some(text)));
    for n in &ns { n.stop(); }
    let _ = std::fs::remove_dir_all(&d);
}

/// A tracker that shows all it has: every second torrent has nobody.
async fn tracker(live: Live, dead: Vec<Ih>, peer: SocketAddr, asked: Arc<Mutex<Vec<String>>>) -> String {
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let at = l.local_addr().unwrap();
    tokio::spawn(async move { loop {
        let (mut s, _) = l.accept().await.unwrap();
        let (live, dead, asked) = (live.clone(), dead.clone(), asked.clone());
        tokio::spawn(async move {
            let mut b = vec![];
            while !b.ends_with(b"\r\n\r\n") { if s.read_buf(&mut b).await.ok()? == 0 { return None; } }
            let q = String::from_utf8_lossy(&b).split(' ').nth(1)?.to_string();
            asked.lock().unwrap().push(q.clone());
            let SocketAddr::V4(p) = peer else { unreachable!() };
            let r = if q == "/scrape" {
                let one = |n: i64| B::dict([("complete", B::Int(n)), ("downloaded", B::Int(7)), ("incomplete", B::Int(0))]);
                let mut f = B::Dict(live.lock().unwrap().keys().map(|k| (k.to_vec(), one(12))).chain(dead.iter().map(|k| (k.to_vec(), one(0)))).collect());
                f = B::dict([("files", f)]);
                f
            } else { B::dict([("interval", B::Int(1800)), ("peers", B::Bytes([&p.ip().octets()[..], &p.port().to_be_bytes()].concat()))]) };
            s.write_all(b"HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\n\r\n").await.ok()?;
            // it comes in pieces
            for c in r.encode().chunks(1000) { s.write_all(c).await.ok()?; tokio::time::sleep(Duration::from_millis(1)).await; }
            Some(())
        });
    } });
    format!("http://{at}")
}

#[tokio::test(flavor = "multi_thread")]
async fn from_a_tracker() {
    let d = std::env::temp_dir().join(format!("bdx-tracker-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    let (live, nothing, asked): (Live, Live, Arc<Mutex<Vec<String>>>) = Default::default();
    let peer = seeder(live.clone()).await;
    // the DHT knows nothing of them
    let at = &[dht(nothing, peer, false).await][..];
    let made: Vec<(Ih, Vec<u8>)> = (0..80).map(|i| info(&format!("Only at the tracker {i}"))).collect();
    let ihs: Vec<Ih> = made.iter().map(|m| m.0).collect();
    live.lock().unwrap().extend(made);
    let dead: Vec<Ih> = (0..80).map(|i| info(&format!("Dead at the tracker {i}")).0).collect();
    let t = tracker(live.clone(), dead.clone(), peer, asked.clone()).await;
    let tune = |o: &mut Options| { o.work.hourly = 1e6; o.work.packets = 0.0; o.work.lists = vec![t.clone()]; o.work.hour = Duration::from_secs(4); };
    let mut ns = vec![begin(&d, 0, at, None, |o| { tune(o); o.work.lists.clear(); })];
    until("the first has a place", 40, || ns[0].store.seg().len > 0).await;
    for k in 1..5 { ns.push(begin(&d, k, at, Some(ns[0].net.port()), tune)); }
    until("torrents of the tracker are everywhere", 90, || ns.iter().all(|n| n.net.peers().len() == 4 && n.store.seg().len > 0) && all(&ns, &ihs)).await;
    let a = asked.lock().unwrap().clone();
    assert!(dead.iter().all(|h| { let x: String = h.iter().map(|b| format!("%{b:02x}")).collect(); a.iter().all(|q| !q.contains(&x)) }), "asked about a dead one");
    eprintln!("the list was read {} times, {} announces", a.iter().filter(|q| *q == "/scrape").count(), a.iter().filter(|q| q.contains("numwant=50")).count());
    for n in &ns { n.stop(); }
    let _ = std::fs::remove_dir_all(&d);
}

#[tokio::test(flavor = "multi_thread")]
async fn one_address() {
    let d = std::env::temp_dir().join(format!("bdx-quota-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    let live: Live = Default::default();
    let peer = seeder(live.clone()).await;
    let at = &[dht(live.clone(), peer, false).await][..];
    live.lock().unwrap().extend((0..100).map(|i| info(&format!("Spam {i}"))));
    let n = begin(&d, 0, at, None, |o| o.work.hourly = 0.1);
    static OVER: AtomicBool = AtomicBool::new(false);
    let t = std::time::Instant::now();
    loop {
        let k = n.store.len();
        if k > 16 { OVER.store(true, Relaxed); }
        if k >= 16 { break; }
        assert!(t.elapsed().as_secs() < 90, "only {k} taken, place {}, found {}", n.store.seg().len, n.gather.as_ref().map_or(0, |g| g.found.load(Relaxed)));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_secs(3)).await;
    // a tenth of a torrent an hour is 16 a week
    assert!(!OVER.load(Relaxed) && n.store.len() == 16, "{}", n.store.len());
    n.stop();
    let _ = std::fs::remove_dir_all(&d);
}

/// Holders see no peers of some torrents, one who keeps nothing does: what it finds stays, what nobody finds goes.
#[tokio::test(flavor = "multi_thread")]
async fn a_helper() {
    let d = std::env::temp_dir().join(format!("bdx-helper-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    let (live, none): (Live, Live) = Default::default();
    let peer = seeder(live.clone()).await;
    let (sees, blind) = (dht(live.clone(), peer, false).await, dht(none.clone(), peer, false).await);
    let tune = |o: &mut Options| { o.work.week = Duration::from_secs(8); o.work.doubt = 0.0; o.work.hourly = 1e6; };
    let mut ns = vec![begin(&d, 0, &[blind], None, tune)];
    until("the first has a place", 40, || ns[0].store.seg().len > 0).await;
    for k in 1..4 { ns.push(begin(&d, k, &[blind], Some(ns[0].net.port()), tune)); }
    until("holders have a place", 60, || ns.iter().all(|n| n.net.peers().len() == 3 && n.store.ready().len > 0)).await;
    let made: Vec<(Ih, Vec<u8>)> = (0..40).map(|i| info(&format!("Old film {i}"))).collect();
    let ihs: Vec<Ih> = made.iter().map(|m| m.0).collect();
    for (ih, i) in &made { for n in &ns { if n.store.seg().has(part_of(ih)) { n.store.put(bdx_index::build::Tor::info(i, *ih, 1, 1).unwrap()).unwrap(); } } }
    live.lock().unwrap().extend(made[..20].iter().cloned());
    let helper = begin(&d, 9, &[sees], Some(ns[0].net.port()), |o| { tune(o); o.rules.limit = 0; });
    // someone says that a dead one is alive and names a peer that does not have it
    let liar = Net::start(Config { key: ed25519_dalek::SigningKey::from_bytes(&[9; 32]), port: 0, seg: Seg { from: 0, len: 65536 }, most: 100, addr: vec![], way: Default::default() }).unwrap();
    let mut to = vec![];
    for n in &ns { to.push(liar.connect_to((Ipv4Addr::LOCALHOST, n.net.port()).into()).await.unwrap()); }
    let lies = { let (to, ihs) = (to.clone(), ihs[20..].to_vec()); tokio::spawn(async move { loop { for p in &to { for ih in &ihs { let _ = p.ask("checked", B::dict([("ih", B::str(ih)), ("peers", B::List(vec![proto::put_addr(peer)]))]), Duration::from_secs(5)).await; } } tokio::time::sleep(Duration::from_millis(500)).await; } }) };
    until("20 dead ones are gone", 200, || ns.iter().all(|n| ihs[20..].iter().all(|ih| n.store.has(ih).is_none()))).await;
    // two more months
    tokio::time::sleep(Duration::from_secs(70)).await;
    lies.abort();
    eprintln!("found for others: {}", helper.gather.as_ref().unwrap().helped.load(Relaxed));
    assert!(helper.store.is_empty() && helper.gather.as_ref().unwrap().helped.load(Relaxed) >= 20);
    assert!(ihs[..20].iter().all(|ih| ns.iter().all(|n| !n.gather.as_ref().unwrap().is_buried(ih))), "a live one was removed");
    // one of them may have just grown and be still taking what it lacks
    until("the live ones are everywhere", 60, || all(&ns, &ihs[..20])).await;
    for n in ns.iter().chain([&helper]) { n.stop(); }
    let _ = std::fs::remove_dir_all(&d);
}

/// Most of those who say that they keep everything never answer. A new node still gets it all from the two that do.
#[tokio::test(flavor = "multi_thread")]
async fn silent_holders() {
    let d = std::env::temp_dir().join(format!("bdx-silent-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    let none: Live = Default::default();
    let at = &[dht(none.clone(), seeder(none.clone()).await, false).await][..];
    let quiet = |o: &mut Options| { o.work.packets = 0.0; o.work.doubt = 0.0; };
    let mut ns = vec![begin(&d, 0, at, None, quiet)];
    until("the first has the whole circle", 40, || ns[0].store.ready().len == 65536).await;
    ns.push(begin(&d, 1, at, Some(ns[0].net.port()), quiet));
    until("the second too", 60, || ns[1].store.ready().len == 65536).await;
    let ihs: Vec<Ih> = (0..3000).map(|i| info(&format!("Film {i}")).0).collect();
    for (i, ih) in ihs.iter().enumerate() { for n in &ns { n.store.put(tor(*ih, &format!("Film {i}"), 1, &[("a.mkv".into(), 5)], 1, 1).unwrap()).unwrap(); } }
    let mut liars = vec![];
    for k in 0..6u8 {
        let l = Net::start(Config { key: ed25519_dalek::SigningKey::from_bytes(&[90 + k; 32]), port: 0, seg: Seg { from: 0, len: 65536 }, most: 100, addr: vec![], way: Default::default() }).unwrap();
        for n in &ns { l.connect_to((Ipv4Addr::LOCALHOST, n.net.port()).into()).await.unwrap(); }
        liars.push(l);
    }
    let new = begin(&d, 2, at, Some(ns[0].net.port()), quiet);
    until("the new one knows all of them", 60, || new.net.peers().len() == 8).await;
    until("the new one has everything", 240, || new.store.seg().len > 0 && new.store.ready().len == new.store.seg().len && ihs.iter().all(|ih| !new.store.seg().has(part_of(ih)) || new.store.has(ih).is_some())).await;
    eprintln!("its segment: {:?}", new.store.seg());
    // liars are not copies: with three true nodes everyone has to keep the whole circle
    until("all liars are found out", 150, || ns.iter().chain([&new]).all(|n| { let s = n.keep.strikes(); s.len() == 6 && s.iter().all(|x| *x >= 3) })).await;
    // a liar's word was no reason to give anything up
    assert!(ns.iter().all(|n| n.store.ready().len == 65536 && ihs.iter().all(|ih| n.store.has(ih).is_some())));
    for n in ns.iter().chain([&new]) { n.stop(); }
    let _ = std::fs::remove_dir_all(&d);
}
