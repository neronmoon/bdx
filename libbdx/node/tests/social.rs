//! Releases, subscriptions and chats among eight nodes on this computer.
use bdx_index::bencode::B;
use bdx_node::docs::Kind;
use bdx_node::node::*;
use bdx_node::release::{hide, Cond, Msg, Op, Release, Want};
use bdx_node::social::*;
use bdx_node::store::*;
use ed25519_dalek::SigningKey;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

const SEEDED: Ih = [0x42; 20];

/// Knows one peer, at this computer, of one torrent.
async fn dht() -> SocketAddr {
    let s = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let at = s.local_addr().unwrap();
    tokio::spawn(async move { let mut b = [0; 2000]; loop {
        let (n, from) = s.recv_from(&mut b).await.unwrap();
        let Ok(m) = B::decode(&b[..n]) else { continue };
        let (Some(a), Some(t)) = (m.get("a"), m.get("t")) else { continue };
        let mut r = B::dict([("id", B::str([7u8; 20])), ("nodes", B::str(b"")), ("token", B::str(b"x"))]);
        if a.get("info_hash").and_then(|k| k.bytes()) == Some(&SEEDED) { r.set("values", B::List(vec![B::Bytes(vec![127, 0, 0, 1, 9, 9])])); }
        let _ = s.send_to(&B::dict([("r", r), ("t", t.clone()), ("y", B::str("r"))]).encode(), from).await;
    } });
    at
}

fn begin(dir: &Path, k: u32, dht: SocketAddr, first: Option<u16>) -> Arc<Node> {
    let mut o = Options::new(&dir.join(k.to_string()));
    (o.routers, o.open) = (vec![dht.to_string()], false);
    o.join = first.map(|p| (Ipv4Addr::LOCALHOST, p).into()).into_iter().collect();
    (o.rules.every, o.rules.alone) = (Duration::from_secs(1), Duration::from_secs(if first.is_none() { 0 } else { 60 }));
    // enough for more than half of the circle
    o.rules.limit = 500_000 * 40_000;
    (o.rules.day, o.rules.calm) = (Duration::from_secs(2), Duration::from_millis(200));
    o.rules.ip = Some(Ipv4Addr::new(11, k as u8, 3, 4).into());
    (o.work.packets, o.work.local, o.work.trackers) = (0.0, true, vec![]);
    Node::start(o).unwrap()
}

async fn until(what: &str, secs: u64, f: impl Fn() -> bool) {
    let t = Instant::now();
    while !f() { assert!(t.elapsed().as_secs() < secs, "{what}: not in {secs} s"); tokio::time::sleep(Duration::from_millis(20)).await; }
    eprintln!("{what}: {:.1?}", t.elapsed());
}

fn covered(ns: &[Arc<Node>]) -> bool { let mut c = vec![0; 65536]; for n in ns { let s = n.store.ready(); for i in 0..s.len { c[s.from.wrapping_add(i as u16) as usize] += 1; } } c.iter().all(|x| *x >= 2) }

fn card(k: &SigningKey, v: i64, title: &str, res: &str, n: u8) -> Release {
    let f = B::dict([("kind", B::str("series")), ("res", B::str(res)), ("title", B::str(title))]);
    Release::make(k, 1, v, now() as i64, f, B::dict([]), (0..n).map(|i| B::dict([("ih", B::str([SEEDED[0] + i; 20])), ("name", B::str(format!("Episode {}", i + 1)))])).collect()).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn releases_and_chats() {
    let d = std::env::temp_dir().join(format!("bdx-social-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    let at = dht().await;
    let mut ns = vec![begin(&d, 0, at, None)];
    until("the first has a place", 10, || ns[0].store.seg().len > 0).await;
    let port = ns[0].net.port();
    for k in 1..8 { ns.push(begin(&d, k, at, Some(port))); }
    let ready = || covered(&ns) && ns.iter().all(|n| n.net.peers().len() == 7);
    for _ in 0..600 { if ready() { break; } tokio::time::sleep(Duration::from_millis(100)).await; }
    assert!(ready(), "{:?}", ns.iter().map(|n| (n.net.peers().len(), n.store.seg(), n.store.ready())).collect::<Vec<_>>());

    // subscriptions: words with a condition, an author, words of torrents
    let me = SigningKey::from_bytes(&[3; 32]);
    let mut news = ns[7].social.events.subscribe();
    let w = Want { conds: vec![Cond { field: "res".into(), op: Op::Least, value: B::str("1080p") }], ..Want::text("harry potter") };
    let words = ns[7].social.subscribe(Topic::Releases(w.clone()));
    let torrents = ns[7].social.subscribe(Topic::Torrents(bdx_index::vary::written("harry potter")));
    tokio::time::sleep(Duration::from_secs(1)).await;
    let mut next = async |what: &str| { let t = Instant::now(); let e = tokio::time::timeout(Duration::from_secs(10), news.recv()).await.unwrap_or_else(|_| panic!("{what}: nothing came")).unwrap(); eprintln!("{what}: {:.1?}", t.elapsed()); e };
    let first = card(&me, 1, "Harry Potter", "1080p", 1);
    ns[1].social.publish(first.clone()).await.unwrap();
    let e = next("news of a release").await;
    assert!(e.sid == words && matches!(&e.news, News::Release(r) if r.v == 1));
    // too poor a picture for that subscription
    let mut other = SigningKey::from_bytes(&[4; 32]);
    ns[2].social.publish(card(&other, 1, "Harry Potter", "720p", 1)).await.unwrap();
    ns[3].social.publish(card(&me, 2, "Harry Potter", "1080p", 2)).await.unwrap();
    let e = next("a new episode").await;
    assert!(matches!(&e.news, News::Release(r) if r.v == 2 && r.items.len() == 2), "{e:?}");
    // an old version does not come over the new one, a forged one does not come at all
    assert!(ns[4].social.publish(first).await.is_err());
    let r = ns[5].social.release(e_id(&e)).await.unwrap();
    assert_eq!(r.v, 2);
    let (v, checked) = ns[6].social.find(&w, 10).await;
    assert_eq!((v.len(), v[0].v, checked), (1, 2, 65536));
    assert_eq!(ns[6].social.find(&Want { item: Some(SEEDED), ..Default::default() }, 10).await.0.len(), 2);
    // everyone who should have it has it
    until("all holders have the new version", 20, || ns.iter().all(|n| !n.store.seg().has(part_of(&r.id)) || n.social.docs.release(&r.id).unwrap().is_some_and(|r| r.v == 2))).await;

    // a torrent
    let t = tor([0x99; 20], "Harry Potter 2160p", 1 << 20, &[("a.mkv".into(), 5)], 3, 1).unwrap();
    for n in ns.iter().filter(|n| n.store.ready().has(part_of(&t.ih))) { n.store.put(t.clone()).unwrap(); }
    let e = next("news of a torrent").await;
    assert!(e.sid == torrents && matches!(&e.news, News::Torrent(h) if h.ih == t.ih));

    // the chat of the release
    let chat = ns[7].social.subscribe(Topic::Chat(r.id));
    tokio::time::sleep(Duration::from_secs(1)).await;
    other = SigningKey::from_bytes(&[5; 32]);
    let m = Msg::make(&other, r.id, Some(SEEDED), now() as i64, "no sound in the second episode").unwrap();
    ns[2].social.say(m.clone()).await.unwrap();
    let e = next("a message").await;
    assert!(e.sid == chat && matches!(&e.news, News::Msg(x) if x.id == m.id));
    assert_eq!(ns[5].social.chat(r.id).await.iter().map(|x| (x.0.id, x.1)).collect::<Vec<_>>(), vec![(m.id, false)]);
    // nobody shares this one, so nobody may write; the author of the release always may
    assert!(ns[2].social.say(Msg::make(&other, r.id, Some([0x43; 20]), 1, "I have not got it").unwrap()).await.is_err());
    assert!(ns[2].social.say(Msg::make(&other, r.id, None, 1, "nor this").unwrap()).await.is_err());
    ns[3].social.say(Msg::make(&me, r.id, None, now() as i64 + 1, "fixed").unwrap()).await.unwrap();
    // only the author hides
    assert!(ns[2].social.mark(Kind::Hide, hide(&other, r.id, m.id, true, 1)).await.is_err());
    ns[3].social.mark(Kind::Hide, hide(&me, r.id, m.id, true, 1)).await.unwrap();
    assert_eq!(ns[5].social.chat(r.id).await.iter().map(|x| (&x.0.text[..], x.1)).collect::<Vec<_>>(), vec![("no sound in the second episode", true), ("fixed", false)]);
    ns[3].social.mark(Kind::Hide, hide(&me, r.id, m.id, false, 2)).await.unwrap();
    assert!(!ns[5].social.chat(r.id).await[0].1);

    // what came while the computer was off
    ns.pop().unwrap().stop();
    ns[1].social.publish(card(&me, 3, "Harry Potter", "1080p", 3)).await.unwrap();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let n = begin(&d, 7, at, Some(port));
    until("missed news", 30, || n.social.since(0).iter().any(|e| e.sid == words && matches!(&e.news, News::Release(r) if r.v == 3))).await;
    assert_eq!(n.social.subscriptions().len(), 3);
    n.social.unsubscribe(words);
    assert_eq!(n.social.subscriptions().len(), 2);
    n.stop();
    for n in &ns { n.stop(); }
    let _ = std::fs::remove_dir_all(&d);
}

fn e_id(e: &Event) -> Ih { let News::Release(r) = &e.news else { panic!() }; r.id }
