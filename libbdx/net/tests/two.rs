use bdx_index::bencode::B;
use bdx_net::{Config, Net, Refusal, Seg, Way};
use std::sync::Arc;
use std::time::Duration;

fn node(k: u8, most: usize) -> Arc<Net> {
    Net::start(Config { key: ed25519_dalek::SigningKey::from_bytes(&[k; 32]), port: 0, seg: Seg { from: k as u16 * 1000, len: 1000 }, most, addr: vec![], way: Default::default() }).unwrap()
}
fn at(n: &Net) -> std::net::SocketAddr { ([127, 0, 0, 1], n.port()).into() }
const T: Duration = Duration::from_secs(5);

#[tokio::test(flavor = "multi_thread")]
async fn talk() {
    let (a, b, c) = (node(1, 10), node(2, 10), node(3, 10));
    b.serve(Arc::new(|p, b| Box::pin(async move { match b.get("q").unwrap().text() { Some("echo") => Ok(B::dict([("x", b.get("x").cloned().unwrap()), ("who", B::str(p.id))])), _ => Err(Refusal::Limit(7)) } })));
    let p = a.connect_to(at(&b)).await.unwrap();
    assert_eq!((p.id, p.card().seg.from), (b.id, 2000));
    let r = p.ask("echo", B::dict([("x", B::Bytes(vec![9; 900_000]))]), T).await.unwrap();
    assert_eq!((r.get("x").unwrap().bytes().unwrap().len(), r.get("who").unwrap().bytes().unwrap()), (900_000, &a.id[..]));
    assert_eq!(p.ask("other", B::dict([]), T).await.unwrap_err().downcast::<Refusal>().unwrap(), Refusal::Limit(7));
    // a moved segment reaches the neighbours
    a.set_seg(Seg { from: 7, len: 70 });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(b.peer(&a.id).unwrap().card().seg, Seg { from: 7, len: 70 });
    // c learns about b from a and gets there
    let v = c.connect_to(at(&a)).await.unwrap();
    let cards = v.ask("peers", B::dict([("part", B::Int(2500))]), T).await.unwrap();
    let card = bdx_net::Card::read(&cards.get("cards").unwrap().list().unwrap()[0]).unwrap();
    assert_eq!(card.id, b.id);
    let (p, _) = c.connect(&card, Some(v.clone())).await.unwrap();
    assert_eq!(p.id, b.id);
    // without any address the neighbour introduces them
    let d = node(4, 10);
    let v = d.connect_to(at(&a)).await.unwrap();
    let (p, way) = d.connect(&bdx_net::Card { id: c.id, addr: vec![], seg: Seg::default() }, Some(v)).await.unwrap();
    assert_eq!((p.id, way), (c.id, Way::Met));
    assert!(d.connect(&bdx_net::Card { id: [9; 32], addr: vec![at(&a)], seg: Seg::default() }, None).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn both_at_once() {
    for k in 0..10 {
        let (a, b) = (node(10 + k, 10), node(40 + k, 10));
        let (x, y) = tokio::join!(a.connect_to(at(&b)), b.connect_to(at(&a)));
        x.unwrap();
        y.unwrap();
        tokio::time::sleep(Duration::from_millis(3500)).await;
        let (p, q) = (a.peer(&b.id).unwrap(), b.peer(&a.id).unwrap());
        assert!(p.ours != q.ours, "each kept its own connection");
        a.close();
        b.close();
        if k > 2 { break; }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn full_and_foreign_packets() {
    let (a, b, c) = (node(5, 1), node(6, 10), node(7, 10));
    let mut dht = a.take_dht();
    b.connect_to(at(&a)).await.unwrap();
    assert!(c.connect_to(at(&a)).await.is_err());
    c.send_dht(at(&a), b"d1:ad2:id20:abcdefghij0123456789e1:q4:ping1:t2:aa1:y1:qe").unwrap();
    assert!(tokio::time::timeout(T, dht.recv()).await.unwrap().unwrap().1.starts_with(b"d1:ad2:id"));
    // garbage does not hurt
    for i in 0..200u32 { c.send_dht(at(&a), &(0..i).map(|x| (x * 31 + i * 7) as u8).collect::<Vec<_>>()).unwrap(); }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(b.peer(&a.id).unwrap().ask("peers", B::dict([]), T).await.is_ok());
}
