//! seed DIR: a node's folder with the whole circle and a few invented torrents, for the tests.
use bdx_node::node::*;
use std::time::Duration;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut o = Options::new(std::env::args().nth(1).expect("seed DIR").as_ref());
    (o.dht, o.open, o.rules.alone, o.rules.limit) = (false, false, Duration::ZERO, 1 << 40);
    // the place grows step by step
    (o.rules.every, o.rules.day, o.rules.calm) = (Duration::from_millis(200), Duration::from_millis(200), Duration::from_millis(50));
    let n = Node::start(o)?;
    for _ in 0..1200 { if n.store.ready().len == 65536 { break; } tokio::time::sleep(Duration::from_millis(50)).await; }
    anyhow::ensure!(n.store.ready().len == 65536, "no place: {:?}", n.store.ready());
    for (i, name) in ["Big Buck Bunny 1080p", "Big Buck Bunny 720p", "Sintel <2010> & friends", "Гарри Поттер 1"].iter().enumerate() {
        let files = [(format!("{name}.mkv"), 700_000_000 + i as u64), ("cover.jpg".to_string(), 90_000)];
        n.store.put(bdx_node::store::tor([(i * 60 + 1) as u8; 20], name, 1 << 20, &files, 10 - i as u32, 1_798_550_000)?)?;
    }
    n.store.sync()?;
    n.stop();
    Ok(())
}
