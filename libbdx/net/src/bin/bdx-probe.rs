//! Shows what kind of router this computer is behind and whom of the others who run the probe it can reach.
//!
//!   bdx-probe [--port N] [--minutes N] [--join ADDRESS]… [--no-dht] [--no-router] [--key NUMBER] [--json]
use bdx_index::bencode::B;
use bdx_net::{router, Card, Config, Dht, Id, Net, Seg};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

const T: Duration = Duration::from_secs(5);

fn short(id: &Id) -> String { id[..4].iter().map(|b| format!("{b:02x}")).collect() }

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let (mut port, mut minutes, mut join, mut dht, mut open, mut key, mut json) = (0, 10.0, vec![], true, true, None, false);
    let mut a = std::env::args().skip(1);
    while let Some(x) = a.next() {
        let mut v = || a.next().ok_or_else(|| anyhow::anyhow!("{x} needs a value"));
        match x.as_str() {
            "--port" => port = v()?.parse()?,
            "--minutes" => minutes = v()?.parse()?,
            "--join" => join.push(v()?.parse()?),
            "--key" => key = Some(v()?.parse::<u8>()?),
            "--no-dht" => dht = false,
            "--no-router" => open = false,
            "--json" => json = true,
            _ => { eprintln!("bdx-probe [--port N] [--minutes N] [--join ADDRESS]... [--no-dht] [--no-router]"); return Ok(()); }
        }
    }
    let secret: [u8; 32] = key.map_or_else(rand::random, |k| [k; 32]);
    let n = Net::start(Config { key: ed25519_dalek::SigningKey::from_bytes(&secret), port, seg: Seg::default(), most: 800, addr: vec![], way: Default::default() })?;
    println!("node {} port {}", short(&n.id), n.port());
    if open { match router::open(n.way(), n.port()).await { Ok((a, how)) => { n.add_addr(a); println!("router: opened a port by {how}"); } Err(e) => println!("router: {e}") } }
    let d = dht.then(|| Dht::start(&n, None, vec![]));
    let end = Instant::now() + Duration::from_secs_f64(minutes * 60.0);
    let mut asked: Option<Instant> = None;
    // when each was tried last, and what came of it
    let mut tried: HashMap<Id, (Instant, bool)> = HashMap::new();
    while Instant::now() < end {
        if let Some(d) = &d {
            if asked.is_none_or(|t| t.elapsed() > Duration::from_secs(120)) {
                asked = Some(Instant::now());
                let found = d.find(*b"bdx1 probe of router", true, Duration::from_secs(8)).await;
                println!("dht: {} nodes known, {} addresses found", d.len(), found.len());
                for a in found { let n = n.clone(); tokio::spawn(async move { let _ = n.connect_to(a).await; }); }
                tokio::time::sleep(Duration::from_secs(4)).await;
            }
        }
        for a in &join { if !n.peers().iter().any(|p| p.addr() == *a) { let _ = n.connect_to(*a).await; } }
        for via in n.peers() {
            let Ok(r) = via.ask("peers", B::dict([]), T).await else { continue };
            for c in r.get("cards").and_then(|c| c.list()).unwrap_or(&[]).iter().filter_map(|c| Card::read(c).ok()) {
                if c.id == n.id || n.peer(&c.id).is_some() || tried.get(&c.id).is_some_and(|t| t.0.elapsed() < Duration::from_secs(60)) { continue; }
                let t = Instant::now();
                let r = n.connect(&c, Some(via.clone())).await;
                let (ok, how) = match &r { Ok((_, w)) => (true, format!("{w:?}")), Err(e) => (false, format!("{e:#}")) };
                tried.insert(c.id, (Instant::now(), ok));
                if json { println!("PAIR {} {} {} {:?}", short(&c.id), if ok { &how } else { "-" }, t.elapsed().as_millis(), n.nat()); }
                else { println!("{} {}: {} in {} ms", if ok { "reached" } else { "NOT reached" }, short(&c.id), how, t.elapsed().as_millis()); }
            }
        }
        tokio::time::sleep(Duration::from_millis(if json { 300 } else { 3000 })).await;
    }
    let me = n.card();
    println!("router: {:?}; IPv6: {}; connected to {}; reached {} of {} by a card", n.nat(), if me.addr.iter().any(|a| a.is_ipv6()) { "yes" } else { "no" }, n.peers().len(), tried.values().filter(|t| t.1).count(), tried.len());
    n.close();
    tokio::time::sleep(Duration::from_millis(200)).await;
    let _: Arc<Net> = n;
    Ok(())
}
