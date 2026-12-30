//! Shows what kind of router this computer is behind and whom of the others who run the probe it can reach.
//! At the end prints a short report to send to whoever asked for it: no addresses and no lasting identity in it.
//!
//!   bdx-probe [--port N] [--minutes N] [--join ADDRESS]… [--no-dht] [--no-router] [--key NUMBER] [--json]
use bdx_index::bencode::B;
use bdx_net::{router, Config, Card, Dht, Id, Nat, Net, Seg, Way};
use std::collections::{BTreeMap, HashMap};
use std::io::IsTerminal;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const T: Duration = Duration::from_secs(5);

fn short(id: &Id) -> String { id[..4].iter().map(|b| format!("{b:02x}")).collect() }

/// What came of one other person.
#[derive(Default)]
struct Other { how: Option<&'static str>, ms: Option<u128> }

#[derive(Default)]
struct Seen { others: BTreeMap<Id, Other>, opened: Option<&'static str>, dht: usize, found: usize, answered: usize }

impl Seen {
    fn reached(&mut self, id: Id, how: &'static str, ms: Option<u128>) {
        let o = self.others.entry(id).or_default();
        if o.how.is_none() { (o.how, o.ms) = (Some(how), ms); }
    }

    fn report(&self, nat: Nat, v6: bool, ran: Duration) -> String {
        let ok = self.others.values().filter(|o| o.how.is_some()).count();
        let mut hows: BTreeMap<&str, usize> = BTreeMap::new();
        for h in self.others.values().filter_map(|o| o.how) { *hows.entry(h).or_default() += 1; }
        let mut ms: Vec<u128> = self.others.values().filter_map(|o| o.ms).collect();
        ms.sort();
        let list = |yes: bool| { let v: Vec<String> = self.others.iter().filter(|(_, o)| o.how.is_some() == yes).map(|(i, _)| short(i)).collect(); if v.is_empty() { "-".into() } else { v.join(" ") } };
        let kind = match nat { Nat::Unknown => "not known (it takes two others to tell)", Nat::Open => "open: anyone can connect", Nat::Cone => "usual: one port for everyone", Nat::Symmetric => "difficult: a new port for everyone" };
        let mut s = format!("version:    {} {} {}\n", env!("CARGO_PKG_VERSION"), std::env::consts::OS, std::env::consts::ARCH);
        s += &format!("ran:        {:.1} min\n", ran.as_secs_f64() / 60.0);
        s += &format!("router:     {kind}\n");
        s += &format!("port:       {}\n", self.opened.map_or("not opened by the router".into(), |h| format!("opened by {h}")));
        s += &format!("IPv6:       {}\n", if v6 { "yes" } else { "no" });
        s += &format!("DHT:        {} nodes; {} addresses found, {} answered\n", self.dht, self.found, self.answered);
        s += &format!("reached:    {ok} of {}\n", self.others.len());
        if !hows.is_empty() { s += &format!("how:        {}\n", hows.iter().map(|(h, n)| format!("{h} {n}")).collect::<Vec<_>>().join(", ")); }
        if !ms.is_empty() { s += &format!("time:       {} ms usual, {} ms longest\n", ms[ms.len() / 2], ms[ms.len() - 1]); }
        s += &format!("yes:        {}\nno:         {}\n", list(true), list(false));
        s
    }
}

fn name(w: Way) -> &'static str { match w { Way::V6 => "IPv6", Way::Direct => "direct", Way::Met => "introduced", Way::Guessed => "guessed port" } }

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
    if !json {
        println!("Checks whether this computer can connect to others who run bdx-probe now.");
        println!("They see your IP address, as in any torrent. It takes {minutes} minutes; Ctrl+C ends it sooner, with a report.\n");
    }
    println!("node {} port {}", short(&n.id), n.port());
    let began = Instant::now();
    let seen = Arc::new(Mutex::new(Seen::default()));
    tokio::select! {
        r = work(&n, &seen, Duration::from_secs_f64(minutes * 60.0), join, dht, open, json) => r?,
        _ = tokio::signal::ctrl_c() => println!(),
    }
    let v6 = n.card().addr.iter().any(|a| a.is_ipv6() && bdx_net::global(a.ip()));
    if json {
        let s = seen.lock().unwrap();
        println!("router: {:?}; IPv6: {}; reached {} of {}", n.nat(), if v6 { "yes" } else { "no" }, s.others.values().filter(|o| o.how.is_some()).count(), s.others.len());
    } else {
        println!("\nCopy everything between the lines and send it to whoever asked you to run this.\nThere are no addresses in it. Please add the name of your internet provider.\n");
        println!("----- bdx-probe {} -----\n{}----- end -----", short(&n.id), seen.lock().unwrap().report(n.nat(), v6, began.elapsed()));
    }
    n.close();
    tokio::time::sleep(Duration::from_millis(200)).await;
    // started by a double click, the window would close together with the report
    if cfg!(windows) && !json && std::io::stdin().is_terminal() { println!("\nPress Enter to close."); let _ = std::io::stdin().read_line(&mut String::new()); }
    Ok(())
}

async fn work(n: &Arc<Net>, seen: &Arc<Mutex<Seen>>, long: Duration, join: Vec<std::net::SocketAddr>, dht: bool, open: bool, json: bool) -> anyhow::Result<()> {
    let end = Instant::now() + long;
    if open { match router::open(n.way(), n.port()).await { Ok((a, how)) => { n.add_addr(a); seen.lock().unwrap().opened = Some(how); println!("router: opened a port by {how}"); } Err(e) => println!("router: {e}") } }
    let d = dht.then(|| Dht::start(n, None, vec![]));
    let mut asked: Option<Instant> = None;
    let mut found_all = std::collections::HashSet::new();
    // when each was tried last
    let mut tried: HashMap<Id, Instant> = HashMap::new();
    while Instant::now() < end {
        if let Some(d) = &d {
            // more often while there is nobody: the others may have started later
            let pause = if seen.lock().unwrap().others.is_empty() { 30 } else { 120 };
            if asked.is_none_or(|t| t.elapsed() > Duration::from_secs(pause)) {
                asked = Some(Instant::now());
                let mut found = d.find(*b"bdx1 probe of router", true, Duration::from_secs(8)).await;
                let mine = n.card().addr;
                found.retain(|a| !mine.contains(a));
                println!("dht: {} nodes known, {} addresses found", d.len(), found.len());
                found_all.extend(found.iter().copied());
                { let mut s = seen.lock().unwrap(); s.dht = s.dht.max(d.len()); s.found = found_all.len(); }
                for a in found {
                    let (n, seen) = (n.clone(), seen.clone());
                    tokio::spawn(async move {
                        let t = Instant::now();
                        if let Ok(p) = n.connect_to(a).await { let mut s = seen.lock().unwrap(); s.answered += !s.others.get(&p.id).is_some_and(|o| o.how.is_some()) as usize; s.reached(p.id, "direct", Some(t.elapsed().as_millis())); }
                    });
                }
                tokio::time::sleep(Duration::from_secs(4)).await;
            }
        }
        for a in &join { if !n.peers().iter().any(|p| p.addr() == *a) { let _ = n.connect_to(*a).await; } }
        for via in n.peers() {
            seen.lock().unwrap().reached(via.id, if via.ours { "direct" } else { "came to us" }, None);
            let Ok(r) = via.ask("peers", B::dict([]), T).await else { continue };
            for c in r.get("cards").and_then(|c| c.list()).unwrap_or(&[]).iter().filter_map(|c| Card::read(c).ok()) {
                if c.id == n.id || n.peer(&c.id).is_some() || tried.get(&c.id).is_some_and(|t| t.elapsed() < Duration::from_secs(60)) { continue; }
                let t = Instant::now();
                seen.lock().unwrap().others.entry(c.id).or_default();
                let r = n.connect(&c, Some(via.clone())).await;
                let ms = t.elapsed().as_millis();
                if let Ok((_, w)) = &r { seen.lock().unwrap().reached(c.id, name(*w), Some(ms)); }
                tried.insert(c.id, Instant::now());
                match &r {
                    _ if json => println!("PAIR {} {} {ms} {:?}", short(&c.id), r.as_ref().map_or("-".into(), |x| format!("{:?}", x.1)), n.nat()),
                    Ok((_, w)) => println!("reached {}: {} in {ms} ms", short(&c.id), name(*w)),
                    Err(e) => println!("NOT reached {}: {e:#}", short(&c.id)),
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(if json { 300 } else { 3000 })).await;
    }
    Ok(())
}
