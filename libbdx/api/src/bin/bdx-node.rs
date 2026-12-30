//! Runs a node: bdx-node DIR [--limit MB] [--port N] [--mirror ADDRESS]... [--join ADDRESS]... [--no-dht] [--no-router] [--http PORT]
//! --http: the methods, RSS and Torznab on 127.0.0.1; the plugin of qBittorrent finds this node by itself then.
//! Lines of the standard input are searched for.
use bdx_node::node::*;
use std::io::BufRead;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Instant;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let mut a = std::env::args().skip(1);
    let Some(dir) = a.next().filter(|d| !d.starts_with('-')) else { anyhow::bail!("bdx-node DIR [--limit MB] [--port N] [--mirror ADDRESS]... [--join ADDRESS]... [--no-dht] [--no-router] [--http PORT]") };
    let mut http = None;
    let mut o = Options::new(dir.as_ref());
    while let Some(x) = a.next() {
        let mut v = || a.next().ok_or_else(|| anyhow::anyhow!("{x} needs a value"));
        match x.as_str() {
            "--limit" => o.rules.limit = v()?.parse::<u64>()? << 20,
            "--port" => o.port = v()?.parse()?,
            "--mirror" => o.mirrors.push((v()?, None)),
            "--join" => o.join.push(v()?.parse()?),
            "--http" => http = Some(v()?.parse::<u16>()?),
            "--no-dht" => o.dht = false,
            "--no-router" => o.open = false,
            _ => anyhow::bail!("what is {x}?"),
        }
    }
    let n = Node::start(o)?;
    if let Some(port) = http {
        let a = bdx::Api::over(n.clone(), dir.clone().into()).call("http", &serde_json::json!({ "port": port, "announce": true })).await?;
        eprintln!("{} token {}", a["address"].as_str().unwrap_or(""), a["token"].as_str().unwrap_or(""));
    }
    eprintln!("node {} port {}", n.net.id[..4].iter().map(|b| format!("{b:02x}")).collect::<String>(), n.net.port());
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    std::thread::spawn(move || { for l in std::io::stdin().lock().lines().map_while(Result::ok) { if tx.send(l).is_err() { return; } } });
    let mut tick = tokio::time::interval(std::time::Duration::from_secs(30));
    loop {
        tokio::select! {
            l = rx.recv() => {
                let Some(l) = l else { tokio::signal::ctrl_c().await?; break };
                let t = Instant::now();
                let r = n.find(&l, 50).await;
                for h in r.hits.iter().take(10) { println!("{} {:6} {}", h.ih.iter().map(|b| format!("{b:02x}")).collect::<String>(), h.peers, h.name); }
                println!("{} found{}, {:.1}% of the index checked, {} nodes asked, copy {}, {:.0?}", r.hits.len(), if r.more { " and more" } else { "" }, r.checked as f64 / 655.36, r.asked, r.whole, t.elapsed());
            }
            _ = tick.tick() => eprintln!("connected {}, known {}, router {:?}, keep {:?}, {} torrents, {} MB, fetched {}, to fetch {}", n.net.peers().len(), n.keep.known(), n.net.nat(), n.store.seg(), n.store.len(), n.store.size() >> 20, n.keep.fetched.load(Relaxed), n.keep.raw()),
            _ = tokio::signal::ctrl_c() => break,
        }
    }
    n.stop();
    Ok(())
}
