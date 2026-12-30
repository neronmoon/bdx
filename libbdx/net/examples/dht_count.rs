//! How many torrents only look alive because nodes of the DHT name peers for any hash: infohashes on stdin, one a line ->
//! infohash, peers named, peers named by nodes that passed the decoy check ("-": the DHT did not answer).
//!   dht_count [at once] < list > out.tsv
use bdx_net::{Config, Dht, Net, Seg};
use std::{sync::Arc, time::Duration};

#[tokio::main]
async fn main() {
    let at_once = std::env::args().nth(1).and_then(|n| n.parse().ok()).unwrap_or(8);
    let net = Net::start(Config { key: ed25519_dalek::SigningKey::from_bytes(&rand::random()), port: 0, seg: Seg { from: 0, len: 0 }, most: 10, addr: vec![], way: Default::default() }).unwrap();
    let dht = Dht::start(&net, None, vec![]);
    tokio::time::sleep(Duration::from_secs(10)).await;
    eprintln!("{} nodes", dht.len());
    let sem = Arc::new(tokio::sync::Semaphore::new(at_once));
    let mut run = tokio::task::JoinSet::new();
    for l in std::io::stdin().lines().map_while(Result::ok) {
        let l = l.trim().to_string();
        let Some(ih) = (l.len() == 40).then(|| (0..20).map(|i| u8::from_str_radix(&l[2 * i..2 * i + 2], 16)).collect::<Result<Vec<u8>, _>>().ok()).flatten() else { continue };
        let ih: [u8; 20] = ih.try_into().unwrap();
        let (dht, sem) = (dht.clone(), sem.clone());
        run.spawn(async move {
            let _p = sem.acquire_owned().await;
            let all = dht.find(ih, false, Duration::from_secs(15)).await.len();
            let good = dht.count(ih, Duration::from_secs(15)).await;
            println!("{l}\t{all}\t{}", good.map_or("-".into(), |g| g.to_string()));
        });
    }
    while run.join_next().await.is_some() {}
    std::process::exit(0);
}
