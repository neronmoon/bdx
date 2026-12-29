//! The line at the bottom of the window: are we online, how many nodes and peers there are, what goes through the network, the disk, the index.

use crate::common::{human, many};
use crate::fetch::{self, Net};
use std::collections::VecDeque;
use std::path::Path;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Link { Starting, Online, Offline }

/// A node was heard this recently: online. The library asks some every 20 s.
const QUIET: Duration = Duration::from_secs(75);

pub struct Status {
    born: Instant,
    seen: VecDeque<(Instant, u64, u64)>,
    pub link: Link,
    /// The network, in the order it is shown.
    pub net: Vec<String>,
    /// Bytes the cache takes, bytes free on its disk.
    pub disk: Option<(u64, Option<u64>)>,
    /// Files in the index, and when it was made (Unix time).
    pub index: Option<(f64, u64)>,
}

impl Status {
    pub fn new() -> Status { Status { born: Instant::now(), seen: VecDeque::new(), link: Link::Starting, net: vec![], disk: None, index: None } }

    /// Takes the numbers of the moment. True when there is something new to show.
    pub fn tick(&mut self, net: &Net) -> bool {
        let (nodes, last) = net.bt.dht.alive();
        let (peers, down, up) = net.bt.traffic();
        self.seen.push_back((Instant::now(), down, up));
        while self.seen.len() > 2 && self.seen[1].0.elapsed() >= Duration::from_secs(4) { self.seen.pop_front(); }
        let (t, d0, u0) = self.seen[0];
        let dt = t.elapsed().as_secs_f64().max(0.4);
        let rate = |a: u64, b: u64| format!("{}/s", human((b.saturating_sub(a) as f64 / dt) as u64));
        let link = match last { Some(t) if t < QUIET => Link::Online, _ if self.born.elapsed() < Duration::from_secs(15) => Link::Starting, _ => Link::Offline };
        let line = vec![many(nodes, "DHT node"), many(peers, "peer"), format!("↓ {}", rate(d0, down)), format!("↑ {}", rate(u0, up))];
        let new = (link, &line) != (self.link, &self.net);
        (self.link, self.net) = (link, line);
        new
    }

    /// The disk and the index.
    pub fn rest(&self) -> Vec<String> {
        let mut v = vec![];
        if let Some((n, at)) = self.index { v.push(format!("Index: {n:.1}M files, {}", age(at))); }
        if let Some((cache, free)) = self.disk {
            v.push(format!("Cache {}", human(cache)));
            if let Some(f) = free { v.push(format!("{} free", human(f))); }
        }
        v
    }
}

fn age(at: u64) -> String {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map_or(0, |d| d.as_secs());
    match now.saturating_sub(at) / 60 { 0 => "just updated".into(), m @ 1..=59 => format!("updated {m} min ago"), m @ 60..=2879 => format!("updated {} h ago", m / 60), m => format!("updated {} days ago", m / 1440) }
}

/// What the cache takes on the disk (files in it have holes), and what is free. Slow: not for the UI thread.
pub fn disk(cache: &Path) -> (u64, Option<u64>) {
    fn size(d: &Path) -> u64 {
        std::fs::read_dir(d).into_iter().flatten().flatten().map(|e| match e.metadata() {
            Ok(m) if m.is_dir() => size(&e.path()),
            #[cfg(unix)]
            Ok(m) => std::os::unix::fs::MetadataExt::blocks(&m) * 512,
            #[cfg(not(unix))]
            Ok(m) => m.len(),
            Err(_) => 0,
        }).sum()
    }
    (size(cache), fetch::free(cache))
}
