//! Sharing the line between torrents. One strong swarm can fill the line: packets then queue at the router (or are lost there)
//! and weak swarms starve. uTP packets carry timestamps, so we see that queue: a delay that most uTP peers have in common is
//! our own line's. While it is long and several torrents download, the biggest ones are held to a speed that keeps it short
//! (max-min fair: small ones take what they can, the rest is split evenly between the big ones). A short queue lifts the limit.

use crate::torrent::Torrent;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};
use tokio::time::Instant;

/// A queue longer than this (ms) counts as a full line.
const Q_FULL: f64 = 12.0;

struct Line {
    ts: Vec<(Weak<Torrent>, u64, f64)>,
    last: Option<Instant>,
    /// best total speed seen, forgotten slowly
    max: f64,
    /// smoothed queue (ms)
    q: f64,
    /// what all torrents together are held to
    limit: Option<f64>,
}

static LINE: Mutex<Option<Line>> = Mutex::new(None);
/// What the user allows all torrents together, bytes per second; 0 = no limit.
static USER: AtomicU64 = AtomicU64::new(0);
pub fn set_download(bytes_per_s: u64) { USER.store(bytes_per_s, Ordering::Relaxed); }
/// Queueing delay of each uTP peer in the current second: sum of microseconds, packets.
static DELAY: Mutex<Vec<(SocketAddr, u64, u32)>> = Mutex::new(vec![]);

/// A uTP data packet arrived this much later than the fastest one from that peer.
pub fn delay(a: SocketAddr, us: u32) {
    let mut d = DELAY.lock().unwrap();
    match d.iter_mut().find(|x| x.0 == a) { Some(x) => { x.1 += us as u64; x.2 += 1; } None => d.push((a, us as u64, 1)) }
}

/// Median over the uTP peers of their mean delay in the last second (ms), and how many peers there were.
fn queue_ms() -> (f64, usize) {
    let mut v: Vec<f64> = std::mem::take(&mut *DELAY.lock().unwrap()).into_iter().map(|x| x.1 as f64 / x.2 as f64 / 1000.0).collect();
    v.sort_by(f64::total_cmp);
    (v.get(v.len() / 2).copied().unwrap_or(0.0), v.len())
}

pub fn add(t: &Arc<Torrent>) {
    t.cap.store(USER.load(Ordering::Relaxed), Ordering::Relaxed);
    let mut l = LINE.lock().unwrap();
    l.get_or_insert_with(|| Line { ts: vec![], last: None, max: 0.0, q: 0.0, limit: None }).ts.push((Arc::downgrade(t), 0, 0.0));
}

/// Speeds to hold each torrent to (0 = free), given current speeds and what all may use: small ones get room to grow.
fn split(rates: &[f64], line: f64) -> Vec<f64> {
    let need: Vec<f64> = rates.iter().map(|r| r * 1.25 + 100e3).collect();
    let mut left = line;
    let mut open: Vec<usize> = (0..rates.len()).collect();
    loop {
        let level = left / open.len().max(1) as f64;
        let (small, big): (Vec<usize>, Vec<usize>) = open.iter().partition(|i| need[**i] <= level);
        if small.is_empty() || big.is_empty() {
            let mut caps = vec![0.0; rates.len()];
            for i in big { caps[i] = level; }
            return caps;
        }
        left -= small.iter().map(|i| need[*i]).sum::<f64>();
        open = big;
    }
}

/// Called by every torrent's driver; does its work once a second.
pub fn tick() {
    let mut g = LINE.lock().unwrap();
    let Some(l) = g.as_mut() else { return };
    let now = Instant::now();
    let dt = l.last.map_or(1.0, |t| now.duration_since(t).as_secs_f64());
    if dt < 1.0 { return; }
    l.last = Some(now);
    let mut live = vec![];
    l.ts.retain_mut(|(w, got, rate)| {
        let Some(t) = w.upgrade() else { return false };
        let d = t.downloaded();
        *rate = 0.6 * *rate + 0.4 * (d - *got) as f64 / dt;
        *got = d;
        live.push((t, *rate));
        true
    });
    let (qms, qn) = queue_ms();
    if qn > 1 { l.q = 0.5 * l.q + 0.5 * qms.min(200.0); }
    let total: f64 = live.iter().map(|x| x.1).sum();
    l.max = total.max(l.max * 0.998f64.powf(dt));
    let playing = live.iter().any(|(t, _)| t.streaming());
    let user = USER.load(Ordering::Relaxed);
    live.retain(|(t, r)| { let a = *r > 0.0 && t.downloading(); if !a { t.cap.store(user, Ordering::Relaxed); } a });
    if playing || live.len() < 2 || total < 1e6 { l.limit = None; }
    else if l.q > Q_FULL { l.limit = Some((l.limit.unwrap_or(total * 0.9).min(total) * 0.92).max(0.8 * l.max)); }
    else if let Some(x) = l.limit { let x = x * 1.1; l.limit = (x < 1.2 * l.max).then_some(x); }
    let line = if user > 0 { Some(l.limit.map_or(user as f64, |x| x.min(user as f64))) } else { l.limit };
    let mut caps = line.map_or(vec![0.0; live.len()], |x| split(&live.iter().map(|x| x.1).collect::<Vec<_>>(), x));
    // none may jump over the user's limit before the next look at the speeds
    if user > 0 { for c in caps.iter_mut().filter(|c| **c == 0.0) { *c = user as f64; } }
    if std::env::var_os("BDX_DEBUG_SHARE").is_some() {
        eprintln!("share: total {:.1} q {:.0}ms/{qn} avg {:.0} max {:.1} limit {:.1} | {}", total / 1e6, qms, l.q, l.max / 1e6, l.limit.unwrap_or(0.0) / 1e6,
                  live.iter().zip(&caps).map(|((_, r), c)| format!("{:.1}/{:.1}", r / 1e6, c / 1e6)).collect::<Vec<_>>().join(" "));
    }
    if user == 0 && std::env::var_os("BDX_NO_SHARE").is_some() { return; }
    for ((t, _), c) in live.iter().zip(caps) { t.cap.store(c as u64, Ordering::Relaxed); }
}

#[cfg(test)]
mod tests {
    #[test]
    fn split_is_fair() {
        // one big, two small: only the big one is held, and it leaves the small ones room
        let c = super::split(&[15e6, 0.5e6, 0.1e6], 16e6);
        assert_eq!((c[1], c[2]), (0.0, 0.0));
        assert!(c[0] > 14e6 && c[0] < 15.2e6);
        // the smaller of two big ones keeps its speed plus room, the other gets the rest
        let c = super::split(&[12e6, 6e6], 16e6);
        assert!(c[1] == 0.0 && c[0] > 7e6 && c[0] < 9e6);
        // all small: nobody is held
        assert_eq!(super::split(&[1e6, 1e6], 16e6), vec![0.0, 0.0]);
    }
}
