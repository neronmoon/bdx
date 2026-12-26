//! Outside sources of hashes, all alike for the crawler: whatever a source is (a tracker's full list, a topic index, a
//! file of magnet links), it comes down to infohashes and the trackers that know their peers, which is what a magnet
//! link holds. Peers are asked for by the one request every tracker has, announce. A source only finds the hashes; pace,
//! back-off, score and start of the job are here. The crawler works without any of them, from the DHT.

use super::*;
use std::sync::atomic::AtomicU32;

/// failed HTTP announces in a row before a tracker is left alone for BREAK (tracker.rs has its own count for UDP)
const LOST_MAX: u32 = 20;
pub const BREAK: Duration = Duration::from_secs(300);

/// How we ask a tracker for peers. We are taken off its list right after, so that nobody dials us.
pub enum Announcer { Udp(Arc<tracker::Tracker>), Http(Http) }

pub struct Http { client: reqwest::Client, url: String, peer_id: [u8; 20], opt: HttpOpt, lost: AtomicU32 }

/// What differs between HTTP trackers. port: the one we name, 0 cannot be dialed but some refuse it; decoy: every reply
/// has a made-up peer, and the one to "stopped" has nothing else
#[derive(Clone, Copy, Default)]
pub struct HttpOpt { pub port: u16, pub decoy: bool }

/// Peers of an announce reply (compact), None if it isn't one.
pub fn parse_peers(b: &[u8]) -> Option<Vec<SocketAddr>> {
    let i = b.windows(7).position(|w| w == b"5:peers")? + 7;
    let c = i + b[i..].iter().take(8).position(|x| *x == b':')?;
    let n: usize = std::str::from_utf8(&b[i..c]).ok()?.parse().ok()?;
    let p = b.get(c + 1..(c + 1).checked_add(n)?)?;
    // ports 0 and 1 are what we announce ourselves
    Some(p.chunks_exact(6).map(|c| SocketAddr::from(([c[0], c[1], c[2], c[3]], u16::from_be_bytes([c[4], c[5]])))).filter(|a| a.port() > 1 && public(a.ip())).collect())
}

/// The HTTP trackers known to need something special.
pub fn opt_of(url: &str) -> HttpOpt {
    // it has several names: bt, bt2, bt3, bt4
    let rt = split_url(url).is_some_and(|(_, host, _)| host.rsplit_once(':').map_or(host.as_str(), |x| x.0).ends_with(".t-ru.org"));
    if rt { rutracker::ANN_OPT } else { HttpOpt::default() }
}

fn announce_url(url: &str, peer_id: &[u8; 20], ih: &[u8; 20], port: u16) -> String {
    let pct = |b: &[u8]| b.iter().map(|x| format!("%{x:02X}")).collect::<String>();
    format!("{url}{}info_hash={}&peer_id={}&port={port}&uploaded=0&downloaded=0&left=1048576&compact=1&numwant=50", if url.contains('?') { '&' } else { '?' }, pct(ih), pct(peer_id))
}

impl Announcer {
    pub fn http(client: reqwest::Client, url: String, peer_id: [u8; 20], opt: HttpOpt) -> Announcer { Announcer::Http(Http { client, url, peer_id, opt, lost: AtomicU32::new(0) }) }

    /// From the address in a magnet link; it must not lead into a private network.
    async fn from_url(u: &str, peer_id: [u8; 20]) -> Option<Announcer> {
        let (scheme, host, _) = split_url(u)?;
        match scheme {
            "udp" => Some(Announcer::Udp(tracker::Tracker::start(host, peer_id, true).await.ok()?)),
            _ => Some(Announcer::http(trkreg::client(&host, true).await?.0, u.to_string(), peer_id, opt_of(u))),
        }
    }

    /// None: no answer
    pub async fn peers(&self, ih: &[u8; 20]) -> Option<Vec<SocketAddr>> {
        let h = match self { Announcer::Udp(t) => return t.peers(ih).await, Announcer::Http(h) => h };
        let url = announce_url(&h.url, &h.peer_id, ih, h.opt.port);
        let get = |u: String| async move {
            let r = h.client.get(u).timeout(Duration::from_secs(20)).send().await.ok()?;
            if !r.status().is_success() { return None; }
            parse_peers(&r.bytes().await.ok()?)
        };
        let mut r = get(format!("{url}&event=started")).await;
        let bye = get(format!("{url}&event=stopped")).await;
        if let (true, Some(v), Some(b)) = (h.opt.decoy, &mut r, bye) { if b.len() == 1 { v.retain(|a| a.ip() != b[0].ip()); } }
        if r.is_some() { h.lost.store(0, Relaxed); } else { h.lost.fetch_add(1, Relaxed); }
        r
    }

    fn down(&self) -> bool { match self { Announcer::Udp(t) => t.down().is_some(), Announcer::Http(h) => h.lost.load(Relaxed) >= LOST_MAX } }

    /// It refuses us or is down: leave it alone for a while.
    async fn back_off(&self) {
        if let Announcer::Udp(t) = self { t.ready().await; }
        if let Announcer::Http(h) = self { if h.lost.load(Relaxed) >= LOST_MAX { tokio::time::sleep(BREAK).await; h.lost.store(0, Relaxed); } }
    }
}

/// The way from a hash some source came up with to a metadata job.
pub struct Feed { pub j: Arc<lists::Judge>, st: Arc<Mutex<State>>, stats: Arc<Stats>, class: u8, rate: Option<f64>, slots: Arc<Semaphore> }

impl Feed {
    /// rate: hashes a second, None: by what they give; slots: announces at a time
    pub fn new(j: Arc<lists::Judge>, st: Arc<Mutex<State>>, stats: Arc<Stats>, class: u8, rate: Option<f64>, slots: usize) -> Feed { Feed { j, st, stats, class, rate, slots: Arc::new(Semaphore::new(slots)) } }

    pub fn busy(&self, ih: &[u8; 20]) -> bool { busy(ent(&self.st.lock().unwrap(), ih)) }

    /// Asks the trackers for the peers of a hash and starts the job; comes back when it's time for the next one.
    /// kind: 0 has seeders as far as the source knows, 1 only leechers.
    pub async fn push(&self, ih: [u8; 20], kind: usize, ann: &[Arc<Announcer>]) {
        // one that works is enough to go on
        if ann.iter().all(|a| a.down()) { if let Some(a) = ann.first() { a.back_off().await; } }
        self.j.asked(ih, kind, |ih| has_meta(&self.st, ih));
        let n = self.rate.unwrap_or(self.j.rate(kind));
        self.j.row.rate.store(n as u64, Relaxed);
        tokio::time::sleep(Duration::from_secs_f64(1.0 / n)).await;
        let permit = self.slots.clone().acquire_owned().await.unwrap();
        let (ann, row, st, stats, class) = (ann.to_vec(), self.j.row.clone(), self.st.clone(), self.stats.clone(), self.class);
        tokio::spawn(async move {
            let _permit = permit;
            let all = futures_util::future::join_all(ann.iter().map(|a| a.peers(&ih))).await;
            let mut seen = HashSet::new();
            let p: Vec<SocketAddr> = all.into_iter().flatten().flatten().filter(|a| seen.insert(*a)).collect();
            // all its peers have their hands full: hold the slot, which slows the source down
            let t0 = Instant::now();
            while !p.is_empty() && p.iter().all(|a| crowd::full(&a.ip())) && t0.elapsed() < 2 * crowd::WAIT { tokio::time::sleep(crowd::POLL).await; }
            if !p.is_empty() { row.peers.fetch_add(1, Relaxed); launch_known(&st, &stats, ih, p, class); }
        });
    }
}

/// (scheme, host:port, rest) of a tracker's address
fn split_url(u: &str) -> Option<(&str, String, &str)> {
    let (scheme, rest) = u.split_once("://")?;
    if !matches!(scheme, "udp" | "http" | "https") { return None; }
    let (host, path) = rest.split_at(rest.find(['/', '?']).unwrap_or(rest.len()));
    if host.is_empty() || host.contains(['@', '[', '#', '%', ' ']) { return None; }
    let host = match host.rsplit_once(':') { Some((h, p)) if !h.is_empty() && p.parse::<u16>().is_ok_and(|p| p > 0) => host.to_string(), Some(_) => return None, None => format!("{host}:{}", if scheme == "https" { 443 } else { 80 }) };
    Some((scheme, host, path))
}

fn unpct(s: &str) -> Option<String> {
    let (b, mut o, mut i) = (s.as_bytes(), vec![], 0);
    while i < b.len() {
        if b[i] == b'%' { o.push(u8::from_str_radix(s.get(i + 1..i + 3)?, 16).ok()?); i += 3; } else { o.push(b[i]); i += 1; }
    }
    String::from_utf8(o).ok()
}

/// Infohash and trackers of a magnet link; a bare hash in hex will do too.
pub fn parse_magnet(s: &str) -> Option<([u8; 20], Vec<String>)> {
    let s = s.trim();
    let Some(q) = s.strip_prefix("magnet:?") else { return (s.len() == 40).then(|| dist::unhex::<20>(&s.to_ascii_lowercase())).flatten().map(|h| (h, vec![])) };
    let (mut ih, mut tr) = (None, vec![]);
    for (k, v) in q.split('&').filter_map(|x| x.split_once('=')) {
        if k == "xt" && ih.is_none() { ih = unpct(v).and_then(|v| v.strip_prefix("urn:btih:").filter(|h| h.len() == 40).and_then(|h| dist::unhex::<20>(&h.to_ascii_lowercase()))); }
        if k == "tr" || k.starts_with("tr.") { if let Some(u) = unpct(v).filter(|u| split_url(u).is_some()) { if !tr.contains(&u) { tr.push(u); } } }
    }
    Some((ih?, tr))
}

/// trackers asked for one magnet link, and known at a time
const TR_MAX: usize = 5;
const TR_KNOWN: usize = 500;

/// The simplest source: a file with a magnet link a line, gone through once. Without trackers of its own a hash is asked
/// for at the default ones.
pub async fn magnets_run(f: Feed, path: String, tried: lists::Tried, peer_id: [u8; 20], default: Vec<Arc<Announcer>>) {
    use tokio::io::AsyncBufReadExt;
    let r = match tokio::fs::File::open(&path).await { Ok(r) => r, Err(e) => { eprintln!("magnets: {path}: {e}"); return } };
    let mut lines = tokio::io::BufReader::new(r).lines();
    let mut known: HashMap<String, Option<Arc<Announcer>>> = HashMap::new();
    let (mut n, mut bad) = (0u64, 0u64);
    while let Ok(Some(l)) = lines.next_line().await {
        if l.trim().is_empty() { continue; }
        let Some((ih, tr)) = parse_magnet(&l) else { bad += 1; continue };
        n += 1;
        if f.busy(&ih) || !tried.first(&ih, now_s()) { continue; }
        let mut ann = vec![];
        for u in tr.into_iter().take(TR_MAX) {
            if !known.contains_key(&u) && known.len() < TR_KNOWN { let a = Announcer::from_url(&u, peer_id).await.map(Arc::new); known.insert(u.clone(), a); }
            if let Some(Some(a)) = known.get(&u) { ann.push(a.clone()); }
        }
        if ann.is_empty() { ann = default.clone(); }
        if !ann.is_empty() { f.push(ih, 0, &ann).await; }
    }
    eprintln!("magnets: {path}: done, {n} links, {bad} bad lines");
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_magnets() {
        let h = "ab".repeat(20);
        let t = |s: &str| parse_magnet(s);
        assert_eq!(t(&format!(" {h}\n")), Some(([0xab; 20], vec![])));
        let m = format!("magnet:?xt=urn%3Abtih%3A{}&dn=a%20b&tr=udp%3A%2F%2Ft.example%3A80&tr=http://x.example/ann?magnet&tr=udp%3A%2F%2Ft.example%3A80&tr=wss://w.example&tr=http://u@h/", h.to_uppercase());
        assert_eq!(t(&m), Some(([0xab; 20], vec!["udp://t.example:80".into(), "http://x.example/ann?magnet".into()])));
        for bad in ["", "magnet:?dn=x", "magnet:?xt=urn:btih:zz", &h[1..], "magnet:?xt=urn:btih:%zz"] { assert_eq!(t(bad), None, "{bad}"); }
    }

    #[test]
    fn splits_addresses() {
        assert_eq!(split_url("http://a.example/ann?x"), Some(("http", "a.example:80".into(), "/ann?x")));
        assert_eq!(split_url("https://a.example"), Some(("https", "a.example:443".into(), "")));
        assert_eq!(opt_of("http://bt2.t-ru.org/ann?magnet").port, rutracker::ANN_OPT.port);
        assert_eq!(opt_of("http://bt.t-ru.org.example/ann").port, HttpOpt::default().port);
        for bad in ["ftp://a", "udp://:80", "udp://a:0", "udp://a:99999", "http://", "http://[::1]:80/"] { assert!(split_url(bad).is_none(), "{bad}"); }
        assert!(announce_url("http://a/ann?magnet", &[1; 20], &[2; 20], 1).starts_with("http://a/ann?magnet&info_hash=%02%02"));
        assert!(announce_url("http://a/announce", &[1; 20], &[2; 20], 0).contains("/announce?info_hash=%02") );
    }

    #[test]
    fn reads_peers() {
        let mut b = b"d8:intervali3339e5:peers18:".to_vec();
        b.extend_from_slice(&[8, 8, 8, 8, 1, 0, 9, 9, 9, 9, 0, 1, 10, 0, 0, 1, 9, 9]);
        b.push(b'e');
        assert_eq!(parse_peers(&b), Some(vec!["8.8.8.8:256".parse().unwrap()]));
        assert_eq!(parse_peers(b"d5:peers99:abce"), None);
        assert_eq!(parse_peers(b"<html>"), None);
    }
}
