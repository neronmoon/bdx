//! The crawler's own list of trackers: addresses come from public lists, each is checked, and those that give away their
//! whole list of hashes (lists.rs) and peers for them are put to work. Dead ones are asked again more and more rarely.
//! The addresses are written by strangers: only a plain host and port is ever kept (a path or query may hold the key of
//! somebody's account), and nothing that leads into a private network.

use crate::{lists, tracker};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::Mutex;
use std::time::Duration;

pub const SOURCES: &str = "https://raw.githubusercontent.com/ngosang/trackerslist/master/trackers_all.txt,https://newtrackon.com/api/all,\
https://raw.githubusercontent.com/XIU2/TrackersListCollection/master/all.txt,https://raw.githubusercontent.com/DeSireFire/animeTrackerList/master/AT_all.txt,\
https://raw.githubusercontent.com/adysec/tracker/main/trackers_all.txt";
const DAY: u64 = 86400;
const MAX: usize = 20_000;
/// entries of a list that prove it is one
const LIST_MIN: usize = 20;
/// how much of a list is read to check it
const PROBE_BYTES: usize = 2 << 20;

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Kind { New, Dead, NoList, Udp, Http }

impl Kind {
    fn name(self) -> &'static str { match self { Kind::New => "new", Kind::Dead => "dead", Kind::NoList => "nolist", Kind::Udp => "udp", Kind::Http => "http" } }
    fn parse(s: &str) -> Kind { [Kind::Dead, Kind::NoList, Kind::Udp, Kind::Http].into_iter().find(|k| k.name() == s).unwrap_or(Kind::New) }
    /// gives its list, and peers this way
    pub fn works(self) -> bool { matches!(self, Kind::Udp | Kind::Http) }
}

#[derive(Clone, Debug)]
pub struct Rec { pub kind: Kind, pub tls: bool, pub fails: u32, pub next: u64, pub read: u64,
    /// refused its list as asked for too often: seconds to leave it alone after each request, also after a restart
    pub pause: u64 }

/// Measured: one tracker refuses after 8 min, not after 17; the biggest one still does after 51 min, and asking in
/// vain seems to start its clock again. So each refusal doubles the pause.
const PAUSE: (u64, u64) = (1200, 4 * 3600);
/// the address is somebody's who works on its list and will ask for it when it's time
const TAKEN: u64 = u64::MAX / 2;

/// host:port and whether it is https; None for anything but a public tracker's plain address.
pub fn clean(url: &str) -> Option<(String, bool)> {
    let u = url.trim().to_ascii_lowercase();
    let (scheme, r) = u.split_once("://")?;
    let port = match scheme { "udp" | "http" => 80, "https" => 443, _ => return None };
    let (auth, path) = r.split_at(r.find('/').unwrap_or(r.len()));
    if !matches!(path.trim_end_matches('/'), "" | "/announce" | "/announce.php" | "/ann" | "/scrape") { return None; }
    let (host, port) = match auth.split_once(':') { Some((h, p)) => (h, p.parse::<u16>().ok()?), None => (auth, port) };
    if port == 0 || host.len() > 80 || !host.bytes().all(|c| c.is_ascii_alphanumeric() || c == b'-' || c == b'.') { return None; }
    if let Ok(ip) = host.parse::<IpAddr>() { return crate::public(ip).then(|| (format!("{host}:{port}"), scheme == "https")); }
    let labels: Vec<&str> = host.split('.').collect();
    // a label this long may be a key as well
    if labels.len() < 2 || labels.iter().any(|l| l.is_empty() || l.len() >= 24) { return None; }
    let tld = labels[labels.len() - 1];
    if !tld.bytes().any(|c| c.is_ascii_alphabetic()) || matches!(tld, "i2p" | "onion" | "local" | "lan" | "internal" | "home" | "localhost" | "arpa" | "test") { return None; }
    Some((format!("{host}:{port}"), scheme == "https"))
}

pub struct Reg { path: String, m: Mutex<HashMap<String, Rec>>,
    /// when each address was last asked for its list, under whatever name: some have three
    asked: Mutex<HashMap<SocketAddr, (u64, u64)>> }

impl Reg {
    pub fn open(path: String) -> Reg {
        let t = std::fs::read_to_string(&path).unwrap_or_default();
        let m = t.lines().filter_map(|l| {
            let f: Vec<&str> = l.split('\t').collect();
            let (a, tls) = clean(f.first()?)?;
            Some((a, Rec { kind: Kind::parse(f.get(1)?), tls, fails: f.get(2)?.parse().ok()?, next: f.get(3)?.parse().ok()?, read: f.get(4)?.parse().ok()?, pause: match f.get(5) { Some(&"shy") => PAUSE.0, Some(x) => x.parse().unwrap_or(0), None => 0 } }))
        }).collect();
        Reg { path, m: Mutex::new(m), asked: Default::default() }
    }

    pub fn save(&self) {
        let mut t = String::new();
        for (a, r) in self.m.lock().unwrap().iter() {
            t += &format!("{}://{a}\t{}\t{}\t{}\t{}\t{}\n", if r.tls { "https" } else { "http" }, r.kind.name(), r.fails, r.next, r.read, r.pause);
        }
        let tmp = format!("{}.tmp", self.path);
        if std::fs::write(&tmp, t).is_ok() { let _ = std::fs::rename(&tmp, &self.path); }
    }

    /// Adds the addresses found in a text, at most max; how many were new.
    pub fn add(&self, text: &str, max: usize) -> usize {
        let mut m = self.m.lock().unwrap();
        let mut n = 0;
        for (a, tls) in text.split(|c: char| c.is_whitespace() || matches!(c, ',' | '"' | '\'' | '<' | '>')).filter_map(clean) {
            if n >= max || m.len() >= MAX { break; }
            m.entry(a).or_insert_with(|| { n += 1; Rec { kind: Kind::New, tls, fails: 0, next: 0, read: 0, pause: 0 } });
        }
        n
    }

    pub fn put(&self, a: &str, kind: Kind, tls: bool) {
        self.m.lock().unwrap().entry(a.into()).and_modify(|r| (r.kind, r.tls) = (kind, tls)).or_insert(Rec { kind, tls, fails: 0, next: 0, read: 0, pause: 0 });
    }

    pub fn working(&self) -> Vec<(String, Rec)> { self.m.lock().unwrap().iter().filter(|(_, r)| r.kind.works()).map(|(a, r)| (a.clone(), r.clone())).collect() }

    /// up to n addresses to check now; they aren't given out again for an hour
    pub fn due(&self, now: u64, n: usize) -> Vec<(String, Rec)> {
        self.m.lock().unwrap().iter_mut().filter(|(_, r)| !r.kind.works() && r.next <= now).take(n)
            .map(|(a, r)| { r.next = now + 3600; (a.clone(), r.clone()) }).collect()
    }

    pub fn checked(&self, a: &str, kind: Kind, now: u64) {
        if let Some(r) = self.m.lock().unwrap().get_mut(a) {
            r.fails = if kind == Kind::Dead { r.fails + 1 } else { 0 };
            r.next = now + match kind { Kind::Dead => DAY << (r.fails - 1).min(5), Kind::New => 3600.max(r.pause), _ => 7 * DAY };
            r.kind = kind;
        }
    }

    /// The list was asked for just now: a tracker may refuse to give it again for some minutes, also after a restart.
    pub fn read_now(&self, a: &str, now: u64) { if let Some(r) = self.m.lock().unwrap().get_mut(a) { r.read = now; } }

    /// No other name of this address is asked for a list from now on; or again.
    pub fn take(&self, to: SocketAddr) { self.asked.lock().unwrap().insert(to, (0, TAKEN)); }
    pub fn give_back(&self, to: SocketAddr, now: u64) { self.asked.lock().unwrap().insert(to, (now, PAUSE.0)); }

    /// May this address be asked for its list? Marks it as asked if so.
    pub fn may_ask(&self, to: SocketAddr, now: u64) -> bool {
        let mut m = self.asked.lock().unwrap();
        let p = match m.get(&to) { Some((t, p)) if now < t + p => return false, Some((_, p)) => *p, None => PAUSE.0 };
        m.insert(to, (now, p));
        true
    }

    /// where to keep what was picked from its list
    pub fn list_path(&self, a: &str) -> String { std::path::Path::new(&self.path).with_file_name(format!("list.{}.bin", a.replace(':', "_"))).to_string_lossy().into_owned() }

    pub fn pause(&self, a: &str) -> u64 { self.m.lock().unwrap().get(a).map_or(0, |r| r.pause) }

    /// It said: too often. Seconds to wait now.
    pub fn refused(&self, a: &str, to: SocketAddr) -> u64 {
        let mut m = self.m.lock().unwrap();
        let Some(r) = m.get_mut(a) else { return PAUSE.1 };
        r.pause = (2 * r.pause).clamp(PAUSE.0, PAUSE.1);
        if let Some(x) = self.asked.lock().unwrap().get_mut(&to).filter(|x| x.1 != TAKEN) { x.1 = x.1.max(r.pause); }
        r.pause
    }

    pub fn report(&self) -> String {
        let m = self.m.lock().unwrap();
        let c = |k: Kind| m.values().filter(|r| r.kind == k).count();
        format!("known={} new={} dead={} no list={} lists: udp={} http={}", m.len(), c(Kind::New), c(Kind::Dead), c(Kind::NoList), c(Kind::Udp), c(Kind::Http))
    }
}

/// An HTTP client tied to the address the name has now; None if it has none, or (strict) a private one.
pub async fn client(a: &str, strict: bool) -> Option<(reqwest::Client, SocketAddr)> {
    let v: Vec<SocketAddr> = tokio::time::timeout(Duration::from_secs(10), tokio::net::lookup_host(a)).await.ok()?.ok()?.filter(|x| x.is_ipv4()).collect();
    if strict && !v.iter().all(|x| crate::public(x.ip())) { return None; }
    let to = *v.first()?;
    // no redirects: they could lead anywhere
    let c = reqwest::Client::builder().connect_timeout(Duration::from_secs(10)).user_agent("dht-crawler").http09_responses()
        .redirect(reqwest::redirect::Policy::none()).resolve(a.rsplit_once(':')?.0, to).build().ok()?;
    Some((c, to))
}

pub fn base(a: &str, tls: bool) -> String { format!("{}://{a}", if tls { "https" } else { "http" }) }

/// Does it give its list, and peers for what is in it?
pub async fn check(reg: &Reg, a: &str, tls: bool, peer_id: [u8; 20], strict: bool, now: u64) -> Kind {
    let Some((http, to)) = client(a, strict).await else { return Kind::Dead };
    if !reg.may_ask(to, now) { return Kind::New; }
    let base = base(a, tls);
    let go = async {
        let (status, mut r) = lists::Body::get(&http, &base, to).await?;
        if status / 100 != 2 { return Some((status == 402, vec![])); }
        let (mut p, mut got, mut v, mut n) = (lists::Parser::default(), 0, vec![], 0);
        while let Some(b) = r.chunk().await {
            got += b.len();
            p.push(&b, |ih, s, _| { n += 1; if s > 0 && v.len() < 200 { v.push(ih); } });
            // a page or an error, not a list
            if got > PROBE_BYTES || n == 0 && got > 100_000 { break; }
        }
        if n < LIST_MIN { v.clear(); }
        Some((false, v))
    };
    let v = match tokio::time::timeout(Duration::from_secs(40), go).await { Ok(Some((false, v))) => v,
        // asked too often: it may well have a list
        Ok(Some((true, _))) => { reg.refused(a, to); return Kind::New }
        _ => return Kind::Dead };
    if v.is_empty() { return Kind::NoList; }
    let step = (v.len() / 8).max(1);
    let some: Vec<_> = v.into_iter().step_by(step).take(8).collect();
    if !tls {
        if let Ok(t) = tracker::Tracker::start(a.to_string(), peer_id, strict).await {
            let f = futures_util::future::join_all(some.iter().map(|ih| t.peers(ih)));
            let got = tokio::time::timeout(Duration::from_secs(12), f).await.unwrap_or_default();
            t.stop();
            if got.iter().flatten().any(|p| !p.is_empty()) { return Kind::Udp; }
        }
    }
    let ann = crate::source::Announcer::http(http, format!("{base}/announce"), peer_id, Default::default());
    for ih in &some { if ann.peers(ih).await.is_some_and(|p| !p.is_empty()) { return Kind::Http; } }
    Kind::NoList
}

/// The public lists of trackers, read whole into the registry; true if all of them answered.
pub async fn fetch(reg: &Reg, sources: &str) -> bool {
    let Ok(c) = reqwest::Client::builder().timeout(Duration::from_secs(60)).user_agent("dht-crawler").build() else { return false };
    let mut all = true;
    for u in sources.split(',').filter(|u| !u.is_empty()) {
        let mut t = vec![];
        // GitHub drops a request now and then, a copy of its files is on a CDN
        let cdn = u.strip_prefix("https://raw.githubusercontent.com/").map(|p| { let f: Vec<&str> = p.splitn(4, '/').collect(); format!("https://cdn.jsdelivr.net/gh/{}/{}@{}/{}", f[0], f.get(1).unwrap_or(&""), f.get(2).unwrap_or(&""), f.get(3).unwrap_or(&"")) });
        for u in [Some(u.to_string()), cdn].into_iter().flatten() {
            if !t.is_empty() { break; }
            if let Ok(mut r) = c.get(u).send().await { if r.status().is_success() { while let Ok(Some(b)) = r.chunk().await { t.extend_from_slice(&b); if t.len() > 3 << 20 { break; } } } }
        }
        all &= !t.is_empty();
        eprintln!("trackers: {} new of {} bytes from {u}", reg.add(&String::from_utf8_lossy(&t), 5000), t.len());
    }
    all
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_plain_public_addresses() {
        for (u, w) in [("udp://a.example.org:6969/announce", "a.example.org:6969"), ("http://a.example.org/announce.php", "a.example.org:80"), ("HTTP://8.8.8.8:1/", "8.8.8.8:1")] { assert_eq!(clean(u), Some((w.into(), false)), "{u}"); }
        assert_eq!(clean("https://a.example.org/announce"), Some(("a.example.org:443".into(), true)));
        for u in ["http://a.example.org/0123456789abcdef0123456789abcdef/announce", "http://a.example.org/announce?passkey=1", "http://a.example.org/announce.php?uk=1", "http://a.example.org/ann/x7",
            "http://me:pw@a.example.org/announce", "http://0123456789abcdef0123456789abcdef.example.org/announce", "http://127.0.0.1:80/announce", "http://10.1.2.3/announce", "http://169.254.169.254/announce",
            "http://192.168.1.1:80/announce", "udp://localhost:1/announce", "http://retracker.local/announce", "http://a.b.i2p/announce", "http://[::1]:80/announce", "http://2130706433/announce", "http://127.1/announce", "wss://a.example.org/announce", "udp://a.example.org:0/announce"] {
            assert_eq!(clean(u), None, "{u}");
        }
    }

    #[test]
    fn keeps_its_state() {
        let p = std::env::temp_dir().join(format!("trkreg-{}", std::process::id())).to_string_lossy().into_owned();
        let r = Reg::open(p.clone());
        assert_eq!(r.add("udp://a.example.org:1/announce\n\nhttp://b.example.org:2/announce,udp://a.example.org:1/announce http://c.example.org/?k=secret", 9), 2);
        assert_eq!(r.due(100, 9).len(), 2);
        assert_eq!(r.due(100, 9).len(), 0);
        r.checked("a.example.org:1", Kind::New, 100);
        assert_eq!((r.due(3600, 9).len(), r.due(3700, 9).len()), (0, 2));
        r.checked("a.example.org:1", Kind::Udp, 100);
        for n in [1, 2, 4, 8, 16, 32, 32] { r.checked("b.example.org:2", Kind::Dead, 100); assert_eq!(r.m.lock().unwrap()["b.example.org:2"].next, 100 + n * DAY); }
        r.read_now("a.example.org:1", 7);
        let ip = "8.8.4.4:1".parse().unwrap();
        assert_eq!((0..6).map(|_| r.refused("a.example.org:1", ip)).collect::<Vec<_>>(), [1200, 2400, 4800, 9600, 14400, 14400]);
        r.save();
        assert!(!std::fs::read_to_string(&p).unwrap().contains("secret"));
        let q = Reg::open(p.clone());
        assert_eq!(q.working().iter().map(|(a, r)| (a.as_str(), r.read, r.pause)).collect::<Vec<_>>(), [("a.example.org:1", 7, 14400)]);
        assert_eq!(q.m.lock().unwrap()["b.example.org:2"].fails, 7);
        let ip = "8.8.8.8:1".parse().unwrap();
        assert_eq!([q.may_ask(ip, 5000), q.may_ask(ip, 6199), q.may_ask(ip, 6200)], [true, false, true]);
        q.take(ip);
        assert!(!q.may_ask(ip, 1 << 40));
        q.give_back(ip, 7000);
        assert_eq!([q.may_ask(ip, 8199), q.may_ask(ip, 8200)], [false, true]);
        std::fs::remove_file(p).unwrap();
    }

    #[tokio::test]
    async fn a_private_name_is_refused() { assert!(client("localhost:80", true).await.is_none()); assert!(client("localhost:80", false).await.is_some()); }
}
