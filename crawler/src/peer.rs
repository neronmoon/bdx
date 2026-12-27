//! One metadata job per infohash: dial candidates (TCP and uTP raced), keep up to "par" sessions
//! in flight, feed PEX-learned peers back into the candidate list, first verified metadata wins.
//! A sample of jobs also probes BEP 55 holepunch through the winning peer.

use crate::meta::{self, Fail, HpEv, Io, Opts};
use crate::utp::Utp;
use std::collections::{HashSet, VecDeque};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::task::JoinSet;
use tokio::time::Instant;

#[derive(Default)]
pub struct PeerStats {
    pub attempts: AtomicU64,
    pub conn_tcp: AtomicU64,
    pub conn_utp: AtomicU64,
    pub conn_fail: AtomicU64,
    pub f_handshake: AtomicU64,
    pub f_noext: AtomicU64,
    pub f_nometa: AtomicU64,
    pub f_reject: AtomicU64,
    pub f_timeout: AtomicU64,
    pub f_bad: AtomicU64,
    pub ok_tcp: AtomicU64,
    pub ok_utp: AtomicU64,
    pub ok_pex: AtomicU64,
    pub pex_sessions: AtomicU64,
    pub pex_new: AtomicU64,
    pub hp_jobs: AtomicU64,
    pub hp_rdv: AtomicU64,
    pub hp_connect: AtomicU64,
    pub hp_err: AtomicU64,
    pub hp_ok: AtomicU64,
    pub mse_try: AtomicU64,
    pub mse_conn: AtomicU64,
    pub ok_mse: AtomicU64,
    pub wt_tries: AtomicU64,
    pub ok_wt: AtomicU64,
    pub dial_wait: AtomicU64,
    pub dial_late: AtomicU64, pub dial_again: AtomicU64, pub conn_again: AtomicU64,
    pub dial_skip_dead: AtomicU64,
    /// peers tried, by the last two bits of the infohash (--lk-mode ab)
    pub arm_dials: [AtomicU64; 4],
    /// --net-ab: per arm: jobs, metadata, peers tried, TCP connected, uTP connected, handshake closed, handshake timed out
    /// or wrong, no extensions, no metadata, rejected, bad; after the handshake closed or silent, before and after its extensions
    pub net: [[AtomicU64; 15]; 4],
    /// holepunch to get metadata, per arm: relays asked for, introductions asked for, errors, connect messages, connected, metadata
    pub punch: [[AtomicU64; 6]; 4],
    pub dial_v6: AtomicU64,
    pub ok_v6: AtomicU64,
}

impl PeerStats {
    pub fn json(&self) -> serde_json::Value {
        let g = |a: &AtomicU64| a.load(Relaxed);
        serde_json::json!({
            "attempts": g(&self.attempts), "conn_tcp": g(&self.conn_tcp), "conn_utp": g(&self.conn_utp), "conn_fail": g(&self.conn_fail),
            "f_handshake": g(&self.f_handshake), "f_noext": g(&self.f_noext), "f_nometa": g(&self.f_nometa), "f_reject": g(&self.f_reject),
            "f_timeout": g(&self.f_timeout), "f_bad": g(&self.f_bad),
            "ok_tcp": g(&self.ok_tcp), "ok_utp": g(&self.ok_utp), "ok_pex": g(&self.ok_pex),
            "pex_sessions": g(&self.pex_sessions), "pex_new": g(&self.pex_new),
            "hp_jobs": g(&self.hp_jobs), "hp_rdv": g(&self.hp_rdv), "hp_connect": g(&self.hp_connect), "hp_err": g(&self.hp_err), "hp_ok": g(&self.hp_ok),
            "mse_try": g(&self.mse_try), "mse_conn": g(&self.mse_conn), "ok_mse": g(&self.ok_mse), "wt_tries": g(&self.wt_tries), "ok_wt": g(&self.ok_wt),
            "dial_wait": g(&self.dial_wait), "dial_late": g(&self.dial_late), "dial_again": g(&self.dial_again), "conn_again": g(&self.conn_again), "dial_skip_dead": g(&self.dial_skip_dead), "dial_v6": g(&self.dial_v6), "ok_v6": g(&self.ok_v6),
        })
    }
}

pub struct Ctx {
    pub peer_id: [u8; 20],
    pub utp: Option<Arc<Utp>>,
    /// 0: TCP only, 1: race TCP and uTP, 2: uTP only, 3: uTP after TCP failed, 4: race, but uTP is not counted in
    /// dial_rate (it is UDP like the DHT packets; the hoster's limit is about TCP SYNs)
    pub utp_mode: u8,
    /// --net-ab: every infohash gets one of four ways to connect (1) or to talk (2) by its bits; the net: lines compare them
    pub net_ab: u8,
    pub pex: bool,
    /// holepunch through a peer that has no metadata itself
    pub rescue: bool,
    /// 0: plaintext only, 1: retry with MSE when the plaintext handshake is dropped, 2: MSE only
    pub mse: u8,
    pub allow_local: bool,
    /// WebTorrent fallback for jobs the DHT peers could not serve (a sample of them)
    pub wt: Option<Arc<crate::wt::Wt>>,
    pub wt_sample: f64,
    pub wt_offers: usize,
    pub par: usize,
    pub hp_sample: f64,
    pub opts: Opts,
    pub stats: PeerStats,
    /// cap on new outgoing connections (TCP connects + uTP SYNs) per second; 0 = no cap.
    /// Hosting providers null-route an IP that opens too many connections to distinct hosts.
    pub dial_rate: f64,
    /// connect timeout per transport
    pub dial_to: Duration,
    /// time for the BitTorrent handshake after connecting
    pub hs_to: Duration,
    /// TCP connects per peer at most: a silent peer is dialed again while the connection budget is idle.
    /// On a network that drops SYNs one unanswered SYN says little about the peer.
    pub dial_tries: usize,
    /// one line per attempt on stderr: ms to connect, to handshake, in total, outcome (BDX_PTRACE=1)
    pub trace: bool,
    /// tests: this share of TCP connects is lost
    pub sim_loss: f64,
    /// peers tried per job at most (0 = all)
    pub job_peers: usize,
    /// peers that connected before (any transport) are tried first
    pub good_first: bool,
    /// leave out addresses that never pay off (junk.rs)
    pub junk: bool,
    pub dial_bucket: std::sync::Mutex<(f64, std::time::Instant)>,
    /// addresses that refused or ignored both transports recently: not dialed again for DEAD_TTL
    pub dead: std::sync::Mutex<std::collections::HashMap<SocketAddr, std::time::Instant>>,
    /// transport that worked for an address: dial only that one (1 token instead of 2)
    /// gave us metadata in this run: a failure means busy, not gone (a few peers hold whole forums of a tracker)
    pub proven: std::sync::Mutex<std::collections::HashSet<SocketAddr>>,
    pub good_tr: std::sync::Mutex<std::collections::HashMap<SocketAddr, Tr>>,
    /// told about every address that newly accepted a connection (the crawler pulls that peer's other swarms forward)
    pub good_tx: std::sync::Mutex<Option<tokio::sync::mpsc::UnboundedSender<SocketAddr>>>,
}

const DEAD_TTL: Duration = Duration::from_secs(20 * 60);
/// the same for a peer that gave us metadata
const BUSY_TTL: Duration = Duration::from_secs(45);
/// a proven peer that hung up is dialed again by the same job after this
const AGAIN_AFTER: Duration = Duration::from_secs(2);
const DEAD_CAP: usize = 300_000;
const GOOD_CAP: usize = 300_000;

pub const NET_NAMES: [&str; 15] = ["jobs", "meta", "tried", "tcp", "utp", "hs_closed", "hs_silent", "noext", "nometa", "reject", "bad", "closed", "silent", "asked_closed", "asked_silent"];
pub const PUNCH_NAMES: [&str; 6] = ["jobs_with_relay", "asked", "errors", "connect", "connected", "meta"];
pub const NET_WAYS: [[&str; 4]; 3] = [["tcp", "tcp+utp", "tcp+mse", "tcp+utp+mse"], ["now", "early", "fast", "patient"], ["now", "pex", "punch", "pex+punch"]];

impl Ctx {
    pub fn arm(ih: &[u8; 20]) -> usize { (ih[18] & 3) as usize }

    /// (uTP mode, MSE mode) for this infohash
    fn ways(&self, ih: &[u8; 20]) -> (u8, u8) {
        if self.net_ab != 1 { return (self.utp_mode, self.mse); }
        [(0, 0), (4, 0), (0, 1), (4, 1)][Self::arm(ih)]
    }

    /// (dial PEX peers, holepunch through peers without metadata) for this infohash
    fn more(&self, ih: &[u8; 20]) -> (bool, bool) {
        if self.net_ab == 3 { let a = Self::arm(ih); (a & 1 != 0, a & 2 != 0) } else { (self.pex, self.rescue) }
    }

    /// session options for this infohash
    fn talk(&self, ih: &[u8; 20]) -> Opts {
        let mut o = self.opts.clone();
        if self.net_ab == 2 { match Self::arm(ih) { 1 => o.early = true, 2 => o.fast = true, 3 => o.idle = Duration::from_secs(6), _ => {} } }
        o
    }

    fn net(&self, ih: &[u8; 20], col: usize) { self.stats.net[Self::arm(ih)][col].fetch_add(1, Relaxed); }

    pub fn is_dead(&self, a: &SocketAddr) -> bool {
        self.dead.lock().unwrap().get(a).is_some_and(|until| std::time::Instant::now() < *until)
    }

    fn mark_dead(&self, a: SocketAddr) {
        // it accepted a connection before: busy rather than gone. One peer can be the only holder of hundreds of
        // torrents, so it takes a second failure in a row
        if self.good_tr.lock().unwrap().remove(&a).is_some() { return; }
        if self.proven.lock().unwrap().contains(&a) { crate::crowd::rest(a, BUSY_TTL); return; }
        let now = std::time::Instant::now();
        let mut d = self.dead.lock().unwrap();
        if d.len() >= DEAD_CAP {
            d.retain(|_, until| now < *until);
            if d.len() >= DEAD_CAP { d.clear(); }
        }
        d.insert(a, now + DEAD_TTL);
    }

    fn mark_good(&self, a: SocketAddr, tr: Tr) {
        let new = {
            let mut g = self.good_tr.lock().unwrap();
            if g.len() >= GOOD_CAP { g.clear(); }
            g.insert(a, tr).is_none()
        };
        if new { if let Some(tx) = self.good_tx.lock().unwrap().as_ref() { let _ = tx.send(a); } }
    }

    pub fn is_good(&self, a: &SocketAddr) -> bool { self.good_tr.lock().unwrap().contains_key(a) }

    /// Connection tokens a first dial costs: 2 when TCP and uTP are raced.
    pub fn dial_cost(&self) -> f64 { if self.utp_mode == 1 && self.utp.is_some() { 2.0 } else { 1.0 } }

    /// Takes one connection token only if nobody is waiting for one.
    fn spare_permit(&self) -> bool {
        if self.dial_rate <= 0.0 { return true; }
        let mut b = self.dial_bucket.lock().unwrap();
        let now = std::time::Instant::now();
        if b.1 > now { return false; }
        b.1 = b.1.max(now - Duration::from_millis(100)) + Duration::from_secs_f64(1.0 / self.dial_rate);
        true
    }

    /// Reserves n connection tokens and sleeps once until they are due (no polling). Returns false
    /// without reserving when they would only be due after `by`: a dial that late is wasted budget.
    pub async fn dial_permit(&self, n: f64, by: Option<Instant>) -> bool {
        if self.dial_rate <= 0.0 { return true; }
        let at = {
            let mut b = self.dial_bucket.lock().unwrap();
            let now = std::time::Instant::now();
            // b.1 = when the next token is free; up to 0.1 s of unused budget may burst
            let next = b.1.max(now - Duration::from_millis(100));
            if by.is_some_and(|d| next > d.into_std()) { self.stats.dial_late.fetch_add(1, Relaxed); return false; }
            b.1 = next + Duration::from_secs_f64(n / self.dial_rate);
            next
        };
        if at > std::time::Instant::now() {
            self.stats.dial_wait.fetch_add(1, Relaxed);
            tokio::time::sleep_until(at.into()).await;
        }
        true
    }
}

#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Tr { Tcp, Utp }


async fn tcp(a: SocketAddr, to: Duration) -> Option<Box<dyn Io>> {
    let s = tokio::time::timeout(to, TcpStream::connect(a)).await.ok()?.ok()?;
    let _ = s.set_nodelay(true);
    Some(Box::new(s))
}

/// TCP with repeats after silence (not after a refusal), each a new connect paid from idle budget only.
async fn tcp_again(ctx: &Ctx, a: SocketAddr, by: Instant) -> Option<Box<dyn Io>> {
    for n in 1.. {
        if ctx.sim_loss > 0.0 && rand::random::<f64>() < ctx.sim_loss { tokio::time::sleep(ctx.dial_to).await; }
        else if let Ok(r) = tokio::time::timeout(ctx.dial_to, TcpStream::connect(a)).await {
            let s = r.ok()?;
            let _ = s.set_nodelay(true);
            if n > 1 { ctx.stats.conn_again.fetch_add(1, Relaxed); }
            return Some(Box::new(s));
        }
        if n >= ctx.dial_tries || Instant::now() >= by || !ctx.spare_permit() { return None; }
        ctx.stats.dial_again.fetch_add(1, Relaxed);
    }
    None
}

async fn utp(u: Option<Arc<Utp>>, a: SocketAddr, to: Duration) -> Option<Box<dyn Io>> {
    Some(Box::new(u?.connect(a, to).await?))
}

/// Ok(None): dialed, no connection. Err: not dialed (no connection budget before the job deadline).
pub async fn dial(ctx: &Ctx, um: u8, a: SocketAddr, by: Instant, prepaid: bool) -> Result<Option<(Box<dyn Io>, Tr)>, ()> {
    // leave time for the handshake and the metadata after connecting
    let by = by.checked_sub(Duration::from_millis(1500)).unwrap_or(by);
    dial_inner(ctx, um, a, by, prepaid).await
}

async fn dial_inner(ctx: &Ctx, um: u8, a: SocketAddr, by: Instant, prepaid: bool) -> Result<Option<(Box<dyn Io>, Tr)>, ()> {
    let utp_ok = ctx.utp.is_some();
    // a transport that worked before for this address: use only it
    let known = if um == 1 || um == 4 { ctx.good_tr.lock().unwrap().get(&a).copied() } else { None };
    let mode = match known { Some(Tr::Tcp) => 0, Some(Tr::Utp) => 2, None => um };
    // mode 3: TCP first, uTP only if TCP failed (1 connection token per try instead of 2 at once)
    let cost = if mode == 1 && utp_ok { 2.0 } else { 1.0 };
    // prepaid (the job's first dial, reserved at the job gate) covers up to dial_cost() tokens
    let owe = if prepaid { (cost - ctx.dial_cost()).max(0.0) } else { cost };
    if owe > 0.0 && !ctx.dial_permit(owe, Some(by)).await { return Err(()); }
    if a.is_ipv6() { ctx.stats.dial_v6.fetch_add(1, Relaxed); }
    let to = ctx.dial_to;
    Ok(match mode {
        0 => tcp_again(ctx, a, by).await.map(|s| (s, Tr::Tcp)),
        2 => utp(ctx.utp.clone(), a, to).await.map(|s| (s, Tr::Utp)),
        3 => {
            if let Some(s) = tcp(a, to).await { return Ok(Some((s, Tr::Tcp))); }
            if !utp_ok || !ctx.dial_permit(1.0, Some(by)).await { return Ok(None); }
            utp(ctx.utp.clone(), a, to).await.map(|s| (s, Tr::Utp))
        }
        _ => {
            let t = tcp(a, to);
            let u = utp(ctx.utp.clone(), a, to);
            tokio::pin!(t, u);
            tokio::select! {
                r = &mut t => match r { Some(s) => Some((s, Tr::Tcp)), None => u.await.map(|s| (s, Tr::Utp)) },
                r = &mut u => match r { Some(s) => Some((s, Tr::Utp)), None => t.await.map(|s| (s, Tr::Tcp)) },
            }
        }
    })
}

async fn attempt(ctx: Arc<Ctx>, ih: [u8; 20], a: SocketAddr, deadline: Instant, hp: Option<mpsc::UnboundedSender<HpEv>>, others: Option<Arc<Vec<SocketAddr>>>, prepaid: bool, long: Arc<AtomicBool>) -> (SocketAddr, Option<Tr>, meta::Got, bool) {
    let st = &ctx.stats;
    st.attempts.fetch_add(1, Relaxed);
    st.arm_dials[(ih[19] & 3) as usize].fetch_add(1, Relaxed);
    let (um, mse) = ctx.ways(&ih);
    ctx.net(&ih, 2);
    let none = || meta::Got::none(None);
    let mut opts = ctx.talk(&ih);
    if ctx.allow_local { opts.no_meta = std::env::var("BDX_NO_META_PORT").is_ok_and(|p| p.parse() == Ok(a.port())); }
    opts.long = Some(long);
    opts.rescue = others.map(|v| Arc::new(v.iter().copied().filter(|x| *x != a).collect()));
    let mut client = String::new();
    let t0 = Instant::now();
    let before = crate::tried::last(&ih, &a);
    let Ok(d) = dial(&ctx, um, a, deadline, prepaid).await else { return (a, None, none(), false) };
    let t_conn = t0.elapsed().as_millis();
    crate::junk::net_note(&a, d.is_some());
    let Some((s, tr)) = d else {
        st.conn_fail.fetch_add(1, Relaxed);
        ctx.mark_dead(a);
        crate::tried::note(&ih, &a, before, crate::tried::NO_CONN);
        crate::junk::note(&a, false);
        if ctx.trace { eprintln!("PT {t_conn} -1 {t_conn} noconn {a} {}", crate::hex(&ih)); }
        return (a, None, none(), false)
    };
    ctx.mark_good(a, tr);
    ctx.net(&ih, if tr == Tr::Tcp { 3 } else { 4 });
    if tr == Tr::Tcp { st.conn_tcp.fetch_add(1, Relaxed); } else { st.conn_utp.fetch_add(1, Relaxed); }
    // holepunch needs the relay to see our UDP endpoint, i.e. a uTP session
    let hp = if tr == Tr::Utp { hp } else { None };
    let mut used_mse = mse == 2;
    let t_up = Instant::now();
    let mut t_hs = -1i128;
    let mut hung_up = false;
    let mut g = if used_mse {
        st.mse_try.fetch_add(1, Relaxed);
        match crate::mse::wrap(s, &ih, deadline).await {
            Some(e) => { st.mse_conn.fetch_add(1, Relaxed); meta::session(e, ih, ctx.peer_id, deadline, &opts, hp.clone()).await }
            None => { let mut g = none(); g.fail = Some(Fail::Handshake); g }
        }
    } else {
        let mut s = s;
        match meta::handshake_with(&mut s, &ih, &ctx.peer_id, deadline.min(Instant::now() + ctx.hs_to), opts.early && !opts.fast, opts.fast).await {
            Some((rs, pid)) => {
                t_hs = t0.elapsed().as_millis() as i128;
                client = pid[..6].iter().map(|b| if b.is_ascii_graphic() { *b as char } else { '.' }).collect();
                meta::session_after(s, ih, rs, deadline, &opts, hp.clone()).await
            }
            None => { hung_up = t_up.elapsed() + Duration::from_millis(20) < ctx.hs_to; ctx.net(&ih, if hung_up { 5 } else { 6 }); let mut g = none(); g.fail = Some(Fail::Handshake); g }
        }
    };
    // the peer dropped our plaintext handshake: it may require encryption
    // (not one that gave metadata before: it is overloaded, a second connection makes it worse)
    if g.fail == Some(Fail::Handshake) && mse == 1 && !ctx.proven.lock().unwrap().contains(&a) {
        st.mse_try.fetch_add(1, Relaxed);
        if let Ok(Some((s2, _))) = dial(&ctx, um, a, deadline, false).await {
            if let Some(e) = crate::mse::wrap(s2, &ih, deadline).await {
                st.mse_conn.fetch_add(1, Relaxed);
                used_mse = true;
                g = meta::session(e, ih, ctx.peer_id, deadline, &opts, hp).await;
            }
        }
    }
    if ctx.trace { eprintln!("PT {t_conn} {t_hs} {} {} {a} {}", t0.elapsed().as_millis(), if g.info.is_some() { "ok".into() } else { format!("{:?}", g.fail) }, crate::hex(&ih)); }
    crate::junk::note(&a, g.info.is_some());
    crate::tried::note(&ih, &a, before, match g.fail {
        _ if g.info.is_some() => 0,
        Some(Fail::Handshake) => crate::tried::HANDSHAKE,
        Some(Fail::NoExt | Fail::NoMeta) => crate::tried::NO_META,
        Some(Fail::Reject | Fail::Bad) => crate::tried::REFUSED,
        _ => crate::tried::SILENT,
    });
    if g.info.is_none() { match g.fail { Some(Fail::NoExt) => ctx.net(&ih, 7), Some(Fail::NoMeta) => ctx.net(&ih, 8), Some(Fail::Reject) => ctx.net(&ih, 9), Some(Fail::Timeout) => ctx.net(&ih, 11 + 2 * g.asked as usize + !g.closed as usize), Some(Fail::Bad) => ctx.net(&ih, 10), _ => {} } }
    if ctx.junk { crate::junk::host_note(&a, g.info.is_some(), if used_mse { false } else { hung_up || g.closed && !g.asked }, &client); }
    match g.fail {
        Some(Fail::Handshake) => st.f_handshake.fetch_add(1, Relaxed),
        Some(Fail::NoExt) => st.f_noext.fetch_add(1, Relaxed),
        Some(Fail::NoMeta) => st.f_nometa.fetch_add(1, Relaxed),
        Some(Fail::Reject) => st.f_reject.fetch_add(1, Relaxed),
        Some(Fail::Timeout) if g.info.is_none() => st.f_timeout.fetch_add(1, Relaxed),
        Some(Fail::Bad) => st.f_bad.fetch_add(1, Relaxed),
        _ => 0,
    };
    if !g.pex.is_empty() { st.pex_sessions.fetch_add(1, Relaxed); }
    (a, Some(tr), g, used_mse)
}

/// Dials the far side of a holepunch both ways at once (our SYN opens our NAT, theirs may land).
async fn hp_try(ctx: Arc<Ctx>, ih: [u8; 20], a: SocketAddr) {
    let Some(u) = ctx.utp.clone() else { return };
    if !ctx.dial_permit(1.0, None).await { return; }
    let (c, l) = (u.connect(a, Duration::from_secs(4)), u.accept(a, Duration::from_secs(4)));
    tokio::pin!(c, l);
    let s = tokio::select! {
        r = &mut c => match r { Some(s) => Some(s), None => l.await },
        r = &mut l => match r { Some(s) => Some(s), None => c.await },
    };
    let Some(mut s) = s else { return };
    if meta::handshake(&mut s, &ih, &ctx.peer_id, Instant::now() + Duration::from_secs(4)).await.is_some() {
        ctx.stats.hp_ok.fetch_add(1, Relaxed);
    }
}

/// A relay told both sides to connect: uTP both ways at once, then the usual session.
async fn punched(ctx: Arc<Ctx>, ih: [u8; 20], a: SocketAddr, deadline: Instant) -> (SocketAddr, Option<Tr>, meta::Got, bool) {
    let none = || (a, None, meta::Got::none(None), false);
    let Some(u) = ctx.utp.clone() else { return none() };
    let to = Duration::from_secs(4).min(deadline.saturating_duration_since(Instant::now()));
    let (c, l) = (u.connect(a, to), u.accept(a, to));
    tokio::pin!(c, l);
    let s = tokio::select! {
        r = &mut c => match r { Some(s) => Some(s), None => l.await },
        r = &mut l => match r { Some(s) => Some(s), None => c.await },
    };
    let Some(s) = s else { return none() };
    let arm = Ctx::arm(&ih);
    ctx.stats.punch[arm][4].fetch_add(1, Relaxed);
    let g = meta::session(s, ih, ctx.peer_id, deadline, &ctx.opts, None).await;
    if g.info.is_some() { ctx.stats.punch[arm][5].fetch_add(1, Relaxed); }
    (a, Some(Tr::Utp), g, false)
}

pub async fn job(ctx: Arc<Ctx>, ih: [u8; 20], peers: Vec<SocketAddr>, total: Duration) -> Option<Vec<u8>> {
    job_ex(ctx, ih, peers, total).await.map(|x| x.0)
}

/// Like job, plus the peer that gave the metadata (0.0.0.0:0 when it came over WebTorrent).
pub async fn job_ex(ctx: Arc<Ctx>, ih: [u8; 20], peers: Vec<SocketAddr>, total: Duration) -> Option<(Vec<u8>, SocketAddr)> {
    // with a connection budget, a job waits for its first dial before its clock starts: queued jobs
    // don't burn their time (or the budget, with dials past their deadline) while others connect
    let peers = if ctx.junk { crate::junk::order(peers) } else { peers };
    // the same for a place at a host that others are at (crowd.rs)
    let mut place = None;
    let since = Instant::now();
    loop {
        let live: Vec<&SocketAddr> = peers.iter().filter(|p| !ctx.is_dead(p)).collect();
        if live.is_empty() { break; }
        let (good, rest): (Vec<&SocketAddr>, Vec<&SocketAddr>) = live.into_iter().partition(|p| ctx.good_first && ctx.is_good(p));
        place = good.into_iter().chain(rest).find_map(|p| crate::crowd::enter(p));
        if place.is_some() || since.elapsed() > crate::crowd::WAIT { break; }
        tokio::time::sleep(crate::crowd::POLL).await;
    }
    let mut prepaid = false;
    if ctx.dial_rate > 0.0 && peers.iter().any(|p| !ctx.is_dead(p)) {
        ctx.dial_permit(ctx.dial_cost(), None).await;
        prepaid = true;
    }
    let deadline = Instant::now() + total;
    let seen = crate::tried::job(&ih, &peers);
    // those not asked about this torrent yet go first
    let mut peers = peers;
    peers.sort_by_key(|a| crate::tried::last(&ih, a) != 0);
    ctx.net(&ih, 0);
    let mut cand: VecDeque<SocketAddr> = VecDeque::new();
    let mut tried: HashSet<SocketAddr> = HashSet::new();
    let (pex, rescue) = ctx.more(&ih);
    let others = (rescue && ctx.utp.is_some()).then(|| Arc::new(peers.clone()));
    let (rtx, mut rrx) = mpsc::unbounded_channel::<HpEv>();
    let (mut relays, mut intro) = (false, HashSet::new());
    let mut from_pex: HashSet<SocketAddr> = HashSet::new();
    for p in peers {
        if !tried.insert(p) { continue; }
        if ctx.is_dead(&p) { ctx.stats.dial_skip_dead.fetch_add(1, Relaxed); continue; }
        cand.push_back(p);
    }
    if ctx.good_first {
        let g = ctx.good_tr.lock().unwrap();
        let (mut a, b): (VecDeque<SocketAddr>, VecDeque<SocketAddr>) = cand.into_iter().partition(|p| g.contains_key(p));
        a.extend(b);
        cand = a;
    }
    // the host with a place for us goes first
    if let Some(i) = place.as_ref().and_then(|h| cand.iter().position(|p| p.ip() == h.0)) { if let Some(p) = cand.remove(i) { cand.push_front(p); } }
    if ctx.job_peers > 0 { cand.truncate(ctx.job_peers); }
    let hp_tx = if others.is_some() { Some(rtx.clone()) } else if ctx.utp.is_some() && ctx.hp_sample > 0.0 && rand::random::<f64>() < ctx.hp_sample {
        ctx.stats.hp_jobs.fetch_add(1, Relaxed);
        let (tx, mut rx) = mpsc::unbounded_channel::<HpEv>();
        let c2 = ctx.clone();
        tokio::spawn(async move {
            let mut js = JoinSet::new();
            while let Some(ev) = rx.recv().await {
                match ev {
                    HpEv::Rendezvous(_) => { c2.stats.hp_rdv.fetch_add(1, Relaxed); }
                    HpEv::Connect(a) => { c2.stats.hp_connect.fetch_add(1, Relaxed); js.spawn(hp_try(c2.clone(), ih, a)); }
                    HpEv::Error(_, _) => { c2.stats.hp_err.fetch_add(1, Relaxed); }
                }
            }
            while js.join_next().await.is_some() {}
        });
        Some(tx)
    } else { None };
    // a holepunch probe lingers after metadata arrived: don't let the job deadline drop that result
    let wait_until = if hp_tx.is_some() && others.is_none() { deadline + ctx.opts.hp_wait + Duration::from_millis(500) } else { deadline };
    let long = Arc::new(AtomicBool::new(false));
    let mut js = JoinSet::new();
    let mut again = 0;
    loop {
        while js.len() < ctx.par && Instant::now() < deadline {
            let Some(p) = cand.pop_front() else { break };
            let other = (place.as_ref().map(|h| h.0) != Some(p.ip())).then(|| crate::crowd::squeeze(p.ip()));
            let a = attempt(ctx.clone(), ih, p, deadline, hp_tx.clone(), others.clone(), std::mem::take(&mut prepaid), long.clone());
            js.spawn(async move { let _place = other; a.await });
        }
        let done = tokio::select! {
            r = tokio::time::timeout_at(if long.load(Relaxed) { wait_until + meta::LONG } else { wait_until }, js.join_next()) => match r {
                // a peer that has it turned up meanwhile
                Err(_) if long.load(Relaxed) && Instant::now() < wait_until + meta::LONG => continue,
                r => r,
            },
            Some(ev) = rrx.recv() => {
                let st = &ctx.stats.punch[Ctx::arm(&ih)];
                match ev {
                    HpEv::Rendezvous(_) => { if !relays { relays = true; st[0].fetch_add(1, Relaxed); } st[1].fetch_add(1, Relaxed); }
                    HpEv::Error(_, _) => { st[2].fetch_add(1, Relaxed); }
                    HpEv::Connect(a) => {
                        st[3].fetch_add(1, Relaxed);
                        if (ctx.allow_local || crate::public(a.ip())) && intro.insert(a) && intro.len() <= 8 { js.spawn(punched(ctx.clone(), ih, a, deadline)); }
                    }
                }
                continue;
            }
        };
        let Ok(Some(Ok((a, tr, g, used_mse)))) = done else { break };
        if let Some(info) = g.info {
            crate::tried::job_ok(seen);
            ctx.net(&ih, 1);
            match tr { Some(Tr::Utp) => ctx.stats.ok_utp.fetch_add(1, Relaxed), _ => ctx.stats.ok_tcp.fetch_add(1, Relaxed) };
            if from_pex.contains(&a) { ctx.stats.ok_pex.fetch_add(1, Relaxed); }
            if used_mse { ctx.stats.ok_mse.fetch_add(1, Relaxed); }
            if a.is_ipv6() { ctx.stats.ok_v6.fetch_add(1, Relaxed); }
            js.abort_all();
            { let mut p = ctx.proven.lock().unwrap(); if p.len() >= GOOD_CAP { p.clear(); } p.insert(a); }
            return Some((info, a));
        }
        // it hung up on us, but it has given metadata before: too many at once, by us or by others
        if g.fail == Some(Fail::Handshake) && again < 3 && ctx.proven.lock().unwrap().contains(&a) {
            again += 1;
            let other = (place.as_ref().map(|h| h.0) != Some(a.ip())).then(|| crate::crowd::squeeze(a.ip()));
            let next = attempt(ctx.clone(), ih, a, deadline, hp_tx.clone(), others.clone(), false, long.clone());
            js.spawn(async move { let _place = other; tokio::time::sleep(AGAIN_AFTER).await; next.await });
            continue;
        }
        if pex {
            for (p, _) in g.pex {
                if p.port() != 0 && (ctx.allow_local || crate::public(p.ip())) && tried.insert(p) {
                    ctx.stats.pex_new.fetch_add(1, Relaxed);
                    from_pex.insert(p);
                    cand.push_back(p);
                }
            }
        }
    }
    js.abort_all();
    if let Some(w) = ctx.wt.clone() {
        if Instant::now() < deadline + Duration::from_secs(1) && rand::random::<f64>() < ctx.wt_sample {
            ctx.stats.wt_tries.fetch_add(1, Relaxed);
            let wdl = Instant::now() + Duration::from_secs(10);
            if let Some(s) = w.connect(&ih, ctx.wt_offers, Duration::from_secs(8)).await {
                let g = meta::session(s, ih, ctx.peer_id, wdl, &ctx.opts, None).await;
                if g.info.is_some() { ctx.stats.ok_wt.fetch_add(1, Relaxed); }
                return g.info.map(|i| (i, SocketAddr::from(([0, 0, 0, 0], 0))));
            }
        }
    }
    None
}
