//! The download list: pause, resume, speed over all swarms, and a file that keeps the list between runs.
//! The work itself is fetch.rs; blocks already received stay in the cache, so a stopped download goes on from the same place.

use crate::common::{human, left, many};
use crate::fetch::{self, Download, Net, State};
use crate::settings::Settings;
use bdx_search::{Hit, Index};
use serde_json::{json, Value};
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Parts of the progress bar.
pub const PARTS: usize = 120;
/// The speed is the average of this long.
const WINDOW: Duration = Duration::from_secs(5);

#[derive(Clone, PartialEq, Debug)]
pub enum St {
    Run,
    /// Starts when fewer downloads run than the settings allow.
    Wait,
    /// Comes only because a player reads it: stays in the cache, pauses when the player is closed.
    Play,
    Paused, Saving, Done(PathBuf), Failed(String),
}

pub struct Dl {
    /// Names the row for the UI: positions change when rows are removed.
    pub id: usize,
    pub hit: Hit,
    pub st: St,
    pub got: u64,
    pub rate: f64,
    pub peers: usize,
    pub map: Vec<u8>,
    /// Here only because it was played: kept around the place it is played at, never cut once it is wanted in the folder.
    pub stream: bool,
    /// Bytes ready after the place the player reads at.
    pub ahead: u64,
    /// Seconds it plays, once a player opened it.
    pub len: Option<f64>,
    /// Subtitles saved beside the finished file.
    pub subs: Vec<PathBuf>,
    task: Option<Arc<Download>>,
    seen: VecDeque<(Instant, u64)>,
}

/// The whole list in a few words, and the part of it that is here (None when that says nothing).
pub fn total(dls: &[Dl]) -> (String, Option<f32>) {
    let count = |f: fn(&Dl) -> bool| dls.iter().filter(|d| f(d)).count();
    // a file that is only played is not kept whole: its share means nothing
    let share = |v: &[&Dl]| {
        let (got, size) = v.iter().fold((0, 0), |s, d| (s.0 + d.got.min(d.hit.size), s.1 + d.hit.size));
        (size > 0).then(|| (got as f32 / size as f32, size - got))
    };
    let failed = count(|d| matches!(d.st, St::Failed(_)));
    let mut say = vec![];
    let mut part = None;
    let going: Vec<&Dl> = dls.iter().filter(|d| matches!(d.st, St::Run | St::Wait | St::Saving)).collect();
    let rate: f64 = dls.iter().map(|d| d.rate).sum();
    if let Some((s, rest)) = share(&going) {
        if going.len() > 1 { say.push(many(going.len(), "file")); }
        say.push(format!("{:.0}%", (s * 100.0).floor()));
        say.push(format!("{}/s", human(rate as u64)));
        let own: f64 = going.iter().map(|d| d.rate).sum();
        let time = left(rest as f64 / own);
        if rest > 0 && !time.is_empty() { say.push(time); }
        part = Some(s);
    } else if count(|d| d.st == St::Play) > 0 {
        say.push("playing".into());
        say.push(format!("{}/s", human(rate as u64)));
    } else {
        let paused: Vec<&Dl> = dls.iter().filter(|d| d.st == St::Paused).collect();
        if !paused.is_empty() { say.push(format!("{} paused", paused.len())); }
        let kept: Vec<&Dl> = paused.into_iter().filter(|d| !d.stream).collect();
        if let Some((s, _)) = share(&kept) { say.push(format!("{:.0}%", (s * 100.0).floor())); part = Some(s); }
    }
    if failed > 0 { say.push(format!("{failed} failed")); }
    (say.join(", "), part)
}

/// The torrent and file index that name a download.
pub fn key(h: &Hit) -> Option<&(String, u32)> { h.torrents.first() }

impl Dl {
    pub fn new(id: usize, hit: Hit, st: St) -> Dl { Dl { id, hit, st, got: 0, rate: 0.0, peers: 0, map: vec![0; PARTS], stream: false, ahead: 0, len: None, subs: vec![], task: None, seen: VecDeque::new() } }

    pub fn active(&self) -> bool { matches!(self.st, St::Run | St::Play | St::Saving) }
    /// Everything is here, though not in the downloads folder.
    pub fn whole(&self) -> bool { self.got >= self.hit.size }
    pub fn done(&self) -> bool { matches!(self.st, St::Done(_)) }

    pub fn start(&mut self, net: &Arc<Net>, idx: Option<Arc<Index>>, dir: &Path) {
        self.stop();
        self.stream = false;
        self.st = St::Run;
        self.task = Some(fetch::download(net.clone(), idx, self.hit.clone(), dir.to_path_buf()));
    }

    pub fn pause(&mut self) { if matches!(self.st, St::Run | St::Play | St::Wait) { self.stop(); self.st = St::Paused; } }

    pub fn wait(&mut self) { self.stop(); self.stream = false; self.st = St::Wait; }

    /// A player starts to read it. A download to the folder goes on as it was.
    pub fn play(&mut self) { if !self.active() { self.stop(); self.st = St::Play; } }

    pub fn stop(&mut self) {
        if let Some(t) = self.task.take() { t.cancel.store(true, Relaxed); }
        self.seen.clear();
        self.rate = 0.0;
        self.peers = 0;
    }

    /// Takes the state of the running task. True when the download ended or changed its kind of state.
    pub fn tick(&mut self, net: &Net) -> bool {
        if self.st == St::Play { self.measure(net); return false; }
        let Some(task) = self.task.clone() else { return false };
        let was = self.st.clone();
        let state = task.state.lock().unwrap().clone();
        match state {
            State::Running => self.measure(net),
            State::Saving => { self.st = St::Saving; self.got = self.hit.size; self.map = vec![255; PARTS]; }
            State::Done(p) => { self.stop(); self.got = self.hit.size; self.st = St::Done(p); }
            State::Failed(e) => { self.stop(); self.st = St::Failed(e); }
        }
        was != self.st
    }

    fn measure(&mut self, net: &Net) {
        let all: Vec<[u8; 20]> = self.hit.torrents.iter().filter_map(|t| bt::unhex(&t.0)).collect();
        let Some((ih, fi)) = key(&self.hit).and_then(|k| Some((bt::unhex(&k.0)?, k.1 as usize))) else { return };
        self.peers = net.bt.file_peers(&ih, fi, &all);
        let Some((t, fi)) = net.bt.holder(&ih, fi).or_else(|| Some((net.bt.get(&ih)?, fi))) else { return };
        if t.info().is_none() { return; }
        self.got = t.file_got(fi).min(self.hit.size);
        self.map = t.file_map(fi, PARTS);
        self.ahead = if self.st == St::Play { t.ahead(fi) } else { 0 };
        let now = Instant::now();
        // what was deleted behind the player came too
        let came = self.got + t.dropped(fi);
        self.seen.push_back((now, came));
        while self.seen.len() > 2 && now - self.seen[1].0 >= WINDOW { self.seen.pop_front(); }
        let (t0, g0) = self.seen[0];
        let dt = (now - t0).as_secs_f64();
        // blocks that fail the hash check are taken back: never a negative speed
        self.rate = if dt > 0.4 { came.saturating_sub(g0) as f64 / dt } else { 0.0 };
    }

    fn save(&self) -> Value {
        let (st, more) = match &self.st {
            St::Run | St::Wait | St::Saving => ("run", String::new()),
            St::Paused | St::Play => ("paused", String::new()),
            St::Done(p) => ("done", p.to_string_lossy().into_owned()),
            St::Failed(e) => ("failed", e.clone()),
        };
        let h = &self.hit;
        json!({"name": h.name, "size": h.size, "peers": h.peers, "torrent": h.torrent, "torrents": h.torrents, "state": st, "more": more, "got": self.got, "map": self.map, "stream": self.stream, "subs": self.subs})
    }

    fn load(id: usize, v: &Value) -> Option<Dl> {
        let s = |k: &str| v[k].as_str().map(str::to_string);
        let torrents: Vec<(String, u32)> = v["torrents"].as_array()?.iter().filter_map(|x| Some((x[0].as_str()?.to_string(), x[1].as_u64()? as u32))).collect();
        if torrents.is_empty() { return None; }
        let more = s("more").unwrap_or_default();
        let st = match v["state"].as_str()? { "run" => St::Run, "paused" => St::Paused, "done" => St::Done(more.into()), _ => St::Failed(more) };
        let hit = Hit { name: s("name")?, size: v["size"].as_u64()?, peers: v["peers"].as_u64().unwrap_or(0) as u32, torrent: s("torrent")?, fuzzy: false, torrents };
        let mut d = Dl::new(id, hit, st);
        d.got = v["got"].as_u64().unwrap_or(0);
        d.stream = v["stream"].as_bool().unwrap_or(false);
        d.subs = v["subs"].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(PathBuf::from)).collect();
        let map: Vec<u8> = v["map"].as_array().into_iter().flatten().map(|x| x.as_u64().unwrap_or(0) as u8).collect();
        if map.len() == PARTS { d.map = map; }
        Some(d)
    }
}

/// What is kept between runs.
#[derive(Default)]
pub struct Saved { pub dls: Vec<Dl>, pub kept: Vec<Dl>, pub recent: Vec<String>, pub dir: Option<PathBuf>, pub cols: Option<[f32; 3]>, pub side: Option<f32>, pub set: Settings }

fn widths(v: &Value) -> Option<Vec<f32>> { v.as_array()?.iter().map(|x| x.as_f64().map(|x| x as f32)).collect() }

pub fn load(file: &Path) -> Saved {
    let Some(v) = std::fs::read(file).ok().and_then(|b| serde_json::from_slice::<Value>(&b).ok()) else { return Saved::default() };
    let list = |k: &str| v[k].as_array().into_iter().flatten().enumerate().filter_map(|(i, x)| Dl::load(i, x)).collect();
    Saved {
        dls: list("downloads"),
        kept: list("kept"),
        recent: v["recent"].as_array().into_iter().flatten().filter_map(|x| x.as_str().map(str::to_string)).collect(),
        dir: v["dir"].as_str().map(PathBuf::from),
        cols: widths(&v["widths"]).and_then(|c| c.try_into().ok())
            // the older list had other columns after the size
            .or_else(|| widths(&v["cols"]).filter(|c| c.len() > 2).map(|c| [c[0], c[1], crate::ui::COLS[2]])),
        side: v["side"].as_f64().map(|x| x as f32),
        set: Settings::load(&v["settings"]),
    }
}

pub fn save(file: &Path, dls: &[Dl], kept: &[Dl], recent: &[String], dir: &Path, cols: &[f32; 3], side: f32, set: &Settings) -> std::io::Result<()> {
    let v = json!({"downloads": dls.iter().map(Dl::save).collect::<Vec<_>>(), "kept": kept.iter().map(Dl::save).collect::<Vec<_>>(), "recent": recent, "dir": dir.to_string_lossy(), "widths": cols, "side": side, "settings": set.save()});
    if let Some(d) = file.parent() { std::fs::create_dir_all(d)?; }
    let tmp = file.with_extension("tmp");
    std::fs::write(&tmp, serde_json::to_vec(&v)?)?;
    std::fs::rename(tmp, file)
}

/// Before the session starts: keeps the cached blocks of unfinished downloads from being dropped as old, drops all others.
pub fn tidy_cache(cache: &Path, dls: &[Dl], kept: &[Dl]) {
    let keep: std::collections::HashSet<String> = dls.iter().filter(|d| !d.done()).chain(kept).flat_map(|d| d.hit.torrents.iter().map(|t| t.0.clone())).collect();
    for ih in &keep {
        let probe = cache.join(ih).join(".keep");
        if std::fs::write(&probe, b"").is_ok() { let _ = std::fs::remove_file(probe); }
    }
    let _ = std::fs::remove_dir_all(cache.join("subs"));
    for e in std::fs::read_dir(cache).into_iter().flatten().flatten() {
        if e.file_name().to_str().is_some_and(|n| n.len() == 40 && !keep.contains(n)) { let _ = std::fs::remove_dir_all(e.path()); }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn the_list_in_a_few_words() {
        let dl = |st: St, got: u64, rate: f64| { let mut d = Dl::new(1, Hit { name: "a".into(), size: 1000, peers: 3, torrent: "t".into(), fuzzy: false, torrents: vec![] }, st); (d.got, d.rate) = (got, rate); d };
        let say = |v: &[Dl]| total(v).0;
        assert_eq!(total(&[]), (String::new(), None));
        assert_eq!(say(&[dl(St::Done("/x".into()), 1000, 0.)]), "");
        assert_eq!(total(&[dl(St::Run, 400, 60.), dl(St::Paused, 0, 0.)]), ("40%, 60 B/s, 10 s left".into(), Some(0.4)));
        assert_eq!(say(&[dl(St::Run, 400, 0.), dl(St::Wait, 0, 0.), dl(St::Failed("x".into()), 0, 0.)]), "2 files, 20%, 0 B/s, 1 failed");
        assert_eq!(say(&[dl(St::Play, 400, 60.)]), "playing, 60 B/s");
        assert_eq!(say(&[dl(St::Paused, 450, 0.)]), "1 paused, 45%");
    }

    #[test]
    fn the_list_survives_a_restart() {
        let f = std::env::temp_dir().join(format!("bdx-desktop-test-{}", std::process::id())).join("state.json");
        let hit = |n: &str| Hit { name: n.into(), size: 1000, peers: 3, torrent: "t".into(), fuzzy: false, torrents: vec![("ab".repeat(20), 2)] };
        let mut dls = vec![Dl::new(7, hit("a"), St::Run), Dl::new(8, hit("b"), St::Paused), Dl::new(9, hit("c"), St::Done("/x/c".into())), Dl::new(10, hit("d"), St::Failed("why".into()))];
        dls[1].got = 500;
        dls[1].map[3] = 77;
        dls[2].subs = vec!["/x/c.rus.srt".into()];
        save(&f, &dls, &dls[1..2], &["q".into()], Path::new("/x"), &[1., 2., 4.5], 400., &Settings::default()).unwrap();
        let s = load(&f);
        assert_eq!(s.dls.iter().map(|d| d.st.clone()).collect::<Vec<_>>(), dls.iter().map(|d| d.st.clone()).collect::<Vec<_>>());
        assert_eq!((s.dls[1].got, s.dls[1].map[3], s.dls[1].hit.torrents.clone()), (500, 77, dls[1].hit.torrents.clone()));
        assert_eq!(s.dls[2].subs, dls[2].subs);
        assert_eq!((s.recent, s.dir), (vec!["q".to_string()], Some(PathBuf::from("/x"))));
        assert_eq!(s.kept.iter().map(|d| (d.hit.name.as_str(), d.got)).collect::<Vec<_>>(), [("b", 500)]);
        assert_eq!((s.cols, s.side), (Some([1., 2., 4.5]), Some(400.)));
        // one that waits for its turn is still wanted after a restart
        dls[0].wait();
        assert_eq!(Dl::load(0, &dls[0].save()).unwrap().st, St::Run);
        // no player survives a restart
        dls[0].st = St::Paused;
        dls[0].play();
        assert_eq!(dls[0].st, St::Play);
        dls[0].stream = true;
        assert!(Dl::load(0, &dls[0].save()).unwrap().stream);
        save(&f, &dls, &[], &[], Path::new("/x"), &[1.; 3], 320., &Settings::default()).unwrap();
        assert_eq!(load(&f).dls[0].st, St::Paused);
        std::fs::remove_dir_all(f.parent().unwrap()).unwrap();
        assert!(load(&f).dls.is_empty());
    }
}
