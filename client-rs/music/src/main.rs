//! bdx-music / bdx-video: search songs or videos in public torrents and play them while they download,
//! in the best quality available.
//!
//!   bdx-music [query]
//!   bdx-video [query]       (or bdx-music --video): films and episodes, mpv opens a window; subtitles from the torrent
//! Keys: / search  Enter play  a add to queue  Tab songs/albums  q quality  v versions of a song
//!       space pause  n/p next/previous  ←/→ seek 10 s  +/- volume  x quit
//! Torrents are downloaded by bdx-bt (our own BitTorrent library) and played by mpv from a local HTTP stream.
//! Downloaded files stay in ~/.cache/bdx/music.

mod copies;
mod mpv;
mod quality;
mod video;

use quality::{albums, classify, is_audio, ranked, songs, split_title, Album, Order, Song, Version, HIGH, HIRES, LOSSLESS, MODES};
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use ratatui::layout::{Constraint, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Cell, Paragraph, Row, Table, TableState};
use ratatui::Frame;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::Arc;
use std::time::{Duration, Instant};

const WARM_TOP: usize = 6;   // top songs whose best versions join their swarms right after a search
const RACE: usize = 4;       // versions of a top song warmed (first and last piece) before a play
const NO_PEERS: f64 = 10.0;  // s with no connected peer before another version is tried
const START_TIMEOUT: f64 = 30.0;

#[derive(Clone)]
struct Entry { v: Version, versions: Option<Vec<Version>> }

enum Ev {
    Index(Arc<bdx_search::Index>, String),
    Searched(String, Vec<Version>, f64),
    Play(Vec<Entry>, bool),
    /// replace the playing song's version (same position), if that song is still playing
    Switch(Version, Vec<Version>, String),
    /// no version for the new mode answered while this torrent was playing
    SwitchFailed(String),
    Msg(String),
}

#[derive(PartialEq, Clone, Copy)]
enum View { Songs, Albums }

/// bdx-music or bdx-video (the same program; the binary name or --video picks it)
#[derive(PartialEq, Clone, Copy)]
enum Kind { Music, Video }

struct App {
    kind: Kind,
    /// last known position of the playing file, and whether the player was closed under it
    last_pos: f64,
    stopped: bool,
    /// since when the playing file downloads slower than it plays (video), and whether we said so
    slow_since: Option<Instant>,
    slow_said: bool,
    rt: tokio::runtime::Handle,
    bt: Arc<bt::Session>,
    port: u16,
    mpv: mpv::Mpv,
    ends: Receiver<String>,
    tx: Sender<Ev>,
    idx: Option<Arc<bdx_search::Index>>,
    msg: String,
    query: String,
    editing: bool,
    edit: String,
    searching: bool,
    files: Vec<Version>,
    mode: usize,
    view: View,
    songs: Vec<Song>,
    albums: Vec<Album>,
    table: TableState,
    versions: Option<(Song, TableState)>,
    queue: Vec<Entry>,
    qpos: Option<usize>,
    playing: Option<Entry>,
    load_t: Instant,
    song_t: Instant,
    started: bool,
    tried: Vec<(String, usize)>,
    hover: (Option<(String, usize)>, Instant, bool),
}

fn human(n: u64) -> String {
    let mut x = n as f64;
    for u in ["Б", "К", "М", "Г"] {
        if x < 1024.0 || u == "Г" { return if u == "Б" { format!("{x:.0}{u}") } else if x < 10.0 { format!("{x:.1}{u}") } else { format!("{x:.0}{u}") }; }
        x /= 1024.0;
    }
    unreachable!()
}

fn mmss(t: Option<f64>) -> String {
    match t { Some(t) => format!("{}:{:02}", t as u64 / 60, t as u64 % 60), None => "--:--".into() }
}

fn tier_style(t: u8) -> Style {
    Style::default().fg(match t { HIRES => Color::Magenta, LOSSLESS => Color::Green, HIGH => Color::Cyan, _ => Color::Gray })
}

impl App {
    fn modes(&self) -> &'static [(&'static str, Order)] { if self.kind == Kind::Video { video::VMODES } else { MODES } }
    fn order(&self) -> Order { self.modes()[self.mode].1 }

    fn torrent(&self, ih: &str) -> Option<Arc<bt::Torrent>> {
        let _g = self.rt.enter();
        bt::unhex(ih).map(|h| self.bt.torrent(h))
    }

    /// Stream URL; the same file (same size) in other torrents of the search goes along as alternative swarms.
    fn url(&self, v: &Version) -> String {
        let mut alts: Vec<String> = vec![];
        let mut add = |ih: &str, fi: usize| if ih != v.ih && !alts.iter().any(|a| a.starts_with(ih)) { alts.push(format!("{ih}:{fi}")); };
        for (ih, fi) in &v.more { add(ih, *fi); }
        for w in &self.files {
            if w.size == v.size && w.size > (1 << 20) {
                add(&w.ih, w.fi);
                for (ih, fi) in &w.more { add(ih, *fi); }
            }
        }
        // copies anywhere in the index (same size), and peers the index knows for the torrents we stream from
        let cs = copies::get(v.size);
        for c in &cs { add(&c.ih, c.fi as usize); }
        alts.truncate(copies::MAX);
        for c in cs.iter().filter(|c| !c.peers.is_empty() && (c.ih == v.ih || alts.iter().any(|a| a.starts_with(&c.ih)))) {
            if let Some(t) = self.torrent(&c.ih) { t.add_peers(c.peers.iter().copied()); }
        }
        let q = if alts.is_empty() { String::new() } else { format!("?alt={}", alts.join(",")) };
        format!("http://127.0.0.1:{}/stream/{}/{}{q}", self.port, v.ih, v.fi)
    }

    fn status(&self, v: &Version) -> bt::Status {
        bt::unhex(&v.ih).and_then(|h| self.bt.get(&h)).map(|t| t.status(Some(v.fi))).unwrap_or_default()
    }

    fn regroup(&mut self) {
        self.songs = songs(&self.files, self.order());
        if self.kind == Kind::Video {
            // episodes of a show in order, shows in search order
            let mut first: std::collections::HashMap<String, usize> = std::collections::HashMap::new();
            for (i, s) in self.songs.iter().enumerate() { first.entry(quality::norm(&s.best.title)).or_insert(i); }
            self.songs.sort_by_key(|s| (first[&quality::norm(&s.best.title)], s.best.artist.clone()));
        }
        self.albums = albums(&self.files, self.order());
        let n = if self.view == View::Songs { self.songs.len() } else { self.albums.len() };
        let cur = self.table.selected().unwrap_or(0).min(n.saturating_sub(1));
        self.table.select(if n > 0 { Some(cur) } else { None });
    }

    fn search(&mut self, q: String) {
        let Some(idx) = self.idx.clone() else { self.query = q; return };
        self.searching = true;
        self.msg = format!("ищу «{q}»…");
        let (tx, kind) = (self.tx.clone(), self.kind);
        std::thread::spawn(move || {
            let t = Instant::now();
            match idx.search(&q, 200) {
                Ok((hits, _)) => {
                    let files = if kind == Kind::Video { video::annotate(&hits) } else { quality::annotate(&hits) };
                    let _ = tx.send(Ev::Searched(q, files, t.elapsed().as_secs_f64()));
                }
                Err(e) => { let _ = tx.send(Ev::Msg(format!("ошибка поиска: {e}"))); }
            }
        });
    }

    fn on_searched(&mut self, q: String, files: Vec<Version>, secs: f64) {
        self.searching = false;
        self.files = files;
        self.query = q.clone();
        self.versions = None;
        self.table.select(Some(0));
        self.regroup();
        self.msg = if self.kind == Kind::Video { format!("«{q}»: {} видео, {} раздач за {secs:.1} с", self.songs.len(), self.albums.len()) }
                   else { format!("«{q}»: {} песен, {} альбомов за {secs:.1} с", self.songs.len(), self.albums.len()) };
        // the likely picks join their swarms while the user looks; the top songs' versions fetch their first piece
        for (n, s) in self.songs.iter().take(WARM_TOP).enumerate() {
            for v in ranked(&s.versions, self.order()).iter().take(if n < 3 { RACE } else { 1 }) {
                if let Some(t) = self.torrent(&v.ih) { t.want_head(v.fi); }
                copies::prefetch(self.idx.clone(), self.bt.clone(), v.size);
            }
        }
    }

    fn play_at(&mut self, i: usize, start: f64) {
        let Some(e) = self.queue.get(i).cloned() else { return };
        self.qpos = Some(i);
        self.load_t = Instant::now();
        self.started = false;
        self.stopped = false;
        self.last_pos = start;
        self.slow_since = None;
        self.slow_said = false;
        let title = if e.v.artist.is_empty() { e.v.title.clone() } else if self.kind == Kind::Video { format!("{} {}", e.v.title, e.v.artist) } else { format!("{} — {}", e.v.artist, e.v.title) };
        self.mpv.load(&self.url(&e.v), &title, start);
        if let Some(t) = self.torrent(&e.v.ih) { t.want_file(e.v.fi); }
        if let Some(n) = self.queue.get(i + 1).cloned() {
            if let Some(t) = self.torrent(&n.v.ih) { t.want_head(n.v.fi); }
        }
        self.playing = Some(e);
    }

    fn add(&mut self, es: Vec<Entry>, play: bool) {
        if es.first().map_or(false, |e| e.versions.is_none()) { self.song_t = Instant::now(); }
        let at = match (play, self.qpos) { (true, Some(p)) => p + 1, _ => self.queue.len() };
        let n = es.len();
        self.queue.splice(at..at, es);
        if play || self.playing.is_none() {
            self.tried.clear();
            self.play_at(at, 0.0);
        } else {
            self.msg = format!("в очереди: +{n}");
        }
    }

    /// The best version for the mode among those already alive: first piece there, or seeds connected.
    fn start_song(&mut self, s: Song, play: bool) {
        self.song_t = Instant::now();
        let cands = ranked(&s.versions, self.order());
        for v in cands.iter().take(RACE) {
            if let Some(t) = self.torrent(&v.ih) { t.want_head(v.fi); }
        }
        let (tx, bt, rt) = (self.tx.clone(), self.bt.clone(), self.rt.clone());
        std::thread::spawn(move || {
            let _g = rt.enter();
            let t0 = Instant::now();
            let st = |v: &Version| bt::unhex(&v.ih).and_then(|h| bt.get(&h)).map(|t| t.status(Some(v.fi))).unwrap_or_default();
            let pick = loop {
                let sts: Vec<_> = cands.iter().take(RACE * 2).map(|v| (v, st(v))).collect();
                if sts.first().map_or(false, |(_, s)| s.head) { break cands[0].clone(); }
                let e = t0.elapsed().as_secs_f64();
                if e > 1.5 { if let Some((v, _)) = sts.iter().find(|(_, s)| s.head) { break (*v).clone(); } }
                if e > 4.0 {
                    break sts.iter().find(|(_, s)| s.seeds > 0).map(|(v, _)| (*v).clone()).unwrap_or_else(|| cands[0].clone());
                }
                std::thread::sleep(Duration::from_millis(100));
            };
            if pick.ih != cands[0].ih || pick.fi != cands[0].fi {
                let _ = tx.send(Ev::Msg(format!("{} ещё не отвечает — играю {} из «{}»", cands[0].label, pick.label, pick.torrent.chars().take(40).collect::<String>())));
            }
            let _ = tx.send(Ev::Play(vec![Entry { v: pick, versions: Some(s.versions) }], play));
        });
    }

    fn start_album(&mut self, al: Album, play: bool) {
        self.msg = format!("открываю альбом «{}»…", al.name.chars().take(50).collect::<String>());
        let Some(t) = self.torrent(&al.ih) else { return };
        let (tx, rt, kind) = (self.tx.clone(), self.rt.clone(), self.kind);
        std::thread::spawn(move || {
            let Some(info) = rt.block_on(t.wait_info(Duration::from_secs(60))) else {
                let _ = tx.send(Ev::Msg("у альбома нет пиров (метаданные не пришли)".into()));
                return;
            };
            // only the folder of the best track the search found (a discography torrent holds many albums)
            let dirs: std::collections::HashSet<String> = al.tracks.iter().take(1).filter_map(|v| info.files.get(v.fi))
                .map(|e| e.path.rsplit_once('/').map(|x| x.0.to_string()).unwrap_or_default()).collect();
            let mut fs: Vec<(usize, &bt::torrent::FileEntry)> = info.files.iter().enumerate()
                .filter(|(_, e)| dirs.is_empty() || dirs.contains(e.path.rsplit_once('/').map(|x| x.0).unwrap_or(""))).collect();
            fs.sort_by(|a, b| a.1.path.cmp(&b.1.path));
            let media = |p: &str, len: u64| if kind == Kind::Video { video::is_video(p) && len >= video::MIN_SIZE } else { is_audio(p) && len >= 200 << 10 };
            let es: Vec<Entry> = fs.into_iter().filter(|(_, e)| media(&e.path, e.len)).map(|(fi, e)| {
                let name = e.path.rsplit('/').next().unwrap_or("").to_string();
                let (tier, label) = if kind == Kind::Video { video::classify(&e.path, &al.name) } else { classify(&e.path, &al.name) };
                let (a, t) = if kind == Kind::Video { let (t, s) = video::title(&name, &al.name); (s, t) } else { split_title(&name) };
                let a = if a.is_empty() && kind == Kind::Music { quality::artist_of(&name, &al.name) } else { a };
                Entry { versions: None, v: Version { more: vec![], name, size: e.len, peers: al.peers, torrent: al.name.clone(), ih: al.ih.clone(), fi,
                                                   tier, label, artist: a, title: t.clone(), key: t } }
            }).collect();
            if es.is_empty() { let _ = tx.send(Ev::Msg("в раздаче нет подходящих файлов".into())); return; }
            let _ = tx.send(Ev::Msg(format!("в очереди {} файлов из раздачи", es.len())));
            let _ = tx.send(Ev::Play(es, play));
        });
    }

    fn enqueue(&mut self, play: bool) {
        if let Some((s, ts)) = &self.versions {
            let v = s.versions[ts.selected().unwrap_or(0)].clone();
            let e = Entry { v, versions: Some(s.versions.clone()) };
            self.song_t = Instant::now();
            self.versions = None;
            self.add(vec![e], play);
            return;
        }
        let Some(i) = self.table.selected() else { return };
        match self.view {
            View::Songs => if let Some(s) = self.songs.get(i).cloned() { self.start_song(s, play) },
            View::Albums => if let Some(a) = self.albums.get(i).cloned() { self.start_album(a, play) },
        }
    }

    /// Another version of the playing song at the same position: the best for the mode among live ones.
    fn fallback(&mut self, why: &str) {
        let Some(e) = self.playing.clone() else { return };
        let Some(vs) = e.versions.clone() else { self.msg = format!("{why}: других версий нет"); self.load_t = Instant::now(); return };
        self.tried.push((e.v.ih.clone(), e.v.fi));
        let rest: Vec<Version> = ranked(&vs, self.order()).into_iter().filter(|v| !self.tried.contains(&(v.ih.clone(), v.fi))).collect();
        if rest.is_empty() { self.msg = format!("{why}: все версии перепробованы"); self.load_t = Instant::now(); return; }
        let v = rest.iter().find(|v| { let s = self.status(v); s.head || s.seeds > 0 }).cloned().unwrap_or_else(|| rest[0].clone());
        for w in rest.iter().take(RACE) { if let Some(t) = self.torrent(&w.ih) { t.want_head(w.fi); } }
        self.msg = format!("{why} — беру {} из «{}»", v.label, v.torrent.chars().take(40).collect::<String>());
        let pos = self.mpv.st.lock().unwrap().pos.unwrap_or(0.0);
        let q = self.qpos.unwrap_or(0);
        self.queue[q] = Entry { v, versions: Some(vs) };
        self.play_at(q, pos);
    }

    fn set_mode(&mut self, m: usize) {
        self.mode = m % self.modes().len();
        self.regroup();
        self.msg = format!("качество: {}", self.modes()[self.mode].0);
        if let Some(e) = self.playing.clone() {
            if let Some(vs) = e.versions.clone() {
                // the playing version goes on until a version for the new mode has its first piece
                let r = ranked(&vs, self.order());
                if (r[0].ih.as_str(), r[0].fi) != (e.v.ih.as_str(), e.v.fi) {
                    self.msg += " — готовлю версию…";
                    for w in r.iter().take(RACE) { if let Some(t) = self.torrent(&w.ih) { t.want_head(w.fi); } }
                    let (tx, bt, cur) = (self.tx.clone(), self.bt.clone(), (e.v.ih.clone(), e.v.fi));
                    std::thread::spawn(move || {
                        let t0 = Instant::now();
                        let st = |v: &Version| bt::unhex(&v.ih).and_then(|h| bt.get(&h)).map(|t| t.status(Some(v.fi))).unwrap_or_default();
                        while t0.elapsed() < Duration::from_secs(15) {
                            let heads: Vec<bool> = r.iter().take(RACE).map(|v| st(v).head).collect();
                            // the best one, or after 3 s the best of those ready
                            let pick = if heads[0] { Some(0) } else if t0.elapsed() > Duration::from_secs(3) { heads.iter().position(|h| *h) } else { None };
                            if let Some(i) = pick {
                                let v = r[i].clone();
                                if (v.ih.clone(), v.fi) != cur { let _ = tx.send(Ev::Switch(v, vs, cur.0.clone())); }
                                return;
                            }
                            std::thread::sleep(Duration::from_millis(150));
                        }
                        let _ = tx.send(Ev::SwitchFailed(cur.0));
                    });
                }
            }
        }
    }

    fn switch(&mut self, v: Version, vs: Vec<Version>, from_ih: String) {
        let Some(e) = &self.playing else { return };
        if e.v.ih != from_ih { return; }
        let pos = self.mpv.st.lock().unwrap().pos.unwrap_or(0.0);
        let q = self.qpos.unwrap_or(0);
        self.msg = format!("качество {}: играю {} из «{}»", self.modes()[self.mode].0, v.label, v.torrent.chars().take(40).collect::<String>());
        self.queue[q] = Entry { v, versions: Some(vs) };
        self.tried.clear();
        self.play_at(q, pos);
        self.song_t = Instant::now();
    }

    /// Subtitle files next to the video (same folder or a Subs folder in it), streamed like the video.
    fn add_subs(&self, v: &Version) {
        let Some(info) = self.torrent(&v.ih).and_then(|t| t.info()) else { return };
        let Some(me) = info.files.get(v.fi) else { return };
        let dir = me.path.rsplit_once('/').map(|x| x.0).unwrap_or("");
        let stem = me.path.rsplit('/').next().unwrap_or("").rsplit_once('.').map(|x| x.0).unwrap_or("").to_lowercase();
        let mut subs: Vec<(bool, usize, String)> = info.files.iter().enumerate().filter(|(_, e)| {
            video::SUBS.contains(&video::ext_of(&e.path).as_str()) && e.path.starts_with(dir) && e.len < (20 << 20)
        }).map(|(i, e)| (!e.path.to_lowercase().contains(&stem), i, e.path.rsplit('/').next().unwrap_or("").to_string())).collect();
        // the ones named like the video first; a season folder may hold subtitles of every episode
        subs.sort();
        let same: Vec<_> = subs.iter().filter(|s| !s.0).collect();
        let pick: Vec<_> = if same.is_empty() && subs.len() <= 8 { subs.iter().collect() } else { same };
        for (_, i, name) in pick.into_iter().take(8) {
            if let Some(t) = self.torrent(&v.ih) { t.want_file(*i); }
            self.mpv.cmd(serde_json::json!(["sub-add", format!("http://127.0.0.1:{}/stream/{}/{}", self.port, v.ih, i), "auto", name]));
        }
    }

    fn tick(&mut self) {
        while let Ok(r) = self.ends.try_recv() {
            match r.as_str() {
                "eof" => match self.qpos { Some(p) if p + 1 < self.queue.len() => self.play_at(p + 1, 0.0), _ => self.playing = None },
                "error" if !self.stopped => self.fallback("не открылся"),
                _ => {}
            }
        }
        if self.mpv.closed() && self.playing.is_some() && !self.stopped {
            self.stopped = true;
            let p = self.last_pos as u64;
            self.msg = format!("плеер закрыт на {}:{:02} — пробел продолжит с этого места", p / 60, p % 60);
        }
        let pos = self.mpv.st.lock().unwrap().pos;
        if let Some(p) = pos { if !self.stopped { self.last_pos = p; } }
        // a swarm slower than the file plays: say so once, versions (v) show live speeds
        if let (Some(e), Some(dur)) = (self.playing.clone().filter(|_| self.started && !self.stopped && !self.slow_said), self.mpv.st.lock().unwrap().dur) {
            let s = self.status(&e.v);
            let need = e.v.size as f64 / dur.max(1.0);
            if s.have < s.size && s.rate < need {
                let since = *self.slow_since.get_or_insert(Instant::now());
                if since.elapsed() > Duration::from_secs(15) {
                    self.slow_said = true;
                    self.msg = format!("раздача медленная: {:.1} МБ/с, а для этого файла нужно {:.1} — v: версии и их скорость сейчас",
                                       s.rate / 1048576.0, need / 1048576.0);
                }
            } else { self.slow_since = None; }
        }
        if let Some(e) = self.playing.clone().filter(|_| !self.stopped) {
            if pos.is_some() && !self.started {
                self.started = true;
                if self.kind == Kind::Video { self.add_subs(&e.v); }
                self.msg = format!("старт за {:.1} с: {}, «{}»", self.song_t.elapsed().as_secs_f64(), e.v.label, e.v.torrent.chars().take(50).collect::<String>());
            }
            if pos.is_none() {
                let age = self.load_t.elapsed().as_secs_f64();
                let s = self.status(&e.v);
                if age > START_TIMEOUT { self.fallback("долго нет данных"); }
                else if age > NO_PEERS && s.peers == 0 { self.fallback("нет пиров"); }
            }
        }
        // the hovered song: its best version fetches its first piece after a moment
        if !self.editing && self.view == View::Songs {
            if let Some(s) = self.table.selected().and_then(|i| self.songs.get(i)) {
                let k = (s.best.ih.clone(), s.best.fi);
                if self.hover.0.as_ref() != Some(&k) { self.hover = (Some(k), Instant::now(), false); }
                else if !self.hover.2 && self.hover.1.elapsed() > Duration::from_millis(600) {
                    self.hover.2 = true;
                    let (ih, fi) = (s.best.ih.clone(), s.best.fi);
                    if let Some(t) = self.torrent(&ih) { t.want_head(fi); }
                }
            }
        }
    }

    fn draw(&mut self, f: &mut Frame) {
        let [head, search, msg, list, now1, now2, help] = Layout::vertical([
            Constraint::Length(1), Constraint::Length(1), Constraint::Length(1), Constraint::Fill(1),
            Constraint::Length(1), Constraint::Length(1), Constraint::Length(1)]).areas(f.area());
        let modes: Vec<Span> = self.modes().iter().enumerate().flat_map(|(i, (n, _))| {
            let s = if i == self.mode { Span::styled(format!("[{n}]"), Style::default().add_modifier(Modifier::BOLD).fg(Color::Yellow)) } else { Span::raw(n.to_string()) };
            [s, Span::raw("  ")]
        }).collect();
        let mut hl = vec![Span::styled(if self.kind == Kind::Video { " bdx video   " } else { " bdx music   " }, Style::default().add_modifier(Modifier::BOLD)), Span::raw("качество (q): ")];
        hl.extend(modes);
        let (vs, va) = if self.kind == Kind::Video { ("видео", "раздачи") } else { ("песни", "альбомы") };
        hl.push(Span::raw(format!(" вид (Tab): {}", if self.view == View::Songs { vs } else { va })));
        f.render_widget(Paragraph::new(Line::from(hl)).style(Style::default().bg(Color::DarkGray)), head);
        let sb = if self.editing { format!("{}█", self.edit) } else { self.query.clone() };
        f.render_widget(Paragraph::new(Line::from(vec![Span::styled(" поиск: ", Style::default().add_modifier(Modifier::BOLD)),
            Span::styled(sb, if self.editing { Style::default().add_modifier(Modifier::UNDERLINED) } else { Style::default() })])), search);
        f.render_widget(Paragraph::new(format!(" {}{}", if self.searching { "⏳ " } else { "" }, self.msg)).style(Style::default().fg(Color::Gray)), msg);
        let sel = Style::default().bg(Color::Cyan).fg(Color::Black).add_modifier(Modifier::BOLD);
        if let Some((s, ts)) = self.versions.as_mut() {
            // live: swarms joined by the warm-up show their connections and speed now
            let live: Vec<String> = s.versions.iter().map(|v| {
                match bt::unhex(&v.ih).and_then(|h| self.bt.get(&h)) {
                    Some(t) => { let x = t.status(Some(v.fi)); format!("{:>3} {:>5.1} МБ/с{}", x.peers, x.rate / 1048576.0, if x.head { " ✓" } else { "" }) }
                    None => "—".into(),
                }
            }).collect();
            let rows: Vec<Row> = s.versions.iter().enumerate().map(|(i, v)| Row::new(vec![
                Cell::from(format!("{:>3}", i + 1)), Cell::from(v.label.clone()), Cell::from(human(v.size)), Cell::from(v.peers.to_string()),
                Cell::from(live[i].clone()), Cell::from(v.name.clone()), Cell::from(v.torrent.clone())]).style(tier_style(v.tier))).collect();
            let t = Table::new(rows, [Constraint::Length(4), Constraint::Length(14), Constraint::Length(7), Constraint::Length(5), Constraint::Length(17), Constraint::Fill(2), Constraint::Fill(3)])
                .header(Row::new(vec!["#", "качество", "размер", "пиры", "сейчас", "файл", "раздача"]).style(Style::default().add_modifier(Modifier::BOLD)))
                .row_highlight_style(sel);
            f.render_stateful_widget(t, list, ts);
        } else if self.view == View::Songs {
            let rows: Vec<Row> = self.songs.iter().enumerate().map(|(i, s)| { let b = &s.best; Row::new(vec![
                Cell::from(format!("{:>3}", i + 1)), Cell::from(b.title.clone()), Cell::from(b.artist.clone()), Cell::from(b.label.clone()),
                Cell::from(format!("{:>6}", human(b.size))), Cell::from(format!("{:>4}", b.peers)), Cell::from(format!("{:>4}", s.versions.len()))]).style(tier_style(b.tier)) }).collect();
            let t = Table::new(rows, [Constraint::Length(4), Constraint::Fill(3), Constraint::Fill(1), Constraint::Length(14), Constraint::Length(7), Constraint::Length(5), Constraint::Length(5)])
                .header(Row::new(if self.kind == Kind::Video { vec!["#", "название", "серия/год", "качество", "размер", "пиры", "верс"] } else { vec!["#", "песня", "исполнитель", "качество", "размер", "пиры", "верс"] }).style(Style::default().add_modifier(Modifier::BOLD)))
                .row_highlight_style(sel);
            f.render_stateful_widget(t, list, &mut self.table);
        } else {
            let rows: Vec<Row> = self.albums.iter().enumerate().map(|(i, a)| Row::new(vec![
                Cell::from(format!("{:>3}", i + 1)), Cell::from(a.name.clone()), Cell::from(a.label.clone()), Cell::from(format!("{:>5}", a.tracks.len())),
                Cell::from(format!("{:>4}", a.peers)), Cell::from(format!("{:>6}", human(a.size)))]).style(tier_style(a.tier))).collect();
            let t = Table::new(rows, [Constraint::Length(4), Constraint::Fill(1), Constraint::Length(14), Constraint::Length(6), Constraint::Length(5), Constraint::Length(7)])
                .header(Row::new(if self.kind == Kind::Video { vec!["#", "раздача", "качество", "файлов", "пиры", "всего"] } else { vec!["#", "альбом (раздача)", "качество", "треков", "пиры", "всего"] }).style(Style::default().add_modifier(Modifier::BOLD)))
                .row_highlight_style(sel);
            f.render_stateful_widget(t, list, &mut self.table);
        }
        if let Some(e) = &self.playing {
            let m = self.mpv.st.lock().unwrap().clone();
            let s = self.status(&e.v);
            let icon = if self.stopped { "⏹" } else if m.paused { "⏸" } else if m.pos.is_none() { "⏳" } else { "▶" };
            let who = if e.v.artist.is_empty() { e.v.title.clone() } else if self.kind == Kind::Video { format!("{} {}", e.v.title, e.v.artist) } else { format!("{} — {}", e.v.artist, e.v.title) };
            f.render_widget(Paragraph::new(format!(" {icon} {who}   [{}]  {}", e.v.label, e.v.torrent)).style(Style::default().fg(Color::Yellow).add_modifier(Modifier::BOLD)), now1);
            let bw = (now2.width as usize).saturating_sub(70).max(10);
            let frac = match (m.pos, m.dur) { (Some(p), Some(d)) if d > 0.0 => p / d, _ => 0.0 };
            let have = if s.size > 0 { s.have as f64 / s.size as f64 } else { 0.0 };
            let bar: String = (0..bw).map(|j| { let x = j as f64 / bw as f64; if x < frac { '█' } else if x < have { '▒' } else { '░' } }).collect();
            let net = if s.meta { format!("пиров {} (сидов {})  {:.1} МБ/с  скачано {:.0}%", s.peers, s.seeds, s.rate / 1048576.0, have * 100.0) } else { "ищу пиров…".into() };
            let left = match self.qpos { Some(p) => self.queue.len().saturating_sub(p + 1), None => 0 };
            f.render_widget(Paragraph::new(format!(" {} {bar} {}  {net}  гр {:.0}%  очередь {left}", mmss(m.pos), mmss(m.dur), m.volume)), now2);
        } else {
            f.render_widget(Paragraph::new(" ничего не играет").style(Style::default().fg(Color::Gray)), now1);
        }
        f.render_widget(Paragraph::new(" Enter играть  a в очередь  / поиск  Tab вид  q качество  v версии  пробел пауза  n/p трек  ←→ ±10с  +/- громкость  x выход")
            .style(Style::default().fg(Color::Gray)), help);
    }

    fn key(&mut self, code: KeyCode, mods: KeyModifiers) -> bool {
        if mods.contains(KeyModifiers::CONTROL) && code == KeyCode::Char('c') { return false; }
        if self.editing {
            match code {
                KeyCode::Enter => { self.editing = false; let q = self.edit.trim().to_string(); if !q.is_empty() { self.search(q); } }
                KeyCode::Esc => { self.editing = false; self.edit = self.query.clone(); }
                KeyCode::Backspace => { self.edit.pop(); }
                KeyCode::Char('u') if mods.contains(KeyModifiers::CONTROL) => self.edit.clear(),
                KeyCode::Char(c) => self.edit.push(c),
                _ => {}
            }
            return true;
        }
        let n = match (&self.versions, self.view) { (Some((s, _)), _) => s.versions.len(), (None, View::Songs) => self.songs.len(), (None, View::Albums) => self.albums.len() };
        let mv = |ts: &mut TableState, d: i64| { if n > 0 { let c = ts.selected().unwrap_or(0) as i64; ts.select(Some((c + d).clamp(0, n as i64 - 1) as usize)); } };
        let ts: &mut TableState = match self.versions.as_mut() { Some((_, ts)) => ts, None => &mut self.table };
        match code {
            KeyCode::Char('x') => return false,
            KeyCode::Char('/') | KeyCode::Char('i') => { self.editing = true; self.edit.clear(); }
            KeyCode::Down | KeyCode::Char('j') => mv(ts, 1),
            KeyCode::Up | KeyCode::Char('k') => mv(ts, -1),
            KeyCode::PageDown => mv(ts, 10),
            KeyCode::PageUp => mv(ts, -10),
            KeyCode::Home => mv(ts, -1_000_000),
            KeyCode::End => mv(ts, 1_000_000),
            KeyCode::Enter => self.enqueue(true),
            KeyCode::Char('a') => self.enqueue(false),
            KeyCode::Tab if self.versions.is_none() => {
                self.view = if self.view == View::Songs { View::Albums } else { View::Songs };
                self.table.select(Some(0));
                self.regroup();
            }
            KeyCode::Char('q') => self.set_mode(self.mode + 1),
            KeyCode::Char('v') if self.view == View::Songs && self.versions.is_none() => {
                if let Some(s) = self.table.selected().and_then(|i| self.songs.get(i)).cloned() {
                    let mut st = TableState::default();
                    st.select(Some(0));
                    let vs = ranked(&s.versions, self.order());
                    // join the swarms of the first versions so their live speed shows
                    for v in vs.iter().take(8) { if let Some(t) = self.torrent(&v.ih) { t.want_head(v.fi); } }
                    self.versions = Some((Song { versions: vs, ..s }, st));
                }
            }
            KeyCode::Esc => self.versions = None,
            KeyCode::Char(' ') => if self.stopped {
                if let Some(p) = self.qpos { self.song_t = Instant::now(); self.play_at(p, self.last_pos); }
            } else { self.mpv.cmd(serde_json::json!(["cycle", "pause"])) },
            KeyCode::Char('n') => if let Some(p) = self.qpos { self.play_at(p + 1, 0.0) },
            KeyCode::Char('p') => if let Some(p) = self.qpos { self.play_at(p.saturating_sub(1), 0.0) },
            KeyCode::Right => self.mpv.cmd(serde_json::json!(["seek", 10])),
            KeyCode::Left => self.mpv.cmd(serde_json::json!(["seek", -10])),
            KeyCode::Char('+') | KeyCode::Char('=') => self.mpv.cmd(serde_json::json!(["add", "volume", 5])),
            KeyCode::Char('-') => self.mpv.cmd(serde_json::json!(["add", "volume", -5])),
            _ => {}
        }
        true
    }
}

fn main() -> std::io::Result<()> {
    let argv0 = std::env::args().next().unwrap_or_default();
    let mut args: Vec<String> = std::env::args().skip(1).collect();
    let kind = if argv0.ends_with("bdx-video") || args.first().map_or(false, |a| a == "--video") { Kind::Video } else { Kind::Music };
    args.retain(|a| a != "--video");
    let query = args.join(" ");
    let rt = tokio::runtime::Runtime::new()?;
    let _g = rt.enter();
    let cache = std::path::PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| ".".into())).join(if kind == Kind::Video { ".cache/bdx/video" } else { ".cache/bdx/music" });
    let cache = std::env::var("BDX_CACHE").map(Into::into).unwrap_or(cache);
    let bt = rt.block_on(bt::Session::start(cache, if kind == Kind::Video { 6882 } else { 6881 }))?;
    let port = rt.block_on(bt::http::serve(bt.clone(), 0))?;
    let (etx, ends) = channel();
    if kind == Kind::Video { bt::torrent::set_ahead(48 << 20); }
    let mpv = mpv::Mpv::start(etx, kind == Kind::Video)?;
    let (tx, rx) = channel::<Ev>();
    {
        let tx = tx.clone();
        std::thread::spawn(move || {
            let base = std::env::var("BDX_INDEX").unwrap_or_else(|_| "https://bdx.balc.one/live".into());
            match bdx_search::Index::open(&base) {
                Ok(i) => {
                    let mf = i.manifest();
                    let d = format!("{:.2} млн файлов в {} раздачах", mf["ndocs"].as_f64().unwrap_or(0.0) / 1e6, mf["ntorrents"].as_u64().unwrap_or(0));
                    let _ = tx.send(Ev::Index(Arc::new(i), d));
                }
                Err(e) => { let _ = tx.send(Ev::Msg(format!("индекс недоступен: {e}"))); }
            }
        });
    }
    let now = Instant::now();
    let mut app = App { kind, last_pos: 0.0, stopped: false, slow_since: None, slow_said: false, rt: rt.handle().clone(), bt, port, mpv, ends, tx, idx: None, msg: "загружаю индекс…".into(), query: query.clone(),
        editing: query.is_empty(), edit: String::new(), searching: false, files: vec![], mode: 0, view: View::Songs, songs: vec![], albums: vec![],
        table: TableState::default(), versions: None, queue: vec![], qpos: None, playing: None, load_t: now, song_t: now, started: false,
        tried: vec![], hover: (None, now, false) };
    let mut term = ratatui::init();
    let res = (|| -> std::io::Result<()> {
        loop {
            while let Ok(ev) = rx.try_recv() {
                match ev {
                    Ev::Index(i, d) => { app.idx = Some(i); app.msg = d; if !app.query.is_empty() { let q = app.query.clone(); app.search(q); } }
                    Ev::Searched(q, f, s) => app.on_searched(q, f, s),
                    Ev::Play(es, play) => app.add(es, play),
                    Ev::Switch(v, vs, from) => app.switch(v, vs, from),
                    Ev::SwitchFailed(from) => if app.playing.as_ref().map_or(false, |e| e.v.ih == from) {
                        app.msg = "версия для этого качества не отвечает — играю прежнюю".into();
                    },
                    Ev::Msg(m) => app.msg = m,
                }
            }
            app.tick();
            term.draw(|f| app.draw(f))?;
            if event::poll(Duration::from_millis(150))? {
                if let Event::Key(k) = event::read()? {
                    if k.kind == KeyEventKind::Press && !app.key(k.code, k.modifiers) { return Ok(()); }
                }
            }
        }
    })();
    ratatui::restore();
    drop(app);
    rt.shutdown_timeout(Duration::from_millis(300));
    res
}
