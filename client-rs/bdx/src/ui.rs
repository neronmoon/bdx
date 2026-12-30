//! Terminal UI: a search box, results of every kind, the files of a torrent, and running downloads.

use crate::fetch::{self, Download, Net, State};
use crate::kind::{Kind, KINDS};
use crate::{clean, find, human, select, Sort, SORTS};
use bdx_search::{Hit, Index};
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use ratatui::layout::{Constraint, Layout};
use ratatui::style::{Color, Modifier, Style};
use ratatui::text::{Line, Span};
use ratatui::widgets::{Cell, Paragraph, Row, Table, TableState};
use ratatui::Frame;
use std::process::{Command, Stdio};
use std::sync::atomic::Ordering::Relaxed;
use std::sync::mpsc::{channel, Sender};
use std::sync::Arc;
use std::time::Duration;

enum Ev {
    Index(Arc<Index>),
    /// (search number, results, ms and how the query was taken)
    Found(u64, Result<(Vec<Hit>, f64, Option<String>), String>),
    /// files of a torrent: (infohash, torrent name, files)
    Files(String, String, Vec<Hit>),
    Msg(String),
}

/// The files of one torrent, shown over the results.
struct Files { name: String, hits: Vec<Hit>, table: TableState }

struct App {
    net: Arc<Net>,
    tx: Sender<Ev>,
    idx: Option<Arc<Index>>,
    query: String,
    editing: bool,
    edit: crate::line::Input,
    seq: u64,
    searching: bool,
    /// query searched for once the index is open
    waiting: bool,
    all: Vec<Hit>,
    shown: Vec<Hit>,
    kind: usize,
    sort: usize,
    table: TableState,
    files: Option<Files>,
    /// torrent whose file list was asked for
    asked: String,
    downloads: Vec<Arc<Download>>,
    msg: String,
    quitting: bool,
}

fn color(k: Kind) -> Color {
    match k { Kind::Video => Color::Magenta, Kind::Audio => Color::Green, Kind::Book => Color::Yellow, Kind::Image => Color::Cyan, Kind::App => Color::LightRed, Kind::Archive => Color::LightBlue, _ => Color::Gray }
}

/// Starts a program detached from the terminal.
fn spawn(cmd: &str, args: &[&str]) -> Result<(), String> {
    let mut c = Command::new(cmd).args(args).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).spawn().map_err(|e| format!("{cmd}: {e}"))?;
    std::thread::spawn(move || { let _ = c.wait(); });
    Ok(())
}

/// Gives an address to whatever program the system has for it.
fn open(what: &str) -> Result<(), String> {
    if cfg!(windows) { spawn("rundll32", &["url.dll,FileProtocolHandler", what]) } else { spawn(if cfg!(target_os = "macos") { "open" } else { "xdg-open" }, &[what]) }
}

fn copy(text: &str) -> Result<(), String> {
    use std::io::Write;
    for (c, a) in [("wl-copy", &[][..]), ("xclip", &["-selection", "clipboard"][..]), ("pbcopy", &[][..]), ("clip", &[][..])] {
        if let Ok(mut p) = Command::new(c).args(a).stdin(Stdio::piped()).stdout(Stdio::null()).stderr(Stdio::null()).spawn() {
            let ok = p.stdin.take().map_or(false, |mut i| i.write_all(text.as_bytes()).is_ok());
            if ok && p.wait().is_ok_and(|s| s.success()) { return Ok(()); }
        }
    }
    Err("no clipboard program (wl-copy, xclip or pbcopy)".into())
}

impl App {
    fn kind(&self) -> Kind { KINDS[self.kind].0 }

    fn search(&mut self) {
        if self.query.is_empty() { return; }
        self.files = None;
        let Some(idx) = self.idx.clone() else { self.waiting = true; return };
        self.seq += 1;
        self.searching = true;
        let (tx, q, n, kind) = (self.tx.clone(), self.query.clone(), self.seq, self.kind());
        std::thread::spawn(move || { let _ = tx.send(Ev::Found(n, find(&idx, &q, kind, 100).map_err(|e| e.to_string()))); });
    }

    fn refilter(&mut self) {
        self.shown = select(&self.all, self.kind(), SORTS[self.sort].0);
        self.table.select(if self.shown.is_empty() { None } else { Some(0) });
    }

    fn current(&self) -> Option<Hit> {
        match &self.files { Some(f) => f.hits.get(f.table.selected()?), None => self.shown.get(self.table.selected()?) }.cloned()
    }

    fn play(&mut self, h: Hit) {
        self.msg = format!("opening {}", clean(&h.name));
        let (net, idx, tx) = (self.net.clone(), self.idx.clone(), self.tx.clone());
        std::thread::spawn(move || {
            let r = net.open(idx.as_deref(), &h).ok_or("bad infohash".to_string()).and_then(|url| {
                spawn("mpv", &["--force-window=immediate", "--ytdl=no", "--cache=yes", "--network-timeout=120", &format!("--title={}", clean(&h.name)), "--", &url])
            });
            let _ = tx.send(Ev::Msg(match r { Ok(()) => format!("playing {}", clean(&h.name)), Err(e) => e }));
        });
    }

    fn download(&mut self, h: Hit) {
        if self.downloads.iter().any(|d| d.active() && d.hit.torrents.first() == h.torrents.first()) { self.msg = "already downloading".into(); return; }
        self.msg = format!("downloading {}", clean(&h.name));
        self.downloads.push(fetch::download(self.net.clone(), self.idx.clone(), h, fetch::downloads_dir()));
    }

    /// Asks the swarm for the torrent's file list.
    fn list(&mut self, h: Hit) {
        let Some((ih, _)) = h.torrents.first().cloned() else { return };
        self.msg = "asking the swarm for the file list…".into();
        self.asked = ih.clone();
        let (net, tx, peers) = (self.net.clone(), self.tx.clone(), h.peers);
        std::thread::spawn(move || {
            let Some(t) = net.torrent(&ih) else { return };
            let Some(i) = net.rt.block_on(t.wait_info(Duration::from_secs(45))) else {
                let _ = tx.send(Ev::Msg("no peer answered with the file list".into()));
                return;
            };
            let hits = i.files.iter().enumerate().map(|(n, f)| Hit { name: f.path.split_once('/').map_or(f.path.as_str(), |x| x.1).to_string(), size: f.len, peers,
                torrent: i.name.clone(), fuzzy: false, torrents: vec![(ih.clone(), n as u32)] }).collect();
            let _ = tx.send(Ev::Files(ih, i.name.clone(), hits));
        });
    }

    fn on(&mut self, ev: Ev) {
        match ev {
            Ev::Index(i) => {
                let m = i.manifest();
                self.msg = format!("{:.1}M files in {:.2}M torrents", m["ndocs"].as_f64().unwrap_or(0.0) / 1e6, m["ntorrents"].as_f64().unwrap_or(0.0) / 1e6);
                self.idx = Some(i);
                if std::mem::take(&mut self.waiting) { self.search(); }
            }
            Ev::Found(n, r) if n == self.seq => {
                self.searching = false;
                match r {
                    Ok((h, ms, note)) => {
                        self.all = h;
                        self.refilter();
                        self.msg = if self.shown.is_empty() { "nothing found".into() } else { format!("{} results in {ms:.0} ms", self.shown.len()) };
                        if let Some(n) = note { self.msg += &format!("; {n}"); }
                    }
                    Err(e) => self.msg = format!("search failed: {e}"),
                }
            }
            Ev::Found(..) => {}
            Ev::Files(ih, name, hits) => if ih == self.asked {
                self.msg = format!("{} files", hits.len());
                let mut table = TableState::default();
                if !hits.is_empty() { table.select(Some(0)); }
                self.files = Some(Files { name, hits, table });
            },
            Ev::Msg(m) => self.msg = m,
        }
    }

    fn draw(&mut self, f: &mut Frame) {
        let active: Vec<&Arc<Download>> = self.downloads.iter().rev().take(5).collect();
        let [head, search, msg, list, info, dl, help] = Layout::vertical([Constraint::Length(1), Constraint::Length(1), Constraint::Length(1),
            Constraint::Fill(1), Constraint::Length(1), Constraint::Length(active.len() as u16), Constraint::Length(1)]).areas(f.area());
        let bold = Style::default().add_modifier(Modifier::BOLD);
        let pick = |i: usize, cur: usize, n: &str| if i == cur { Span::styled(format!("[{n}] "), bold.fg(Color::Yellow)) } else { Span::raw(format!(" {n}  ")) };
        let mut h = vec![Span::styled(" bdx  ", bold)];
        h.extend(KINDS.iter().enumerate().map(|(i, k)| pick(i, self.kind, k.1)));
        h.push(Span::raw("  sort: "));
        h.extend(SORTS.iter().enumerate().map(|(i, s)| pick(i, self.sort, s.1)));
        f.render_widget(Paragraph::new(Line::from(h)).style(Style::default().bg(Color::DarkGray)), head);
        let mut q = if self.editing { self.edit.view((search.width as usize).saturating_sub(9)) } else { Line::from(self.query.clone()) };
        q.spans.insert(0, Span::styled(" search: ", bold));
        f.render_widget(Paragraph::new(q), search);
        f.render_widget(Paragraph::new(format!(" {}{}", if self.searching { "searching…  " } else { "" }, self.msg)).style(Style::default().fg(Color::Gray)), msg);
        let sel = Style::default().bg(Color::Cyan).fg(Color::Black).add_modifier(Modifier::BOLD);
        // only the rows near the selection are built: a torrent may have 100k files
        let (hits, ts, in_files): (&[Hit], &mut TableState, bool) = match self.files.as_mut() { Some(x) => (&x.hits, &mut x.table, true), None => (&self.shown, &mut self.table, false) };
        let h = list.height.saturating_sub(1) as usize;
        let cur = ts.selected().unwrap_or(0);
        let from = ts.offset().clamp((cur + 1).saturating_sub(h.max(1)), cur);
        *ts.offset_mut() = from;
        let rows: Vec<Row> = hits.iter().enumerate().skip(from).take(h).map(|(i, x)| Row::new(vec![
            Cell::from(format!("{:>4}", i + 1)), Cell::from(clean(&x.name)), Cell::from(format!("{:>8}", human(x.size))),
            Cell::from(if in_files { String::new() } else { format!("{:>5}", x.peers) }), Cell::from(if in_files { String::new() } else { format!("{:>3}", x.torrents.len()) }),
            Cell::from(if in_files { String::new() } else { clean(&x.torrent) })]).style(Style::default().fg(color(Kind::of(&x.name))))).collect();
        let w = if in_files { [Constraint::Length(5), Constraint::Fill(1), Constraint::Length(9), Constraint::Length(0), Constraint::Length(0), Constraint::Length(0)] }
            else { [Constraint::Length(5), Constraint::Fill(3), Constraint::Length(9), Constraint::Length(6), Constraint::Length(6), Constraint::Fill(2)] };
        let head = if in_files { vec!["#", "file", "size", "", "", ""] } else { vec!["#", "file", "size", "peers", "swarms", "torrent"] };
        let mut view = TableState::default();
        view.select(ts.selected().map(|c| c - from));
        f.render_stateful_widget(Table::new(rows, w).header(Row::new(head).style(bold)).row_highlight_style(sel), list, &mut view);
        let line = match (&self.files, self.current()) {
            (Some(x), _) => format!(" files of {}   (Esc: back to results)", clean(&x.name)),
            (None, Some(x)) => format!(" {}  ·  {}", clean(&x.name), clean(&x.torrent)),
            _ => String::new(),
        };
        f.render_widget(Paragraph::new(line).style(Style::default().fg(Color::Yellow)), info);
        let lines: Vec<Line> = active.iter().map(|d| {
            let have = d.have.load(Relaxed);
            let st = match &*d.state.lock().unwrap() {
                State::Running if have == 0 && d.peers.load(Relaxed) == 0 => "looking for peers".to_string(),
                State::Running => format!("{:3.0}%  {}/s  {} peers", have as f64 * 100.0 / d.hit.size.max(1) as f64, human(d.rate.load(Relaxed)), d.peers.load(Relaxed)),
                State::Saving => "saving".into(),
                State::Done(p) => format!("done: {}", p.display()),
                State::Failed(e) => format!("failed: {e}"),
            };
            Line::from(format!(" ↓ {}  {st}", clean(&d.hit.name)))
        }).collect();
        f.render_widget(Paragraph::new(lines).style(Style::default().fg(Color::Green)), dl);
        f.render_widget(Paragraph::new(" Enter play/download  d download  f files of torrent  c copy magnet  o open magnet  t type  s sort  / search  X cancel download  q quit")
            .style(Style::default().fg(Color::Gray)), help);
    }

    fn key(&mut self, code: KeyCode, mods: KeyModifiers) -> bool {
        if mods.contains(KeyModifiers::CONTROL) && code == KeyCode::Char('c') { return false; }
        if self.editing {
            match code {
                KeyCode::Enter => { self.editing = false; self.query = self.edit.text(); self.search(); }
                KeyCode::Esc => self.editing = false,
                _ => self.edit.key(code, mods),
            }
            return true;
        }
        let quitting = std::mem::take(&mut self.quitting);
        let n = self.files.as_ref().map_or(self.shown.len(), |f| f.hits.len()) as i64;
        let ts = match self.files.as_mut() { Some(f) => &mut f.table, None => &mut self.table };
        let mut mv = |d: i64| if n > 0 { ts.select(Some((ts.selected().unwrap_or(0) as i64 + d).clamp(0, n - 1) as usize)) };
        match code {
            KeyCode::Down | KeyCode::Char('j') => mv(1),
            KeyCode::Up | KeyCode::Char('k') => mv(-1),
            KeyCode::PageDown => mv(15),
            KeyCode::PageUp => mv(-15),
            KeyCode::Home | KeyCode::Char('g') => mv(-n),
            KeyCode::End | KeyCode::Char('G') => mv(n),
            KeyCode::Char('/') | KeyCode::Char('i') => { self.editing = true; self.edit.open(&self.query); }
            KeyCode::Esc => { self.files = None; self.asked.clear(); }
            KeyCode::Char('q') => {
                let run = self.downloads.iter().filter(|d| d.active()).count();
                if run == 0 || quitting { return false; }
                self.quitting = true;
                self.msg = format!("{run} downloads are running; q again quits (they go on from the same place next time)");
            }
            KeyCode::Char('t') | KeyCode::Tab | KeyCode::BackTab => {
                let k = KINDS.len();
                self.kind = if code == KeyCode::BackTab { (self.kind + k - 1) % k } else { (self.kind + 1) % k };
                self.files = None;
                self.refilter();
                // few of this type among the best results: search deeper for it
                if self.shown.len() < 50 && self.all.len() >= crate::K { self.search(); }
            }
            KeyCode::Char('s') => { self.sort = (self.sort + 1) % SORTS.len(); self.refilter(); }
            KeyCode::Char('X') => match self.downloads.iter().rev().find(|d| d.active()) {
                Some(d) => { d.cancel.store(true, Relaxed); self.msg = "download cancelled".into(); }
                None => self.downloads.clear(),
            },
            KeyCode::Enter => if let Some(h) = self.current() { if Kind::of(&h.name).playable() { self.play(h) } else { self.download(h) } },
            KeyCode::Char('d') => if let Some(h) = self.current() { self.download(h) },
            KeyCode::Char('f') if self.files.is_none() => if let Some(h) = self.current() { self.list(h) },
            KeyCode::Char('c') | KeyCode::Char('o') => if let Some(m) = self.current().and_then(|h| {
                let info = h.torrents.first().and_then(|x| bt::unhex(&x.0)).and_then(|ih| self.net.bt.get(&ih)).and_then(|t| t.info());
                bdx_search::magnet_as(&h, info.as_ref().and_then(|i| i.sha256.as_ref()))
            }) {
                self.msg = match if code == KeyCode::Char('c') { copy(&m) } else { open(&m) } {
                    Ok(()) => if code == KeyCode::Char('c') { "magnet link copied".into() } else { "opened in the torrent client".into() },
                    Err(e) => e,
                };
            },
            _ => {}
        }
        true
    }
}

pub fn run(query: String, kind: Kind, sort: Sort) -> anyhow::Result<()> {
    let rt = tokio::runtime::Runtime::new()?;
    let net = crate::start_net(&rt)?;
    let (tx, rx) = channel::<Ev>();
    {
        let tx = tx.clone();
        std::thread::spawn(move || {
            let _ = tx.send(match Index::open(&crate::index_base()) { Ok(i) => Ev::Index(Arc::new(i)), Err(e) => Ev::Msg(format!("the index is unavailable: {e}")) });
        });
    }
    let mut app = App { net: net.clone(), tx, idx: None, editing: query.is_empty(), edit: Default::default(), waiting: !query.is_empty(), query, seq: 0, searching: false,
        all: vec![], shown: vec![], kind: KINDS.iter().position(|k| k.0 == kind).unwrap_or(0), sort: SORTS.iter().position(|s| s.0 == sort).unwrap_or(0),
        table: TableState::default(), files: None, asked: String::new(), downloads: vec![], msg: "opening the index…".into(), quitting: false };
    let mut term = ratatui::init();
    let res = (|| -> std::io::Result<()> {
        loop {
            while let Ok(e) = rx.try_recv() { app.on(e); }
            term.draw(|f| app.draw(f))?;
            if event::poll(Duration::from_millis(150))? {
                if let Event::Key(k) = event::read()? { if k.kind == KeyEventKind::Press && !app.key(k.code, k.modifiers) { return Ok(()); } }
            }
        }
    })();
    ratatui::restore();
    // a finished download is in the downloads folder: its blocks are not needed any more
    for d in &app.downloads {
        if let (State::Done(_), Some((ih, _))) = (&*d.state.lock().unwrap(), d.hit.torrents.first()) { let _ = std::fs::remove_dir_all(net.cache.join(ih)); }
    }
    drop(app);
    rt.shutdown_timeout(Duration::from_millis(300));
    Ok(res?)
}
