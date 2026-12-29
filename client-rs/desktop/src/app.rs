//! State of the window and what the user can do with it. Blocking work (index, swarms) runs on tokio's blocking threads.

use crate::common::{clean, next_k, select, K, Order, Sort};
use crate::detail::Detail;
use crate::downloads::{self, key, Dl, Saved, St};
use crate::play::Stream;
use crate::progress::{self, Progress};
use crate::settings::{Ask, Settings, Unit, DEFS, STOPS};
use crate::fetch::{self, Net};
use crate::status::{self, Status};
use crate::kind::{Kind, KINDS};
use bdx_search::{Hit, Index};
use gpui_kit::component::input::{InputEvent, InputState};
use gpui_kit::component::slider::{SliderEvent, SliderState};
use gpui_kit::component::{Theme, ThemeMode};
use gpui_kit::{AppContext, Focusable, ClipboardItem, Context, Entity, FocusHandle, PathPromptOptions, ScrollStrategy, Subscription, Task, UniformListScrollHandle, Window};
use crate::peers::{self, Peers};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

const RECENT: usize = 8;
/// Typing pauses this long before a search starts by itself.
const TYPING: Duration = Duration::from_millis(350);

#[derive(Clone, Copy, PartialEq)]
pub enum View { Home, Search, Downloads, Settings }

/// The files of one torrent, shown in place of the results.
pub struct Files { pub name: String, pub hits: Vec<Hit>, pub sort: Order }

/// The edge between two columns while the mouse holds it: the column right of it, the one left (none: the file name), where it began.
pub struct ColDrag { pub right: usize, pub left: Option<usize>, pub x: gpui_kit::Pixels, pub from: [f32; 3] }

/// A number on the settings page: where it is written, and for times the slider that goes with it.
pub struct Field {
    /// Its place in DEFS.
    pub n: usize,
    pub input: Entity<InputState>,
    pub slider: Option<Entity<SliderState>>,
    /// The text is no such number.
    pub bad: bool,
}

/// The stop of the slider next to a time.
fn stop(secs: u64) -> f32 { STOPS.iter().enumerate().min_by_key(|s| s.1.abs_diff(secs)).map_or(0.0, |s| s.0 as f32) }

pub struct App {
    pub net: Arc<Net>,
    pub idx: Option<Arc<Index>>,
    pub view: View,
    pub input: Entity<InputState>,
    pub list_focus: FocusHandle,
    /// Has the focus while no list and no field does: keys work only inside something focused.
    pub page_focus: FocusHandle,
    pub scroll: UniformListScrollHandle,
    /// Widths of the result columns as the user set them (see ui::COLS), as they fit the window, and the edge being dragged.
    pub cols: [f32; 3],
    pub fit: [f32; 3],
    pub drag: Option<ColDrag>,
    /// The width of the panel: the one asked for, the one there is room for, and the mouse and the width where dragging began.
    pub side_w: f32,
    pub side_fit: f32,
    pub side_drag: Option<(gpui_kit::Pixels, f32)>,
    pub peers: Arc<Peers>,
    /// Rows on the screen, and the torrents they were last searched for.
    pub seen: std::ops::Range<usize>,
    want: Vec<[u8; 20]>,
    /// The query the results are for.
    pub query: String,
    /// The query being searched for, and the one to search for after it.
    busy: Option<String>,
    next: Option<String>,
    typing: Option<Task<()>>,
    all: Vec<Hit>,
    pub shown: Vec<Hit>,
    /// Results of each kind, in the order of KINDS.
    pub counts: Vec<usize>,
    pub kind: usize,
    pub sort: Order,
    pub sel: usize,
    pub files: Option<Files>,
    /// What the panel tells about the selected file.
    pub detail: Option<Detail>,
    /// Subtitles found for films, by name and size.
    pub films: HashMap<(String, u64), crate::subs::Film>,
    /// The marks beside the names of files that were on the screen.
    pub marks: std::cell::RefCell<HashMap<(String, u32), std::rc::Rc<Vec<String>>>>,
    /// The width of the name column with its marks.
    pub name_w: f32,
    /// Whether the window has room for the panel.
    pub panel: bool,
    /// The result selected before the files of its torrent were opened.
    was: usize,
    /// The torrent whose file list was asked for.
    pub asked: String,
    pub dls: Vec<Dl>,
    next_id: usize,
    pub recent: Vec<String>,
    pub dir: PathBuf,
    pub set: Settings,
    /// The numbers on the settings page.
    pub fields: Vec<Field>,
    /// The one being written in.
    writing: Option<usize>,
    file: PathBuf,
    saved_at: Instant,
    pub msg: String,
    pub status: Status,
    /// How long the last search took, from the start to the results.
    pub ms: f64,
    /// Index requests it took.
    pub reqs: usize,
    /// Files whose cached data is to be deleted when nothing reads it any more, with all their torrents.
    trash: Vec<(Hit, Instant)>,
    /// The row that asks what to do with its files.
    pub asking: Option<usize>,
    /// Taken off the list with what they had left in the cache.
    pub kept: Vec<Dl>,
    /// Results asked for so far; nothing is left to ask for; more of them are on their way.
    k: usize,
    whole: bool,
    /// Gives up the search that runs.
    pub stop: bdx_search::http::Stop,
    pub more: bool,
    found_at: Instant,
    /// Peer counts changed since the rows were sorted.
    moved: bool,
    sorted_at: Instant,
    disk_at: Instant,
    disk_busy: bool,
    /// Files whose swarms work for us, and when they were last needed.
    used: HashMap<(String, u32), Instant>,
    /// Files playing now.
    pub streams: Vec<Stream>,
    /// The bar in the search field, while a search runs.
    pub bar: Option<Progress>,
    /// "87.3M files in 12.7M torrents", once the index is open.
    pub about: String,
    _subs: Vec<Subscription>,
}

impl App {
    pub fn new(net: Arc<Net>, saved: Saved, file: PathBuf, window: &mut Window, cx: &mut Context<Self>) -> App {
        let input = cx.new(|cx| InputState::new(window, cx).placeholder("File name, title, author"));
        let mut subs = vec![
            cx.subscribe_in(&input, window, |me, input, ev: &InputEvent, window, cx| match ev {
                InputEvent::Change => { let q = input.read(cx).value().trim().to_string(); me.typed(q, cx); }
                InputEvent::PressEnter { .. } => {
                    let q = input.read(cx).value().trim().to_string();
                    if q.is_empty() { return; }
                    me.remember(&q);
                    me.search(q, cx);
                    window.focus(&me.list_focus, cx);
                }
                _ => {}
            }),
            cx.observe_window_appearance(window, |me, window, cx| { me.dress(window, cx); cx.notify(); }),
            cx.on_app_quit(|me, _| { me.save(); async {} }),
        ];
        input.update(cx, |i, cx| i.focus(window, cx));
        let mut fields = vec![];
        for (n, d) in DEFS.iter().enumerate() {
            let &Ask::Num { unit, zero, .. } = &d.ask else { continue };
            let (i, v) = (fields.len(), saved.set.at(n));
            let input = cx.new(|cx| InputState::new(window, cx).placeholder(zero.unwrap_or("")).validate(move |t, _| unit.typing(t)).default_value(d.number(v)));
            subs.push(cx.subscribe_in(&input, window, move |me, _, ev: &InputEvent, window, cx| match ev {
                InputEvent::Change => if std::mem::take(&mut me.fields[i].bad) { cx.notify(); },
                InputEvent::PressEnter { .. } => me.written(i, false, window, cx),
                _ => {}
            }));
            let slider = (unit == Unit::Time).then(|| cx.new(|_| SliderState::new().min(0.0).max((STOPS.len() - 1) as f32).step(1.0).default_value(stop(v))));
            if let Some(s) = &slider {
                subs.push(cx.subscribe_in(s, window, move |me, _, ev: &SliderEvent, window, cx| {
                    let (SliderEvent::Change(at) | SliderEvent::Release(at)) = ev;
                    let v = STOPS[(at.end().round() as usize).min(STOPS.len() - 1)];
                    // while it moves only the numbers follow: what falls out of the buffer is deleted when it is let go
                    if matches!(ev, SliderEvent::Release(_)) { me.choose(n, v, window, cx); }
                    else { me.fields[i].bad = false; me.fields[i].input.clone().update(cx, |f, cx| f.set_value(DEFS[n].number(v), window, cx)); cx.notify(); }
                }));
            }
            fields.push(Field { n, input, slider, bad: false });
        }
        let mut me = App {
            net, idx: None, view: View::Home, input, list_focus: cx.focus_handle(), page_focus: cx.focus_handle(), scroll: UniformListScrollHandle::new(),
            cols: saved.cols.unwrap_or(crate::ui::COLS), fit: crate::ui::COLS, drag: None, side_w: saved.side.unwrap_or(crate::ui::SIDE), side_fit: crate::ui::SIDE, side_drag: None, peers: Default::default(), seen: 0..0, want: vec![], query: String::new(), busy: None, next: None,
            typing: None, all: vec![], shown: vec![], counts: vec![0; KINDS.len()], kind: saved.set.get("kind") as usize, set: saved.set, fields, writing: None, sort: Order::BEST, sel: 0, files: None, detail: None, films: HashMap::new(), marks: Default::default(), name_w: 0.0, panel: false, was: 0, asked: String::new(), next_id: saved.dls.len(),
            dls: saved.dls, recent: saved.recent, dir: saved.dir.unwrap_or_else(fetch::downloads_dir), file, saved_at: Instant::now(), msg: "opening the index".into(), status: Status::new(), ms: 0.0, reqs: 0, trash: vec![], asking: None, kept: saved.kept, k: 0, whole: true, stop: Default::default(), more: false, found_at: Instant::now(), moved: false, sorted_at: Instant::now(), disk_at: Instant::now(), disk_busy: false, used: HashMap::new(), streams: vec![], bar: None,
            about: String::new(), _subs: subs,
        };
        me.open_index(cx);
        for d in me.dls.iter_mut().filter(|d| d.st == St::Run) { d.wait(); }
        me.apply(window, cx);
        me.next_turn();
        cx.spawn(async move |this, cx| loop {
            cx.background_executor().timer(Duration::from_millis(500)).await;
            if this.update(cx, |me, cx| me.tick(cx)).is_err() { break; }
        }).detach();
        cx.spawn(async move |this, cx| loop {
            cx.background_executor().timer(Duration::from_millis(150)).await;
            if this.update(cx, |me, cx| me.count_peers(cx)).is_err() { break; }
        }).detach();
        me
    }

    /// Looks for the peers of what is on the screen. Another search, a scroll or another page stops what is no longer needed
    /// at once; new searches start when the list stands still.
    fn count_peers(&mut self, cx: &mut Context<Self>) {
        self.grow(cx);
        crate::subs::HOLD.store(self.searching(), std::sync::atomic::Ordering::Relaxed);
        self.look_inside(cx);
        let mut want = vec![];
        if self.view == View::Search && !self.stale() && self.typing.is_none() && self.files.is_none() {
            let mut had = std::collections::HashSet::new();
            let rows = self.shown.get(self.sel).into_iter().chain(self.shown.iter().skip(self.seen.start).take(self.seen.len()));
            want.extend(rows.flat_map(peers::hashes).filter(|h| had.insert(*h)));
        }
        if want != self.want { self.peers.only(&want); self.want = want; }
        // a download or a player needs the network more
        else if !want.is_empty() { let mut had = std::collections::HashSet::new();
            let all: Vec<_> = self.shown.iter().flat_map(peers::hashes).filter(|h| had.insert(*h)).take(500).collect();
            self.peers.find(&self.net.rt, &self.net.bt.dht, &want, &all, if self.dls.iter().any(Dl::active) { 8 } else { 40 }); }
        if self.peers.news() { self.moved = true; cx.notify(); }
        // sorted by peers: the rows follow the counts, not more often than one can read
        if self.moved && self.sort.by == Sort::Peers && self.files.is_none() && self.sorted_at.elapsed() > Duration::from_millis(700) { self.resort(); cx.notify(); }
    }

    /// Runs blocking work off the UI thread and hands its result to `done`.
    pub fn job<T: Send + 'static>(&self, cx: &mut Context<Self>, work: impl FnOnce() -> T + Send + 'static, done: impl FnOnce(&mut Self, T, &mut Context<Self>) + 'static) {
        // a thread of its own: the shared ones may all be taken, and a search must not wait for them
        let (tx, h) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || { let _ = tx.send(work()); });
        cx.spawn(async move |this, cx| {
            let Ok(r) = h.await else { return };
            let _ = this.update(cx, |me, cx| { done(me, r, cx); cx.notify(); });
        }).detach();
    }

    fn open_index(&mut self, cx: &mut Context<Self>) {
        let base = std::env::var("BDX_INDEX").unwrap_or_else(|_| bdx_search::BASE.into());
        self.job(cx, move || Index::open(&base).map_err(|e| e.to_string()), |me, r, cx| match r {
            Ok(i) => {
                let n = |k: &str| i.manifest()[k].as_f64().unwrap_or(0.0) / 1e6;
                me.about = format!("{:.1}M files in {:.1}M torrents", n("ndocs"), n("ntorrents"));
                me.status.index = i.manifest()["updated"].as_u64().map(|t| (n("ndocs"), t));
                me.msg.clear();
                me.idx = Some(Arc::new(i));
                if let Some(q) = me.next.take() { me.search(q, cx); }
            }
            Err(e) => {
                me.msg = format!("the index is unavailable ({e}), trying again");
                cx.spawn(async move |this, cx| {
                    cx.background_executor().timer(Duration::from_secs(5)).await;
                    let _ = this.update(cx, |me, cx| me.open_index(cx));
                }).detach();
            }
        });
    }

    /// Back to the empty start page.
    pub fn reset(&mut self, cx: &mut Context<Self>) { self.files = None; self.view = View::Search; self.typed(String::new(), cx); }

    fn typed(&mut self, q: String, cx: &mut Context<Self>) {
        cx.notify();
        self.typing = None;
        if q.is_empty() {
            self.next = None;
            self.query.clear();
            (self.more, self.whole, self.found_at) = (false, true, Instant::now());
            self.all.clear();
            self.refilter();
            if self.view == View::Search { self.view = View::Home; }
            return;
        }
        if q.chars().count() < 3 || q == self.query || !self.set.on("typing") { return; }
        self.typing = Some(cx.spawn(async move |this, cx| {
            cx.background_executor().timer(TYPING).await;
            let _ = this.update(cx, |me, cx| me.search(q, cx));
        }));
    }

    pub fn searching(&self) -> bool { self.busy.is_some() || self.next.is_some() }

    /// The flag that gives up the search about to start.
    fn new_stop(&mut self) -> bdx_search::http::Stop { self.stop = Default::default(); self.stop.clone() }

    /// One search at a time: a new one stops the one that runs, only the latest wish is kept.
    pub fn search(&mut self, q: String, cx: &mut Context<Self>) {
        cx.notify();
        self.typing = None;
        self.view = View::Search;
        self.files = None;
        self.asked.clear();
        self.show_bar(cx);
        if self.busy.as_ref() == Some(&q) { return; }
        // what runs now is for another query: the line is for this one
        self.stop.store(true, std::sync::atomic::Ordering::Relaxed);
        let Some(idx) = self.idx.clone().filter(|_| self.busy.is_none()) else { self.next = Some(q); return };
        self.busy = Some(q.clone());
        let stop = self.new_stop();
        self.job(cx, move || { let t0 = Instant::now(); bdx_search::http::stoppable(Some(stop), || idx.search_quick(&q, K)).map(|h| (h.0, t0.elapsed().as_secs_f64() * 1000.0, h.1.more)).map_err(|e| e.to_string()) }, |me, r, cx| {
            let q = me.busy.take().unwrap_or_default();
            if let Some(n) = me.next.take().filter(|n| *n != q) { me.search(n, cx); return; }
            // cleared while the search ran
            if me.input.read(cx).value().trim().is_empty() { return; }
            match r {
                Ok((h, ms, more)) => { me.whole = h.len() < K && !more; me.k = K; me.more = false; me.found_at = Instant::now(); me.all = h; me.query = q; me.ms = ms; if let Some(b) = &mut me.bar { b.step(bdx_search::http::reads(), true); me.reqs = b.requests().1; } me.msg.clear(); me.refilter(); }
                Err(e) => me.msg = format!("search failed: {e}"),
            }
        });
    }

    /// Gets more results of the same query when the list needs them. They go below those that are here, and a new search does
    /// not wait for them.
    fn grow(&mut self, cx: &mut Context<Self>) {
        // a moment for the one who is still typing
        if self.more || self.whole || self.searching() || self.typing.is_some() || self.query.is_empty() || self.view != View::Search || self.files.is_some() || self.found_at.elapsed() < Duration::from_millis(400) { return; }
        let (Some(idx), Some(k)) = (self.idx.clone(), next_k(self.k, self.shown.len(), self.seen.end, self.seen.start > 0)) else { return };
        self.more = true;
        let (q, was, at) = (self.query.clone(), bdx_search::http::reads().0, self.found_at);
        cx.notify();
        let stop = self.new_stop();
        let gone = stop.clone();
        self.job(cx, move || bdx_search::http::stoppable(Some(stop), || idx.search(&q, k)).map(|h| h.0).map_err(|e| e.to_string()), move |me, r, _| {
            // another search came meanwhile
            if me.found_at != at { return; }
            me.more = false;
            if gone.load(std::sync::atomic::Ordering::Relaxed) { return; }
            me.k = k;
            let h = match r { Ok(h) => h, Err(e) => { me.whole = true; me.msg = format!("no more results: {e}"); return } };
            me.whole = h.len() < k;
            me.reqs += bdx_search::http::reads().0.saturating_sub(was);
            let had: std::collections::HashSet<_> = me.all.iter().filter_map(|h| key(h).cloned()).collect();
            me.all.extend(h.into_iter().filter(|h| key(h).is_some_and(|k| !had.contains(k))));
            me.resort();
            me.count_kinds();
        });
    }

    /// Moves the bar until the search is over; a search that takes over from another one keeps its bar.
    fn show_bar(&mut self, cx: &mut Context<Self>) {
        if self.bar.is_some() { return; }
        self.bar = Some(Progress::new(bdx_search::http::reads()));
        cx.spawn(async move |this, cx| loop {
            cx.background_executor().timer(progress::FRAME).await;
            let on = this.update(cx, |me, cx| {
                let busy = me.searching();
                if !me.bar.as_mut().is_some_and(|b| b.step(bdx_search::http::reads(), busy)) { me.bar = None; }
                cx.notify();
                me.bar.is_some()
            });
            if !on.unwrap_or(false) { break; }
        }).detach();
    }

    /// What the search does now: "34 of 52 requests, 1.2 s".
    pub fn doing(&self) -> Option<String> {
        if self.view != View::Search || !self.searching() { return None; }
        if self.idx.is_none() { return Some("opening the index".into()); }
        self.bar.as_ref().map(Progress::says)
    }

    /// "found in 170ms", while the results are those of the text in the field.
    pub fn found(&self, cx: &gpui_kit::App) -> Option<String> {
        if self.view != View::Search || self.searching() || self.query.is_empty() || self.input.read(cx).value().trim() != self.query { return None; }
        Some(format!("{} in {:.0}ms", if self.all.is_empty() { "nothing found" } else { "found" }, self.ms))
    }

    fn order_rows(&mut self) {
        self.shown = select(&self.all, KINDS[self.kind].0);
        self.moved = false;
        self.sorted_at = Instant::now();
        // the numbers the column shows
        let live = self.peers.clone();
        self.sort.apply(&mut self.shown, |h| live.of(h).map_or(h.peers, |n| n.0));
    }

    fn refilter(&mut self) {
        self.order_rows();
        self.count_kinds();
        self.pick(0);
    }

    pub fn set_query(&mut self, q: String, window: &mut Window, cx: &mut Context<Self>) {
        self.input.update(cx, |i, cx| i.set_value(q.clone(), window, cx));
        self.remember(&q);
        self.search(q, cx);
        window.focus(&self.list_focus, cx);
    }

    pub fn set_kind(&mut self, k: usize, cx: &mut Context<Self>) {
        self.kind = k;
        self.refilter();
        cx.notify();
    }

    fn count_kinds(&mut self) {
        self.counts = KINDS.iter().map(|k| if k.0 == Kind::All { self.all.len() } else { self.all.iter().filter(|h| Kind::of(&h.name) == k.0).count() }).collect();
    }

    /// Sorts again without moving the view; the selected file stays selected, unless it is just the first one.
    fn resort(&mut self) {
        let was = self.shown.get(self.sel).filter(|_| self.sel > 0).and_then(|h| key(h).cloned());
        self.order_rows();
        if let Some(i) = was.and_then(|k| self.shown.iter().position(|h| key(h) == Some(&k))) { self.sel = i; }
    }

    /// A click on the head of a column, in the results or in the files of a torrent.
    pub fn sort_by(&mut self, by: Sort, cx: &mut Context<Self>) {
        if let Some(f) = &mut self.files {
            f.sort = f.sort.click(by);
            f.hits.sort_by_key(|h| h.torrents.first().map(|t| t.1));
            f.sort.apply(&mut f.hits, |h| h.peers);
            self.pick(0);
        } else {
            self.sort = self.sort.click(by);
            self.refilter();
        }
        cx.notify();
    }

    pub fn order(&self) -> Order { self.files.as_ref().map_or(self.sort, |f| f.sort) }

    /// Forgets one recent search, or all of them.
    pub fn forget(&mut self, q: Option<&str>, window: &mut Window, cx: &mut Context<Self>) {
        self.recent.retain(|r| q.is_some_and(|q| r != q));
        self.save();
        self.input.update(cx, |i, cx| i.focus(window, cx));
        cx.notify();
    }

    fn remember(&mut self, q: &str) {
        if !self.set.on("recent") { return; }
        self.recent.retain(|r| r != q);
        self.recent.insert(0, q.to_string());
        self.recent.truncate(RECENT);
        self.save();
    }

    pub fn tags(&self, h: &Hit) -> std::rc::Rc<Vec<String>> {
        let mut m = self.marks.borrow_mut();
        if m.len() > 20_000 { m.clear(); }
        let Some(k) = key(h) else { return Default::default() };
        if let Some(t) = m.get(k) { return t.clone(); }
        let t = std::rc::Rc::new(crate::detail::tags(h));
        m.insert(k.clone(), t.clone());
        t
    }

    pub fn hits(&self) -> &[Hit] { self.files.as_ref().map_or(&self.shown, |f| &f.hits) }
    /// The results belong to another query than the one being searched for.
    pub fn stale(&self) -> bool { self.files.is_none() && self.busy.as_ref().or(self.next.as_ref()).is_some_and(|q| *q != self.query) }
    /// The selected file for a key press: never one of the old results while new ones are on their way.
    pub fn target(&self) -> Option<Hit> { if self.stale() { None } else { self.current().cloned() } }
    pub fn current(&self) -> Option<&Hit> { self.hits().get(self.sel) }

    pub fn pick(&mut self, i: usize) {
        self.sel = i.min(self.hits().len().saturating_sub(1));
        self.scroll.scroll_to_item(self.sel, ScrollStrategy::Nearest);
    }

    pub fn step(&mut self, d: isize, window: &mut Window, cx: &mut Context<Self>) {
        if self.view != View::Search { return; }
        // the first arrow press in the search field only moves to the list
        if !self.list_focus.is_focused(window) { window.focus(&self.list_focus, cx); } else { self.pick(self.sel.saturating_add_signed(d)); }
        cx.notify();
    }

    pub fn dl_of(&self, h: &Hit) -> Option<&Dl> { self.dls.iter().find(|d| key(&d.hit) == key(h)) }

    pub fn get(&mut self, h: Hit, window: &mut Window, cx: &mut Context<Self>) {
        if self.dl_of(&h).is_some() { if self.view != View::Downloads { self.toggle_downloads(window, cx); } return; }
        if !self.query.is_empty() { let q = self.query.clone(); self.remember(&q); }
        self.next_id += 1;
        self.kept.retain(|k| key(&k.hit) != key(&h));
        self.dls.insert(0, Dl::new(self.next_id, h, St::Wait));
        self.next_turn();
        self.save();
        cx.notify();
    }

    pub fn play(&mut self, h: Hit, cx: &mut Context<Self>) {
        if let Some(St::Done(p)) = self.dl_of(&h).map(|d| d.st.clone()) { self.open_file(p, cx); return; }
        if !Kind::of(&h.name).playable() { self.msg = "only video and audio can be played before they are downloaded".into(); cx.notify(); return; }
        self.streams.retain(|s| s.player().end.is_none());
        if self.streams.iter().any(|s| key(&s.hit) == key(&h)) { return; }
        self.msg.clear();
        // what is played is a download like any other: on the list, with the same bar
        match self.dls.iter_mut().find(|d| key(&d.hit) == key(&h)) {
            // it is wanted in the folder anyway
            Some(d) if d.st == St::Wait => d.start(&self.net, self.idx.clone(), &self.dir),
            Some(d) => d.play(),
            None => {
                self.next_id += 1;
                self.kept.retain(|k| key(&k.hit) != key(&h));
                let mut d = Dl::new(self.next_id, h.clone(), St::Paused);
                d.play();
                d.stream = true;
                self.dls.insert(0, d);
            }
        }
        self.windows();
        self.save();
        self.next_id += 1;
        self.streams.push(Stream::start(self.next_id, h.clone(), clean(&h.name), self.net.clone(), self.idx.clone(), self.set.player()));
        cx.notify();
    }

    /// Closes the player, or the line that says why it failed.
    pub fn stop_stream(&mut self, id: usize, cx: &mut Context<Self>) {
        self.streams.retain(|s| s.id != id || { s.stop(); s.player().end.is_none() });
        self.settle();
        cx.notify();
    }

    /// Pauses what was coming only for a player that is closed now, and stops the swarms of files nobody needs any more.
    fn settle(&mut self) -> bool {
        let live: Vec<_> = self.streams.iter().filter(|s| s.player().end.is_none()).filter_map(|s| key(&s.hit).cloned()).collect();
        let mut changed = false;
        for d in self.dls.iter_mut().filter(|d| d.st == St::Play && !key(&d.hit).is_some_and(|k| live.contains(k))) { d.pause(); changed = true; }
        let need: Vec<_> = live.into_iter().chain(self.dls.iter().filter(|d| d.active()).filter_map(|d| key(&d.hit).cloned())).collect();
        for k in &need { self.used.insert(k.clone(), Instant::now()); }
        let bt = &self.net.bt;
        // a moment later: the reader of a stopped download closes its connection within a second
        self.used.retain(|k, t| {
            if need.contains(k) || t.elapsed() < Duration::from_secs(2) { return true; }
            if let Some(ih) = bt::unhex(&k.0) { bt.release(&ih, k.1 as usize); }
            false
        });
        // what was removed from the list, or saved to the folder, does not stay in the cache
        let (dls, kept, net, films) = (&self.dls, &self.kept, &self.net, &self.films);
        self.trash.retain(|(h, t)| {
            let Some(k) = key(h) else { return false };
            if dls.iter().any(|d| !d.done() && key(&d.hit) == Some(k)) { return false; }
            if need.contains(k) || t.elapsed() < Duration::from_secs(3) || films.get(&crate::subs::film_key(h)).is_some_and(|f| f.coming()) { return true; }
            let busy: std::collections::HashSet<&str> = dls.iter().filter(|d| !d.done()).chain(kept).flat_map(|d| d.hit.torrents.iter().map(|t| t.0.as_str())).collect();
            let wipe: Vec<[u8; 20]> = h.torrents.iter().filter(|t| !busy.contains(t.0.as_str())).filter_map(|t| bt::unhex(&t.0)).collect();
            if let Some(ih) = bt::unhex(&k.0) { let (bt, fi) = (net.bt.clone(), k.1 as usize); net.rt.spawn_blocking(move || bt.forget(&ih, fi, &wipe)); }
            false
        });
        changed
    }

    /// Stops everything that writes when the disk is nearly full.
    fn watch_disk(&mut self, cx: &mut Context<Self>) {
        if self.disk_at.elapsed() < Duration::from_secs(5) && self.status.disk.is_some() || self.disk_busy { return; }
        self.disk_busy = true;
        self.disk_at = Instant::now();
        let cache = self.net.cache.clone();
        self.job(cx, move || status::disk(&cache), |me, disk, _| {
            me.disk_busy = false;
            me.status.disk = Some(disk);
            let free = disk.1;
            if !me.dls.iter().any(Dl::active) || free.is_none_or(|f| f >= me.set.get("disk")) { return; }
            for s in &me.streams { s.stop(); }
            for d in &mut me.dls { d.pause(); }
            me.msg = "the disk is almost full: downloads are paused".into();
            me.save();
        });
    }

    pub fn open_file(&mut self, p: PathBuf, cx: &mut Context<Self>) {
        if p.exists() { cx.open_with_system(&p); } else { self.msg = format!("{} is no longer there", p.display()); cx.notify(); }
    }

    pub fn copy_magnet(&mut self, h: &Hit, cx: &mut Context<Self>) {
        let info = h.torrents.first().and_then(|x| bt::unhex(&x.0)).and_then(|ih| self.net.bt.get(&ih)).and_then(|t| t.info());
        self.msg = match bdx_search::magnet_as(h, info.as_ref().and_then(|i| i.sha256.as_ref())) {
            Some(m) => { cx.write_to_clipboard(ClipboardItem::new_string(m)); "magnet link copied".into() }
            None => "this file has no magnet link".into(),
        };
        cx.notify();
    }

    pub fn list_files(&mut self, h: Hit, cx: &mut Context<Self>) { self.list_copy(h, 0, None, cx) }

    /// Another file was selected: what its name says, and in the background the other versions among the results.
    pub fn look(&mut self, cx: &mut Context<Self>) {
        let Some(h) = self.current().cloned() else { self.detail = None; return };
        let Some(k) = key(&h).cloned() else { return };
        if self.detail.as_ref().is_some_and(|d| d.key == k) { return; }
        self.detail = Some(Detail::new(&h, k.clone()));
        if self.files.is_some() || Kind::of(&h.name) != Kind::Video { return; }
        let among: Vec<Hit> = self.shown.iter().take(3000).cloned().collect();
        self.job(cx, move || crate::detail::versions(&h, &among), move |me, v, _| if let Some(d) = me.detail.as_mut().filter(|d| d.key == k) { d.versions = v; });
    }

    /// The selection stands still: asks the swarm what else is in the torrent. Playing starts sooner too, as it needs the same.
    fn look_inside(&mut self, cx: &mut Context<Self>) {
        if self.view != View::Search || !self.panel || self.stale() || self.typing.is_some() { return; }
        let Some(d) = self.detail.as_mut().filter(|d| !d.asked && d.since.elapsed() > Duration::from_millis(600)) else { return };
        d.asked = true;
        let (k, net) = (d.key.clone(), self.net.clone());
        if let Some(h) = self.current().cloned() { self.glance_subs(&h, cx); }
        self.job(cx, move || net.torrent(&k.0).and_then(|t| net.rt.block_on(t.wait_info(Duration::from_secs(30)))).is_none().then_some(k),
            |me, none, _| if let Some(d) = me.detail.as_mut().filter(|d| none.as_ref() == Some(&d.key)) { d.silent = true; });
    }

    /// What is in a torrent, once a peer told.
    pub fn inside(&self, ih: &str) -> Option<Arc<bt::torrent::Info>> { self.net.bt.get(&bt::unhex(ih)?)?.info() }

    /// Selects a result that is somewhere in the list.
    pub fn pick_hit(&mut self, h: &Hit) { if let Some(i) = self.hits().iter().position(|x| key(x) == key(h)) { self.pick(i); } }

    /// Asks the swarm of one of the file's torrents for the list of all files there; `at`: the one to select, if not this file.
    pub fn list_copy(&mut self, h: Hit, copy: usize, at: Option<u32>, cx: &mut Context<Self>) {
        let Some((ih, fi)) = h.torrents.get(copy).cloned() else { return };
        let fi = at.unwrap_or(fi);
        if self.asked == ih { return; }
        self.msg = "asking the swarm for the file list".into();
        self.asked = ih.clone();
        let (net, peers) = (self.net.clone(), h.peers);
        self.job(cx, move || {
            let i = net.torrent(&ih).and_then(|t| net.rt.block_on(t.wait_info(Duration::from_secs(45))));
            let f = i.map(|i| Files { name: i.name.clone(), sort: Order::BEST, hits: i.files.iter().enumerate().map(|(n, f)| Hit {
                name: f.path.split_once('/').map_or(f.path.as_str(), |x| x.1).to_string(), size: f.len, peers, torrent: i.name.clone(), fuzzy: false, torrents: vec![(ih.clone(), n as u32)],
            }).collect() });
            (ih, f)
        }, move |me, (ih, f), _| {
            if me.asked != ih { return; }
            me.asked.clear();
            match f { Some(f) => { me.msg.clear(); me.was = me.sel; me.files = Some(f); me.pick(fi as usize); } None => me.msg = "no peer answered with the file list".into() }
        });
        cx.notify();
    }

    pub fn back(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.asking.take().is_some() { cx.notify(); return; }
        if matches!(self.view, View::Downloads | View::Settings) { self.toggle_page(self.view, window, cx); }
        else if self.files.take().is_some() { self.pick(self.was); }
        else { self.focus_input(window, cx); }
        self.asked.clear();
        cx.notify();
    }

    pub fn focus_input(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if matches!(self.view, View::Downloads | View::Settings) { self.toggle_page(self.view, window, cx); }
        self.input.update(cx, |i, cx| i.focus(window, cx));
        cx.notify();
    }

    pub fn toggle_downloads(&mut self, window: &mut Window, cx: &mut Context<Self>) { self.toggle_page(View::Downloads, window, cx); }

    /// Opens the page, or goes back from it to the search.
    pub fn toggle_page(&mut self, page: View, window: &mut Window, cx: &mut Context<Self>) {
        self.asking = None;
        self.view = if self.view != page { page } else if self.query.is_empty() && !self.searching() { View::Home } else { View::Search };
        match self.view {
            View::Downloads | View::Settings => window.focus(&self.page_focus, cx),
            View::Search => window.focus(&self.list_focus, cx),
            View::Home => self.input.update(cx, |i, cx| i.focus(window, cx)),
        }
        cx.notify();
    }

    /// Pause, resume or try again.
    pub fn toggle(&mut self, id: usize, cx: &mut Context<Self>) {
        let Some(d) = self.dls.iter_mut().find(|d| d.id == id) else { return };
        match d.st { St::Run => d.pause(), St::Play | St::Wait => d.start(&self.net, self.idx.clone(), &self.dir), St::Paused | St::Failed(_) => { d.wait(); self.next_turn(); } _ => {} }
        self.save();
        cx.notify();
    }

    pub fn toggle_all(&mut self, cx: &mut Context<Self>) {
        if self.dls.iter().any(|d| matches!(d.st, St::Run | St::Wait)) { self.dls.iter_mut().for_each(Dl::pause); }
        else { for d in self.dls.iter_mut().filter(|d| d.st == St::Paused && !d.whole() && !d.stream) { d.wait(); } self.next_turn(); }
        self.save();
        cx.notify();
    }

    /// Takes a download off the list; a finished file stays on disk.
    /// Takes a row off the list. With files on the disk it asks first what to do with them.
    pub fn ask_remove(&mut self, id: usize, cx: &mut Context<Self>) {
        let Some(d) = self.dls.iter().find(|d| d.id == id) else { return };
        let files = match &d.st { St::Done(p) => p.is_file(), _ => d.got > 0 };
        if files { self.asking = Some(id); cx.notify(); } else { self.remove(id, true, cx); }
    }

    /// The files of what was removed from the list without them.
    pub fn drop_kept(&mut self, cx: &mut Context<Self>) {
        self.trash.extend(self.kept.drain(..).map(|d| (d.hit, Instant::now())));
        self.save();
        cx.notify();
    }

    /// `files`: what was downloaded goes too, from the folder or from the cache.
    pub fn remove(&mut self, id: usize, files: bool, cx: &mut Context<Self>) {
        self.asking = None;
        if let Some(St::Done(p)) = self.dls.iter().find(|d| d.id == id).filter(|_| files).map(|d| &d.st) {
            if let Err(e) = std::fs::remove_file(p) {
                if e.kind() != std::io::ErrorKind::NotFound { self.msg = format!("{} was not deleted: {e}", p.display()); cx.notify(); return; }
            }
        }
        if let Some(k) = self.dls.iter().find(|d| d.id == id).and_then(|d| key(&d.hit).cloned()) {
            for s in self.streams.iter().filter(|s| key(&s.hit) == Some(&k)) { s.stop(); }
        }
        self.msg.clear();
        if let Some(i) = self.dls.iter().position(|d| d.id == id) {
            let mut d = self.dls.remove(i);
            d.stop();
            if files { for p in &d.subs { let _ = std::fs::remove_file(p); } }
            if files || d.done() || d.got == 0 { self.trash.push((d.hit, Instant::now())); } else { d.st = St::Paused; self.kept.push(d); }
        }
        self.save();
        cx.notify();
    }

    pub fn choose_dir(&mut self, cx: &mut Context<Self>) {
        let ask = cx.prompt_for_paths(PathPromptOptions { files: false, directories: true, multiple: false, prompt: None });
        cx.spawn(async move |this, cx| {
            let Ok(Ok(Some(p))) = ask.await else { return };
            let _ = this.update(cx, |me, cx| { if let Some(p) = p.into_iter().next() { me.dir = p; me.save(); cx.notify(); } });
        }).detach();
    }

    fn tick(&mut self, cx: &mut Context<Self>) {
        self.windows();
        self.tick_subs(cx);
        let mut changed = false;
        let mut live = false;
        let mut ended = vec![];
        for d in &mut self.dls {
            let (was, ran) = (d.done(), d.active());
            live |= d.active();
            changed |= d.tick(&self.net);
            if d.done() && !was { self.trash.push((d.hit.clone(), Instant::now())); ended.push(d.hit.clone()); }
            let end = match &d.st { St::Done(_) if !was => "Downloaded", St::Failed(_) if ran => "Download failed", _ => continue };
            if self.set.on("notify") { notify(end, clean(&d.hit.name)); }
        }
        for h in ended { self.hand_subs(&h); }
        changed |= self.next_turn();
        self.watch_disk(cx);
        let playing = !self.streams.is_empty();
        self.streams.retain(|s| !matches!(s.player().end, Some(Ok(()))));
        changed |= self.settle();
        if changed || live && self.saved_at.elapsed() > Duration::from_secs(10) { self.save(); }
        let news = self.status.tick(&self.net);
        if live || changed || playing || news { cx.notify(); }
    }

    pub fn save(&mut self) {
        self.saved_at = Instant::now();
        if let Err(e) = downloads::save(&self.file, &self.dls, &self.kept, &self.recent, &self.dir, &self.cols, self.side_w, &self.set) { self.msg = format!("the download list was not saved: {e}"); }
    }

    /// Starts what waits, the oldest first, while the settings allow one more. True when something started.
    fn next_turn(&mut self) -> bool {
        let most = match self.set.get("at-once") { 0 => usize::MAX, n => n as usize };
        let mut any = false;
        while self.dls.iter().filter(|d| d.st == St::Run).count() < most {
            let Some(d) = self.dls.iter_mut().rev().find(|d| d.st == St::Wait) else { break };
            d.start(&self.net, self.idx.clone(), &self.dir);
            any = true;
        }
        any
    }

    /// Tells the swarms which files are kept only around the place they are played at. What was once wanted as a whole is not cut.
    fn windows(&mut self) {
        // the player knows how long the film is, so what minutes are in bytes
        for s in &self.streams { if let (Some(l), Some(d)) = (s.player().len, self.dls.iter_mut().find(|d| key(&d.hit) == key(&s.hit))) { d.len = Some(l); } }
        if self.set.on("whole") { self.dls.iter_mut().for_each(|d| d.stream = false); }
        let id = |t: &(String, u32)| Some((bt::unhex(&t.0)?, t.1 as usize));
        let left = || self.dls.iter().filter(|d| !d.done());
        let play = left().filter(|d| d.stream).filter_map(|d| {
            let (behind, ahead) = self.set.window(d.hit.size, d.len, Kind::of(&d.hit.name) == Kind::Video)?;
            Some((id(key(&d.hit)?)?, behind, ahead))
        }).collect();
        let whole = left().filter(|d| !d.stream).flat_map(|d| d.hit.torrents.iter().filter_map(id)).collect();
        self.net.bt.set_windows(play, whole);
    }

    fn dress(&self, window: &mut Window, cx: &mut Context<Self>) {
        match self.set.get("theme") { 1 => Theme::change(ThemeMode::Light, Some(window), cx), 2 => Theme::change(ThemeMode::Dark, Some(window), cx), _ => Theme::sync_system_appearance(Some(window), cx) }
    }

    /// Hands the settings to those who keep a copy of them; the rest is read where it is needed.
    fn apply(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.dress(window, cx);
        self.rewrite(window, cx);
        bt::share::set_download(self.set.get("down"));
        bt::torrent::set_upload(self.set.get("up"));
        self.windows();
        cx.notify();
    }

    /// The user chose an option of the n-th setting.
    /// Leaving a field counts as Enter. Asked at every frame: GPUI tells about a lost focus only while the window is active.
    pub fn watch_fields(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let now = self.fields.iter().position(|f| f.input.read(cx).focus_handle(cx).is_focused(window)).filter(|_| self.view == View::Settings);
        if now == self.writing { return; }
        if let Some(i) = std::mem::replace(&mut self.writing, now) { self.written(i, true, window, cx); }
    }

    /// A number was written on the settings page. What cannot be read stays with a remark; when the field is left, the old number is back.
    fn written(&mut self, i: usize, left: bool, window: &mut Window, cx: &mut Context<Self>) {
        let (n, text) = (self.fields[i].n, self.fields[i].input.read(cx).value().to_string());
        // the field shows two digits after the point: what was not touched stays exact
        if text == DEFS[n].number(self.set.at(n)) { return self.rewrite(window, cx); }
        match DEFS[n].value(&text) {
            Some(v) if v != self.set.at(n) => self.choose(n, v, window, cx),
            None if !left => { self.fields[i].bad = true; cx.notify(); }
            _ => self.rewrite(window, cx),
        }
    }

    /// The fields and sliders show the settings.
    fn rewrite(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        for f in &mut self.fields {
            f.bad = false;
            let v = self.set.at(f.n);
            let text = DEFS[f.n].number(v);
            if f.input.read(cx).value() != text { f.input.update(cx, |i, cx| i.set_value(text, window, cx)); }
            if let Some(s) = &f.slider { s.update(cx, |s, cx| if s.value().end() != stop(v) { s.set_value(stop(v), window, cx) }); }
        }
        cx.notify();
    }

    pub fn choose(&mut self, n: usize, v: u64, window: &mut Window, cx: &mut Context<Self>) {
        self.set.set(n, v);
        match DEFS[n].key {
            "kind" => self.set_kind(self.set.get("kind") as usize, cx),
            "recent" if !self.set.on("recent") => self.recent.clear(),
            _ => {}
        }
        self.apply(window, cx);
        self.save();
    }

    /// Everything on the settings page as it was at first, the folder excepted.
    pub fn defaults(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        self.set = Settings::default();
        self.cols = crate::ui::COLS;
        self.side_w = crate::ui::SIDE;
        self.apply(window, cx);
        self.save();
    }
}

/// A desktop notification. Nothing happens where there is no notify-send.
fn notify(title: &'static str, text: String) {
    std::thread::spawn(move || { let _ = std::process::Command::new("notify-send").args(["-a", "bdx", "--", title, &text]).status(); });
}
