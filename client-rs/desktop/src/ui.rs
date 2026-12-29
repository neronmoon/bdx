//! What the window looks like. Dense on purpose: one line per file, 12 px at the edges.

use crate::app::{App, ColDrag, View};
use crate::common::{clean, human, left, many, Order, Sort};
use crate::downloads::{key, Dl, St};
use crate::kind::{Kind, KINDS};
use crate::play::{clock, Player, Stream};
use crate::settings::{Ask, DEFS};
use crate::status::Link;
use crate::subs::Got;
use crate::*;
use bdx_search::Hit;
use gpui_kit::assets::IconName;
use gpui_kit::component::input::Input;
use gpui_kit::component::scroll::ScrollableElement;
use gpui_kit::component::slider::Slider;
use gpui_kit::component::{Icon, Theme};
use gpui_kit::prelude::*;

/// The colours of bdx.balc.one/stats.
#[derive(Clone, Copy)]
struct Pal { plane: Hsla, s: Hsla, ink: Hsla, ink2: Hsla, line: Hsla, track: Hsla, blue: Hsla, bar: Hsla, link: Hsla, pick: Hsla, hover: Hsla, crit: Hsla }

fn pal(cx: &gpui_kit::App) -> Pal {
    let c = |x: u32| Hsla::from(rgb(x));
    if Theme::global(cx).is_dark() {
        Pal { plane: c(0x0f0f0f), s: c(0x191919), ink: c(0xefefef), ink2: c(0xa6a6a6), line: c(0x333333), track: c(0x333333), blue: c(0x2a72c8), bar: c(0x4a9af0), link: c(0x7db8f5), pick: c(0x1d2f45), hover: c(0x242424), crit: c(0xff8a8a) }
    } else {
        Pal { plane: c(0xf6f6f6), s: c(0xffffff), ink: c(0x191919), ink2: c(0x5f5f5f), line: c(0xe2e2e2), track: c(0xe6e6e6), blue: c(0x1f6fcb), bar: c(0x338ced), link: c(0x1c64b8), pick: c(0xe4eefb), hover: c(0xf3f3f3), crit: c(0xb8292b) }
    }
}

fn tint(k: Kind) -> Hsla {
    Hsla::from(rgb(match k { Kind::Video => 0x338ced, Kind::Audio => 0x00a888, Kind::Book => 0xd28e05, Kind::Image => 0xe24d8b, Kind::App => 0xe76624, Kind::Archive => 0x7a6ff0, _ => 0x8a8a8a })).opacity(0.24)
}

/// What can be done with a button after it is made (its type depends on whether the check script watches it).
trait Click: StatefulInteractiveElement + ParentElement + Styled + IntoElement {}
impl<T: StatefulInteractiveElement + ParentElement + Styled + IntoElement> Click for T {}

/// A clickable box with a name for screen readers and the check script.
fn click<I: Into<ElementId>>(id: I, label: &str) -> impl Click + use<I> {
    div().id(id).role(Role::Button).aria_label(label.to_string()).test_support().cursor_pointer().flex().items_center().whitespace_nowrap()
}

fn face<I: Into<ElementId>>(id: I, label: &str) -> impl Click + use<I> {
    click(id, label).flex_none().justify_center().h(px(28.)).px(px(10.)).rounded(px(6.)).border_1().text_size(px(13.)).font_weight(FontWeight::MEDIUM).child(label.to_string())
}

fn btn<I: Into<ElementId>>(id: I, label: &str, p: Pal) -> impl Click + use<I> { face(id, label).border_color(p.line).bg(p.s).hover(move |s| s.bg(p.hover)) }

/// The key that does the same as the button, drawn as a key of a keyboard. `blue`: on the main button.
fn hint(k: &'static str, blue: bool, p: Pal) -> impl IntoElement {
    let (face, edge, ink) = if blue { (white().opacity(0.16), white().opacity(0.5), white()) } else { (p.plane, p.ink2.opacity(0.45), p.ink2) };
    div().flex_none().ml(px(6.)).h(px(14.)).min_w(px(14.)).px(px(3.)).flex().items_center().justify_center().rounded(px(3.)).border_1().border_b_2().border_color(edge).bg(face)
        .text_size(px(9.)).line_height(px(10.)).font_weight(FontWeight::MEDIUM).text_color(ink).child(k)
}

/// The main thing to do with a file.
fn primary<I: Into<ElementId>>(id: I, label: &str, p: Pal) -> impl Click + use<I> {
    face(id, label).h(px(32.)).bg(p.blue).border_color(p.blue).text_color(white()).text_size(px(14.)).font_weight(FontWeight::SEMIBOLD).hover(move |s| s.bg(p.blue.opacity(0.88)))
}

/// What the name keeps when there are marks beside it.
const NAME_KEEPS: f32 = 190.;

/// A mark beside a name: 4K, HDR, WEB-DL.
fn mark(t: &str, p: Pal) -> impl IntoElement {
    let ink = match t { "4K" | "DV" | "HDR" | "HDR10+" => p.link, "CAM" => p.crit, _ => p.ink2 };
    div().flex_none().h(px(16.)).px(px(4.)).flex().items_center().rounded(px(3.)).border_1().border_color(ink.opacity(0.4)).text_size(px(10.)).line_height(px(12.)).font_weight(FontWeight::MEDIUM).text_color(ink).child(t.to_string())
}

/// A choice in the filter row.
fn chip(id: (&'static str, usize), icon: IconName, label: &str, on: bool, p: Pal) -> impl Click + use<> {
    click(id, label).flex_none().h(px(28.)).px(px(8.)).gap(px(4.)).rounded(px(6.)).text_size(px(13.)).font_weight(FontWeight::MEDIUM)
        .when(on, |d| d.bg(p.pick)).when(!on, |d| d.hover(move |s| s.bg(p.hover)))
        .child(Icon::new(icon).flex_none().size(px(15.)).mr(px(1.)).text_color(if on { p.link } else { p.ink2 })).child(label.to_string())
}

fn ext(name: &str) -> String {
    name.rsplit_once('.').map(|x| x.1).filter(|e| !e.is_empty() && e.len() <= 5 && e.chars().all(char::is_alphanumeric)).unwrap_or("file").to_lowercase()
}

/// Columns of the results after the name: torrent, size, peers.
pub const COLS: [f32; 3] = [220., 80., 80.];
const COL_MIN: f32 = 44.;
/// What the name keeps when the other columns grow.
const NAME_MIN: f32 = 140.;

/// The panel: its width at first, and the least.
pub const SIDE: f32 = 320.;
const SIDE_MIN: f32 = 280.;
/// Subtitles listed in it at most.
const SUBS: usize = 10;

/// A part of the panel: a heading, a remark, and the lines that follow.
fn part(title: &str, about: &str, p: Pal) -> Div {
    div().flex().flex_col().child(div().pb(px(3.)).text_size(px(13.)).font_weight(FontWeight::SEMIBOLD).child(title.to_string()))
        .when(!about.is_empty(), |d| d.child(div().pb(px(3.)).text_size(px(13.)).text_color(p.ink2).child(about.to_string())))
}

fn fact(k: &str, v: String, p: Pal) -> Div {
    div().flex().gap(px(8.)).py(px(3.)).border_t_1().border_color(p.line).text_size(px(13.))
        .child(div().flex_none().w(px(80.)).text_color(p.ink2).child(k.to_string())).child(div().flex_1().min_w_0().child(v))
}

/// The whole of a text that was cut, beside the pointer.
struct Whole { text: SharedString, p: Pal }

impl Render for Whole {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let p = self.p;
        div().font_family(Theme::global(cx).font_family.clone()).pl(px(8.)).pt(px(14.)).child(div().max_w(px(560.)).px(px(8.)).py(px(5.)).rounded(px(6.)).border_1().border_color(p.line).bg(p.s).shadow_md().text_size(px(13.)).text_color(p.ink).child(self.text.clone()))
    }
}

/// A text for a `truncate()` box: when it does not fit, the pointer over it shows all of it.
fn whole(id: impl Into<ElementId>, text: String, p: Pal) -> InteractiveText {
    let text = SharedString::from(text);
    let shown = StyledText::new(text.clone());
    let layout = shown.layout().clone();
    InteractiveText::new(id, shown).tooltip(move |_, _, cx| (layout.text() != *text).then(|| { let text = text.clone(); cx.new(|_| Whole { text, p }).into() }))
}

/// A line of the panel that leads somewhere: a name, a size, a number of peers.
fn line(id: (&'static str, usize), label: &str, name: &str, size: String, peers: String, p: Pal) -> impl Click + use<> {
    let num = |w: f32, v: String| div().flex_none().w(px(w)).text_right().text_color(p.ink2).child(v);
    div().id(id).role(Role::Link).aria_label(label.to_string()).test_support().flex().gap(px(6.)).py(px(3.)).border_t_1().border_color(p.line).text_size(px(13.)).cursor_pointer().hover(move |s| s.bg(p.hover))
        .child(div().flex_1().min_w_0().truncate().text_color(p.link).child(whole("whole", name.to_string(), p)))
        .when(!size.is_empty(), |d| d.child(num(62., size))).when(!peers.is_empty(), |d| d.child(num(62., peers)))
}

/// File names have no spaces to break a line at.
fn breakable(s: &str) -> String { s.chars().flat_map(|c| [Some(c), matches!(c, '.' | '_' | '-' | '/').then_some('\u{200b}')]).flatten().collect() }

fn is_narrow(window: &Window) -> bool { window.viewport_size().width < px(820.) }

impl App {
    fn header(&self, p: Pal, cx: &mut Context<Self>) -> impl IntoElement {
        let (sum, part) = crate::downloads::total(&self.dls);
        let going = self.dls.iter().any(Dl::active);
        div().flex_none().flex().items_center().gap(px(12.)).px(px(12.)).py(px(6.)).bg(p.plane).border_b_1().border_color(p.line)
            .child(click("home", "bdx").h(px(32.)).text_size(px(17.)).font_weight(FontWeight::BOLD).child("bdx").on_click(cx.listener(|me, _, window, cx| {
                me.input.update(cx, |i, cx| i.set_value("", window, cx));
                me.reset(cx);
                me.focus_input(window, cx);
            })))
            .child(if self.view == View::Home { div().flex_1().into_any_element() } else { self.field(px(32.), p, cx).into_any_element() })
            .child(click("downloads", "Downloads").relative().overflow_hidden().h(px(32.)).px(px(10.)).gap(px(8.)).rounded(px(6.)).border_1().border_color(p.line).bg(if self.view == View::Downloads { p.pick } else { p.s })
                .child(div().font_weight(FontWeight::SEMIBOLD).child("Downloads")).when(!sum.is_empty(), |d| d.child(div().text_size(px(13.)).text_color(p.ink2).child(sum)))
                .when_some(part, |d, s| d.child(div().absolute().left_0().bottom_0().h(px(3.)).w(relative(s)).bg(if going { p.blue } else { p.ink2.opacity(0.4) })))
                .on_click(cx.listener(|me, _, window, cx| me.toggle_downloads(window, cx))))
            .child(click("settings", "Settings").flex_none().size(px(32.)).justify_center().rounded(px(6.)).border_1().border_color(p.line).bg(if self.view == View::Settings { p.pick } else { p.s })
                .child(Icon::new(IconName::Settings).flex_none().size(px(17.)).text_color(if self.view == View::Settings { p.link } else { p.ink2 }))
                .tooltip(move |_, cx| cx.new(|_| Whole { text: "Settings".into(), p }).into())
                .on_click(cx.listener(|me, _, window, cx| me.toggle_page(View::Settings, window, cx))))
    }

    fn field(&self, h: Pixels, p: Pal, cx: &gpui_kit::App) -> impl IntoElement {
        div().relative().flex_1().min_w_0().h(h).flex().items_center().px(px(4.)).bg(p.s).border_1().border_color(p.line).rounded(px(6.)).overflow_hidden()
            .child(Input::new(&self.input).appearance(false).cleanable(true).aria_label("Search files").text_size(px(15.)))
            .children(self.doing().or_else(|| self.found(cx)).map(|t| div().flex_none().pr(px(8.)).text_size(px(13.)).text_color(p.ink2).whitespace_nowrap().child(t)))
            // clear of the round corners
            .children(self.bar.as_ref().filter(|_| self.view == View::Search).map(|b| div().absolute().bottom_0().left(px(5.)).right(px(5.)).h(px(2.))
                .child(div().h_full().w(relative(b.shown)).rounded(px(1.)).bg(p.bar))))
    }

    fn home(&self, p: Pal, cx: &mut Context<Self>) -> impl IntoElement {
        let about = if self.about.is_empty() { String::new() } else { format!("{}. ", self.about) };
        div().id("home-page").flex_1().min_h_0().overflow_y_scroll().flex().flex_col().items_center().pt(px(96.)).px(px(16.))
            .child(div().w_full().max_w(px(640.)).flex().flex_col().gap(px(10.))
                .child(div().text_size(px(26.)).font_weight(FontWeight::BOLD).child("Find any file in public torrents"))
                .child(div().flex().child(self.field(px(42.), p, cx)))
                .child(div().text_color(p.ink2).child(format!("{about}Typos are corrected; use quotes for an exact phrase.")))
                .when(!self.recent.is_empty(), |d| d.child(div().mt(px(12.)).flex().flex_col()
                    .child(div().flex().items_center().text_size(px(13.)).child(div().flex_1().font_weight(FontWeight::SEMIBOLD).child("Recent searches"))
                        .child(click("forget-all", "Clear recent searches").h(px(24.)).px(px(8.)).rounded(px(4.)).text_color(p.ink2).hover(move |s| s.bg(p.hover)).child("Clear")
                            .on_click(cx.listener(|me, _, window, cx| me.forget(None, window, cx)))))
                    .children(self.recent.iter().enumerate().map(|(i, r)| {
                        let (q, gone) = (r.clone(), r.clone());
                        div().flex().items_center().border_t_1().border_color(p.line).hover(move |s| s.bg(p.hover))
                            .child(click(("recent", i), r).flex_1().min_w_0().h(px(30.)).text_color(p.link).child(div().truncate().child(whole("whole", clean(r), p)))
                                .on_click(cx.listener(move |me, _, window, cx| me.set_query(q.clone(), window, cx))))
                            .child(click(("forget", i), &format!("Forget {r}")).flex_none().justify_center().size(px(24.)).mr(px(4.)).rounded(px(4.)).text_color(p.ink2).hover(move |s| s.bg(p.line)).child("×")
                                .on_click(cx.listener(move |me, _, window, cx| me.forget(Some(&gone), window, cx))))
                    })))))
    }

    fn filters(&self, p: Pal, cx: &mut Context<Self>) -> impl IntoElement {
        let row = div().flex_none().flex().flex_wrap().items_center().gap(px(2.)).px(px(12.)).py(px(4.)).border_b_1().border_color(p.line);
        if let Some(f) = &self.files {
            return row.gap(px(8.)).child(btn("back", "Back to results", p).on_click(cx.listener(|me, _, window, cx| me.back(window, cx))))
                .child(div().flex_1().min_w_0().truncate().font_weight(FontWeight::MEDIUM).child(whole("whole-torrent", clean(&f.name), p)))
                .child(div().text_size(px(13.)).text_color(p.ink2).child(many(f.hits.len(), "file")));
        }
        row.children(KINDS.iter().enumerate().map(|(i, k)| {
                let name = k.1[..1].to_uppercase() + &k.1[1..];
                chip(("kind", i), icons::of(k.0), &name, self.kind == i, p).child(div().text_color(p.ink2).font_weight(FontWeight::NORMAL).child(self.counts[i].to_string()))
                    .on_click(cx.listener(move |me, _, _, cx| me.set_kind(i, cx)))
            }))
            .child(div().flex_1())
            .when(self.sort != Order::BEST, |d| d.child(btn("best", "Best match first", p).on_click(cx.listener(|me, _, _, cx| { me.sort = Order::BEST; me.set_kind(me.kind, cx) }))))
    }

    fn row(&self, i: usize, p: Pal, narrow: bool, cx: &mut Context<Self>) -> impl IntoElement {
        let h = &self.hits()[i];
        let on = i == self.sel;
        // what we have of it already: that part of the row is green
        let have = self.dl_of(h).map_or(0.0, |d| if d.done() || d.whole() { 1.0 } else { (d.got as f32 / h.size.max(1) as f32).min(1.0) });
        let k = Kind::of(&h.name);
        let cell = |w: f32| div().flex_none().w(px(w)).px(px(8.)).truncate();
        let hit = h.clone();
        // as many marks as leave the name its place
        let marks = self.tags(h);
        let mut left = self.name_w - NAME_KEEPS;
        let fits = marks.iter().take_while(|t| { left -= t.chars().count() as f32 * 6.5 + 14.; left >= 0. }).count();
        div().id(("hit", i)).role(Role::ListItem).aria_label(clean(&h.name)).test_support().relative().w_full().h(px(self.set.get("rows") as f32)).flex().items_center().pl(px(12.)).pr(px(12.)).border_t_1().border_color(p.line).cursor_pointer()
            .when(on, |d| d.bg(p.pick)).when(!on, |d| d.hover(move |s| s.bg(p.hover)))
            .when(have > 0.0, |d| d.child(div().absolute().top_0().bottom_0().left_0().w(relative(have)).bg(Hsla::from(rgb(0x1fa35c)).opacity(0.18))))
            .child(div().flex_none().w(px(40.)).mr(px(8.)).py(px(1.)).rounded(px(4.)).bg(tint(k)).flex().justify_center().text_size(px(11.)).font_weight(FontWeight::SEMIBOLD).child(ext(&h.name)))
            .child(div().flex_1().min_w_0().flex().items_center().gap(px(4.))
                .children(marks.iter().take(fits).map(|t| mark(t, p)))
                .child(div().min_w_0().truncate().pl(px(2.)).font_weight(FontWeight::MEDIUM).child(whole("whole", clean(&h.name), p))))
            .when(self.files.is_none() && !narrow, |d| {
                let (h2, wait) = (h.clone(), h.torrents.first().is_some_and(|t| t.0 == self.asked));
                let c = cell(self.fit[0]).text_size(px(13.)).text_color(p.ink2);
                if h.torrent == h.name { return d.child(c.child(if wait { "Opening..." } else { "" })); }
                d.child(c.child(div().id(("torrent", i)).role(Role::Link).aria_label(format!("Files of {}", clean(&h.torrent))).test_support().truncate().hover(move |s| s.text_color(p.link).underline())
                    .child(whole("whole", if wait { "Opening...".to_string() } else { clean(&h.torrent) }, p))
                    .on_click(cx.listener(move |me, _, window, cx| { cx.stop_propagation(); window.focus(&me.list_focus, cx); me.pick(i); me.list_files(h2.clone(), cx); }))))
            })
            .child(cell(self.fit[1]).text_right().when(self.files.is_some(), |d| d.pr_0()).child(human(h.size)))
            .when(self.files.is_none(), |d| {
                let (n, swarms) = (self.peers.of(h), h.torrents.len());
                // the second line fits into a row of the usual height; one swarm is the usual case, nothing to say
                let two = swarms > 1 && self.set.get("rows") >= 28;
                d.child(cell(self.fit[2]).pr_0().text_right()
                    .child(div().truncate().when(two, |d| d.line_height(px(15.))).when(!n.is_some_and(|n| n.1), |d| d.text_color(p.ink2.opacity(0.6))).child(n.map_or(h.peers, |n| n.0).to_string()))
                    .when(two, |d| d.child(div().truncate().text_size(px(10.)).line_height(px(11.)).text_color(p.ink2).child(format!("in {swarms} swarms")))))
            })
            .on_click(cx.listener(move |me, e: &ClickEvent, window, cx| {
                window.focus(&me.list_focus, cx);
                me.pick(i);
                if e.click_count() == 2 { if Kind::of(&hit.name).playable() { me.play(hit.clone(), cx) } else { me.get(hit.clone(), window, cx) } }
                cx.notify();
            }))
    }

    fn results(&self, p: Pal, narrow: bool, cx: &mut Context<Self>) -> impl IntoElement {
        let n = self.hits().len();
        let files = self.files.is_some();
        let order = self.order();
        let title = |by: Sort, l: &str| if order.by == by { format!("{l} {}", if order.up { "↑" } else { "↓" }) } else { l.to_string() };
        // a click sorts by the column; the left edge of a column can be dragged, a double click brings the first widths back
        let head = |i: usize, left: Option<usize>, by: Sort, l: &'static str| div().id(("head", i)).relative().flex_none().w(px(self.fit[i])).px(px(8.)).when(i != 0, |d| d.text_right()).when(order.by == by, |d| d.text_color(p.ink)).child(div().truncate().child(if l.is_empty() { String::new() } else { title(by, l) }))
            .when(!l.is_empty(), |d| d.role(Role::Button).aria_label(format!("Sort by {l}")).cursor_pointer().hover(move |s| s.text_color(p.ink)).on_click(cx.listener(move |me, _, _, cx| me.sort_by(by, cx))))
            .child(div().id(("edge", i)).role(Role::Splitter).aria_label(format!("Resize {l}")).test_support().absolute().left(px(-5.)).top(px(-4.)).w(px(10.)).h(px(26.)).flex().justify_center().cursor_col_resize()
                .child(div().w(px(1.)).h_full().bg(p.line)).hover(move |s| s.bg(p.line))
                .on_mouse_down(MouseButton::Left, cx.listener(move |me, e: &MouseDownEvent, _, cx| {
                    if e.click_count > 1 { me.cols = COLS; me.drag = None; me.save(); } else { me.drag = Some(ColDrag { right: i, left, x: e.position.x, from: me.fit }); }
                    cx.stop_propagation();
                    cx.notify();
                }))).test_support();
        let table = div().flex_1().min_w_0().h_full().flex().flex_col()
            .child(div().flex_none().h(px(26.)).flex().items_center().px(px(12.)).text_size(px(12.)).font_weight(FontWeight::MEDIUM).text_color(p.ink2)
                .child(div().id("head-name").role(Role::Button).aria_label("Sort by File").test_support().flex_1().min_w_0().cursor_pointer().when(order.by == Sort::Name, |d| d.text_color(p.ink)).hover(move |s| s.text_color(p.ink)).child(title(Sort::Name, "File")).on_click(cx.listener(|me, _, _, cx| me.sort_by(Sort::Name, cx)))).when(!files && !narrow, |d| d.child(head(0, None, Sort::Torrent, "Torrent"))).child(head(1, (!files && !narrow).then_some(0), Sort::Size, "Size").when(files, |d| d.pr_0()))
                .when(!files, |d| d.child(head(2, Some(1), Sort::Peers, "Peers").pr_0())))
            .child(div().relative().flex_1().min_h_0()
                .child(uniform_list("hits", n, cx.processor(move |me: &mut App, range: std::ops::Range<usize>, _, cx| { me.seen = range.clone(); range.filter(|i| *i < me.hits().len()).map(|i| me.row(i, p, narrow, cx).into_any_element()).collect::<Vec<_>>() }))
                    .track_scroll(&self.scroll).size_full())
                .vertical_scrollbar(&self.scroll));
        div().id("results").when(self.stale(), |d| d.opacity(0.5)).track_focus(&self.list_focus).key_context("Hits").flex_1().min_h_0().flex()
            .when(self.drag.is_some() || self.side_drag.is_some(), |d| d.cursor_col_resize())
            .on_mouse_move(cx.listener(|me, e: &MouseMoveEvent, window, cx| if let Some((x, w)) = me.side_drag {
                if e.pressed_button == Some(MouseButton::Left) { me.side_w = me.side_room(w + f32::from(x - e.position.x), window); } else { me.side_drag = None; me.save(); }
                cx.notify();
            } else if me.drag.is_some() {
                if e.pressed_button == Some(MouseButton::Left) { me.drag_col(e.position.x, window) } else { me.drag = None; me.save(); }
                cx.notify();
            }))
            .on_mouse_up(MouseButton::Left, cx.listener(|me, _, _, cx| if me.drag.take().is_some() | me.side_drag.take().is_some() { me.save(); cx.notify(); }))
            .map(|d| if n > 0 { d.child(table) } else { d.child(div().flex_1().pt(px(64.)).flex().flex_col().items_center().gap(px(4.))
                .child(div().text_size(px(16.)).font_weight(FontWeight::SEMIBOLD).child(if self.searching() { "Searching" } else { "Nothing found" }))
                .when(!self.searching(), |d| d.child(div().text_color(p.ink2).child("Try fewer words or another file type.")))) })
            .when(!narrow && (n > 0 || !self.streams.is_empty()), |d| d.child(self.panel(p, cx)))
    }

    /// Room for the columns, given what the name needs.
    fn room(&self, narrow: bool, window: &Window) -> f32 { f32::from(window.viewport_size().width) - if narrow { 0. } else { self.side_fit } - 24. - 48. - NAME_MIN }

    /// The width of the panel that leaves the list its place.
    fn side_room(&self, w: f32, window: &Window) -> f32 {
        let most = f32::from(window.viewport_size().width) - 24. - 48. - NAME_MIN - COL_MIN - self.cols[1..].iter().sum::<f32>();
        w.min(most).max(SIDE_MIN)
    }

    /// The edge follows the mouse: one neighbour grows by what the other loses.
    fn drag_col(&mut self, x: Pixels, window: &Window) {
        let Some(d) = &self.drag else { return };
        let (r, narrow) = (d.right, is_narrow(window));
        let shown = |i: usize| match i { 0 => self.files.is_none() && !narrow, 2 => self.files.is_none(), _ => true };
        let most = match d.left {
            Some(l) => d.from[l] - COL_MIN,
            None => self.room(narrow, window) - (0..3).filter(|i| shown(*i)).map(|i| d.from[i]).sum::<f32>(),
        };
        let by = f32::from(d.x - x).min(most).max(COL_MIN - d.from[r]);
        let mut c = d.from;
        c[r] += by;
        if let Some(l) = d.left { c[l] -= by; }
        // columns this view does not show keep their widths
        for i in 0..3 { if shown(i) { self.cols[i] = c[i]; } }
    }

    /// Everything known about the selected file, and what can be done with it.
    fn side(&self, h: &Hit, p: Pal, cx: &mut Context<Self>) -> impl IntoElement {
        let dl = self.dl_of(h);
        let act = |f: fn(&mut App, Hit, &mut Window, &mut Context<App>)| { let h = h.clone(); cx.listener(move |me: &mut App, _: &ClickEvent, window, cx| f(me, h.clone(), window, cx)) };
        let n = h.torrents.len();
        let stream = self.playing(h);
        let player = stream.map(Stream::player);
        let (open, detail) = (self.files.is_none(), self.detail.as_ref().filter(|d| key(h) == Some(&d.key)));
        let main = div().flex().gap(px(6.));
        let main = match dl.map(|d| &d.st) {
            None => main.child(primary("get", "Download", p).child(hint("Enter", true, p)).flex_1().on_click(act(App::get))),
            Some(St::Done(_)) => main.child(primary("open", "Open", p).flex_1().on_click(act(|me, h, _, cx| me.play(h, cx)))),
            Some(_) => main.child(btn("show", "Show download", p).h(px(32.)).flex_1().on_click(act(App::get))),
        }.children(stream.map(|s| self.stop_btn(s, p, cx).h(px(32.)).flex_1().text_size(px(14.)).font_weight(FontWeight::SEMIBOLD)))
            .when(stream.is_none() && Kind::of(&h.name).playable() && !dl.is_some_and(Dl::done), |d| d.child(btn("play", "Play", p).child(hint("Space", false, p)).h(px(32.)).flex_1().text_size(px(14.)).font_weight(FontWeight::SEMIBOLD).on_click(act(|me, h, _, cx| me.play(h, cx)))));

        // about the file
        let mut facts = part("File", "", p).child(fact("Size", human(h.size), p));
        let seeds = self.peers.seeds(h);
        let peers = match self.peers.of(h) { Some((n, true)) => format!("{n} now"), Some((n, _)) => format!("{n} so far"), None => format!("about {}", h.peers) };
        facts = facts.child(fact("Peers", if seeds > 0 { format!("{peers}, {seeds} with the whole file") } else { peers }, p));
        // the length is known once a player opened it
        if let Some(len) = self.playing(h).and_then(|s| s.player().len).filter(|l| *l > 0.0) {
            facts = facts.child(fact("Length", clock(len), p)).child(fact("Bitrate", format!("{:.1} Mbit/s", h.size as f64 * 8.0 / len / 1e6), p));
        }
        facts = facts.children(detail.iter().flat_map(|d| &d.facts).map(|(k, v)| fact(k, v.clone(), p)));

        // subtitles: known for the first torrent, and for all of them once it plays or downloads
        let subs = Some(h).filter(|h| self.wants_subs(h)).map(|h| {
            let film = self.film(h);
            let (found, open, wide) = film.map_or((&[][..], 0, false), |f| (&f.subs[..], f.open, f.wide));
            let on = player.as_ref().and_then(|p| p.sub.clone());
            let about = match (found.is_empty(), open) {
                (true, 0) if wide => format!("None in {}.", many(film.map_or(0, |f| f.torrents()), "torrent")),
                (true, 0) => "None beside the file.".into(),
                (_, n) if n > 0 => format!("Asking {}.", many(n, "torrent")),
                _ if player.is_some() => "Click one to show it in the player.".into(),
                _ => "Click one to save it to the folder.".into(),
            };
            part("Subtitles", &about, p).children(found.iter().take(SUBS).enumerate().map(|(i, s)| {
                let h2 = h.clone();
                let state = match &s.got { Got::Coming => "Loading".to_string(), Got::Failed(_) => "Failed".into(), Got::Here(f) if on.is_some() && f.to_str() == on.as_deref() => "On".into(), _ => human(s.len) };
                line(("sub", i), &format!("Subtitles {}", i + 1), &s.label(), state, String::new(), p).on_click(cx.listener(move |me, _, _, cx| me.click_sub(&h2, i, cx)))
            }))
            .when(found.len() > SUBS, |d| d.child(div().pt(px(3.)).text_size(px(13.)).text_color(p.ink2).child(format!("and {} in other languages", found.len() - SUBS))))
            .when(!wide, |d| { let h2 = h.clone(); d.child(div().pt(px(6.)).flex().child(btn("more-subs", "Look in all versions", p).on_click(cx.listener(move |me, _, _, cx| { me.find_subs(&h2, cx); cx.notify(); })))) })
        });

        // the same film in another quality
        let others = detail.map(|d| &d.versions).filter(|v| !v.is_empty()).map(|v| part("Other versions", "", p).children(v.iter().enumerate().map(|(i, v)| {
            let hit = v.hit.clone();
            let n = self.peers.of(&v.hit).map_or(v.hit.peers, |n| n.0);
            line(("version", i), &format!("Version {}", i + 1), &v.label, human(v.hit.size), many(n as usize, "peer"), p).on_click(cx.listener(move |me, _, _, cx| { me.pick_hit(&hit); cx.notify(); }))
        })));

        // the torrents that have it
        let copies = part(&if n > 1 { format!("In {n} swarms") } else { "In 1 swarm".into() }, if n > 1 { "It downloads from all of them at once." } else { "" }, p)
            .children(h.torrents.iter().take(12).enumerate().map(|(i, t)| {
                let h2 = h.clone();
                let name = if t.0 == self.asked { "Opening...".into() } else if i == 0 { clean(&h.torrent) } else { self.inside(&t.0).map_or_else(|| format!("Torrent {}", &t.0[..t.0.len().min(8)]), |x| clean(&x.name)) };
                line(("copy", i), &format!("Files of copy {}", i + 1), &name, String::new(), self.peers.one(&t.0).map_or("".into(), |n| many(n.0 as usize, "peer")), p)
                    .when(open, |d| d.on_click(cx.listener(move |me, _, _, cx| me.list_copy(h2.clone(), i, None, cx))))
            }))
            .when(n > 12, |d| d.child(div().pt(px(3.)).text_size(px(13.)).text_color(p.ink2).child(format!("and {} more", n - 12))));

        // what else is in the first of them
        let inside = key(h).filter(|_| open).map(|(ih, fi)| match self.inside(ih) {
            Some(i) => {
                let (at, all) = (*fi as usize, i.files.len());
                let from = at.saturating_sub(3).min(all.saturating_sub(8));
                let t = part("In the same torrent", "", p).child(fact("Files", format!("{all}, {} in all", human(i.files.iter().map(|f| f.len).sum())), p)).child(fact("Pieces", format!("{} of {}", i.npieces(), human(i.piece_len)), p));
                if all < 2 { t } else {
                    t.children(i.files.iter().enumerate().skip(from).take(8).map(|(n, f)| {
                        let (h2, name) = (h.clone(), clean(f.path.rsplit('/').next().unwrap_or(&f.path)));
                        line(("inside", n), &format!("File {} of the torrent", n + 1), &name, human(f.len), String::new(), p).when(n == at, |d| d.font_weight(FontWeight::SEMIBOLD))
                            .on_click(cx.listener(move |me, _, _, cx| me.list_copy(h2.clone(), 0, Some(n as u32), cx)))
                    })).child(div().pt(px(6.)).flex().child(btn("files", &format!("All {all} files"), p).child(hint("F", false, p)).on_click(act(|me, h, _, cx| me.list_files(h, cx)))))
                }
            }
            None => part("In the same torrent", if detail.is_some_and(|d| d.silent) { "No peer answered with the file list." } else { "Asking the peers for the file list." }, p),
        });

        div().flex().flex_col().gap(px(14.))
            .child(div().text_size(px(15.)).font_weight(FontWeight::SEMIBOLD).child(breakable(&clean(&h.name))))
            .child(div().flex().flex_col().gap(px(6.)).child(main).child(btn("magnet", "Copy magnet", p).child(hint("C", false, p)).on_click(act(|me, h, _, cx| me.copy_magnet(&h, cx)))))
            .children(dl.filter(|d| !d.done()).map(|d| progress(d, player.as_ref(), self.side_fit, p)))
            .child(facts).children(subs).children(others).child(copies).children(inside)
    }

    /// The player that has this file open.
    fn playing(&self, h: &Hit) -> Option<&Stream> { self.streams.iter().find(|s| key(&s.hit) == key(h)) }

    fn stop_btn(&self, s: &Stream, p: Pal, cx: &Context<Self>) -> impl Click + use<> {
        let id = s.id;
        let ended = s.player().end.is_some();
        btn(("stop", id), if ended { "Close" } else { "Stop" }, p).on_click(cx.listener(move |me, _, _, cx| me.stop_stream(id, cx)))
    }

    /// The panel on the right: files that play while another one is selected, then the selected file.
    fn panel(&self, p: Pal, cx: &mut Context<Self>) -> impl IntoElement {
        let sel = self.current();
        let others: Vec<_> = self.streams.iter().filter(|s| sel.is_none_or(|h| key(h) != key(&s.hit))).map(|s| {
            let hit = s.hit.clone();
            div().flex().flex_col().gap(px(6.)).pb(px(12.)).border_b_1().border_color(p.line)
                .child(div().flex().items_center().gap(px(8.))
                    .child(div().id(("now", s.id)).role(Role::Link).aria_label("Show the playing file").test_support().flex_1().min_w_0().truncate().font_weight(FontWeight::SEMIBOLD).cursor_pointer().hover(move |x| x.text_color(p.link))
                        .child(whole("whole", clean(&s.hit.name), p)).on_click(cx.listener(move |me, _, _, cx| { me.pick_hit(&hit); cx.notify(); })))
                    .child(self.stop_btn(s, p, cx)))
                .children(self.dl_of(&s.hit).map(|d| progress(d, Some(&s.player()), self.side_fit, p))).into_any_element()
        }).collect();
        let edge = div().id("side-edge").aria_label("Panel width").test_support().absolute().left_0().top_0().h_full().w(px(6.)).cursor_col_resize().hover(move |s| s.bg(p.line)).when(self.side_drag.is_some(), |d| d.bg(p.line))
            .on_mouse_down(MouseButton::Left, cx.listener(|me, e: &MouseDownEvent, _, cx| {
                if e.click_count > 1 { me.side_w = SIDE; me.side_drag = None; me.save(); } else { me.side_drag = Some((e.position.x, me.side_fit)); }
                cx.stop_propagation();
                cx.notify();
            }));
        div().relative().flex_none().w(px(self.side_fit)).h_full().bg(p.plane).border_l_1().border_color(p.line)
            .child(div().id("side").size_full().overflow_y_scroll().p(px(12.)).flex().flex_col().gap(px(14.)).children(others).children(sel.map(|h| self.side(h, p, cx))))
            .child(edge)
    }

    /// One line of the settings page: what it is about on the left, the choice on the right.
    fn setting(title: &str, about: String, bad: bool, p: Pal, right: impl IntoElement) -> Div {
        div().flex().flex_wrap().items_center().justify_between().gap_x(px(16.)).gap_y(px(4.)).py(px(7.)).border_t_1().border_color(p.line)
            .child(div().min_w_0().flex().flex_col().child(div().font_weight(FontWeight::MEDIUM).child(title.to_string()))
                .when(!about.is_empty(), |d| d.child(div().text_size(px(13.)).text_color(if bad { p.crit } else { p.ink2 }).child(about))))
            .child(right)
    }

    fn settings(&self, p: Pal, cx: &mut Context<Self>) -> impl IntoElement {
        let title = div().flex_none().px(px(12.)).pt(px(8.)).pb(px(6.)).flex().justify_center().child(div().w_full().max_w(px(760.)).flex().items_center()
            .child(div().flex_1().text_size(px(17.)).font_weight(FontWeight::BOLD).child("Settings"))
            .child(btn("settings-back", "Back", p).child(hint("Esc", false, p)).on_click(cx.listener(|me, _, window, cx| me.toggle_page(View::Settings, window, cx)))));
        let mut page = div().w_full().max_w(px(760.)).flex().flex_col();
        for (n, d) in DEFS.iter().enumerate() {
            if n == 0 || DEFS[n - 1].group != d.group {
                page = page.child(div().pt(px(14.)).pb(px(6.)).text_size(px(13.)).font_weight(FontWeight::SEMIBOLD).text_color(p.ink2).child(d.group));
                if d.group == "Downloads" { page = page.child(Self::setting("Folder", self.dir_name(), false, p, btn("dir", "Change folder", p).on_click(cx.listener(|me, _, _, cx| me.choose_dir(cx))))); }
            }
            let (mut about, mut bad) = (d.about.to_string(), false);
            // minutes say little about the disk: 8 and 60 Mbit/s
            if matches!(d.key, "ahead" | "behind") { let v = self.set.at(n); about = format!("{about} {} of a 1080p film, {} in 4K.", human(v * 1_000_000), human(v * 7_500_000)); }
            // no window, nothing to size
            if matches!(d.key, "ahead" | "behind") && self.set.on("whole") { continue; }
            let choice = match &d.ask {
                Ask::Pick(o) => div().flex_none().flex().p(px(2.)).gap(px(2.)).rounded(px(7.)).border_1().border_color(p.line).bg(p.plane)
                    .children(o.iter().map(|&(name, v)| {
                        let on = self.set.at(n) == v;
                        click((d.key, v as usize), &format!("{}: {name}", d.title)).justify_center().h(px(24.)).min_w(px(36.)).px(px(9.)).rounded(px(5.)).text_size(px(13.))
                            .when(on, |x| x.bg(p.blue).text_color(white()).font_weight(FontWeight::MEDIUM)).when(!on, |x| x.hover(move |s| s.bg(p.line)))
                            .child(name).on_click(cx.listener(move |me, _, window, cx| me.choose(n, v, window, cx)))
                    })),
                Ask::Num { unit, .. } => {
                    let Some(f) = self.fields.iter().find(|f| f.n == n) else { continue };
                    if f.bad { about = "Write a number.".into(); }
                    // beside "No limit" a unit means nothing
                    let unit = if f.input.read(cx).value().is_empty() { "" } else { unit.name().0 };
                    bad = f.bad;
                    div().flex_none().flex().items_center().gap(px(14.))
                        .children(f.slider.as_ref().map(|s| div().w(px(240.)).child(Slider::new(s).accessibility_label(d.title).bg(p.blue))))
                        .child(div().w(px(110.)).h(px(30.)).flex().items_center().rounded(px(6.)).border_1().border_color(if f.bad { p.crit } else { p.line }).bg(p.s).overflow_hidden()
                            .child(div().flex_1().min_w_0().child(Input::new(&f.input).appearance(false).aria_label(d.title).text_size(px(13.))))
                            .when(!unit.is_empty(), |x| x.child(div().flex_none().pr(px(10.)).text_size(px(13.)).text_color(p.ink2).child(unit))))
                }
            };
            page = page.child(Self::setting(d.title, about, bad, p, choice));
        }
        let page = div().id("settings-page").flex_1().min_h_0().overflow_y_scroll().flex().flex_col().items_center().px(px(12.)).pb(px(20.))
            .child(page.child(div().pt(px(14.)).border_t_1().border_color(p.line).flex().child(btn("defaults", "Restore defaults", p).on_click(cx.listener(|me, _, window, cx| me.defaults(window, cx))))));
        div().flex_1().min_h_0().flex().flex_col().child(title).child(page)
    }

    /// The downloads folder, with ~ for home.
    fn dir_name(&self) -> String {
        let dir = self.dir.to_string_lossy().into_owned();
        dir.strip_prefix(&*home().to_string_lossy()).map_or(dir.clone(), |r| format!("~{r}"))
    }

    fn download(&self, d: &Dl, p: Pal, cx: &mut Context<Self>) -> impl IntoElement {
        let (id, hit) = (d.id, d.hit.clone());
        let again = match d.st { St::Run => Some("Pause"), St::Wait => Some("Start now"), St::Play => Some("Save to folder"), St::Paused if d.whole() || d.stream => Some("Save to folder"), St::Paused => Some("Resume"), St::Failed(_) => Some("Try again"), _ => None };
        div().flex().flex_col().gap(px(4.)).pt(px(7.)).pb(px(8.)).border_t_1().border_color(p.line)
            .child(div().flex().items_center().gap(px(6.))
                .child(div().flex_1().min_w_0().truncate().font_weight(FontWeight::SEMIBOLD).child(whole(("whole", id), clean(&d.hit.name), p)))
                .map(|x| if self.asking == Some(id) { x.child(self.removal(d, p, cx)) } else { x
                .when(!self.streams.iter().any(|s| key(&s.hit) == key(&hit)) && Kind::of(&hit.name).playable(), |x| { let h = hit.clone(); x.child(btn(("play-now", id), "Play", p).on_click(cx.listener(move |me, _, _, cx| me.play(h.clone(), cx)))) })
                .children(self.playing(&d.hit).map(|s| self.stop_btn(s, p, cx)))
                .when(matches!(d.st, St::Failed(_)), |x| x.child(btn(("another", id), "Find another copy", p).on_click(cx.listener(move |me, _, window, cx| me.set_query(words(&hit.name), window, cx)))))
                .children(again.map(|l| btn(("toggle", id), l, p).on_click(cx.listener(move |me, _, _, cx| me.toggle(id, cx)))))
                .child(btn(("remove", id), "Remove", p).on_click(cx.listener(move |me, _, _, cx| me.ask_remove(id, cx)))) }))
            .when(d.got > 0, |x| x.child(bar(d, p, px(14.), d.map.len())))
            .children(self.playing(&d.hit).map(|s| div().text_size(px(13.)).font_weight(FontWeight::SEMIBOLD).child(s.player().says(d.got > 0 || d.peers > 0))))
            .child(status(d, p))
    }

    fn downloads(&self, p: Pal, cx: &mut Context<Self>) -> impl IntoElement {
        let (done, active): (Vec<&Dl>, Vec<&Dl>) = self.dls.iter().partition(|d| d.done());
        let all = if active.iter().any(|d| matches!(d.st, St::Run | St::Wait)) { Some("Pause all") } else if active.iter().any(|d| d.st == St::Paused && !d.whole() && !d.stream) { Some("Resume all") } else { None };
        let dir = self.dir_name();
        div().id("downloads-page").flex_1().min_h_0().overflow_y_scroll().px(px(12.)).pt(px(8.)).pb(px(16.)).flex().flex_col()
            .child(div().flex_none().flex().items_center().gap(px(8.)).pb(px(8.))
                .child(div().flex_1().text_size(px(17.)).font_weight(FontWeight::BOLD).child("Downloads"))
                .child(div().text_size(px(13.)).text_color(p.ink2).child(format!("Saved to {dir}")))
                .child(btn("dir", "Change folder", p).on_click(cx.listener(|me, _, _, cx| me.choose_dir(cx))))
                .children(all.map(|l| btn("all", l, p).on_click(cx.listener(|me, _, _, cx| me.toggle_all(cx))))))
            .when(active.is_empty(), |x| x.child(div().py(px(10.)).border_t_1().border_color(p.line).text_color(p.ink2).child("Nothing is downloading. Pick a file in the search results to start.")))
            .children(active.into_iter().map(|d| self.download(d, p, cx).into_any_element()).collect::<Vec<_>>())
            .when(!done.is_empty(), |x| x.child(div().pt(px(12.)).pb(px(6.)).font_weight(FontWeight::SEMIBOLD).child("Finished")))
            .children(done.into_iter().map(|d| {
                let St::Done(path) = d.st.clone() else { unreachable!() };
                let (id, there, open) = (d.id, path.clone(), path);
                div().flex().items_center().gap(px(6.)).py(px(3.)).border_t_1().border_color(p.line)
                    .child(div().flex_1().min_w_0().truncate().child(whole(("whole", id), clean(&d.hit.name), p))).child(div().pr(px(8.)).text_size(px(13.)).text_color(p.ink2).child(human(d.hit.size)))
                    .map(|x| if self.asking == Some(id) { x.child(self.removal(d, p, cx)) } else { x
                    .child(btn(("open", id), "Open", p).on_click(cx.listener(move |me, _, _, cx| me.open_file(open.clone(), cx))))
                    .child(btn(("reveal", id), "Show in folder", p).on_click(move |_, _, cx| cx.reveal_path(&there)))
                    .child(btn(("remove", id), "Remove", p).on_click(cx.listener(move |me, _, _, cx| me.ask_remove(id, cx)))) })
            }).collect::<Vec<_>>())
            // what was removed from the list without its files can still be deleted
            .when(!self.kept.is_empty(), |x| x.child(div().flex().items_center().gap(px(8.)).mt(px(16.)).pt(px(6.)).border_t_1().border_color(p.line)
                .child(div().flex_1().text_size(px(13.)).text_color(p.ink2).child(format!("{} left in the cache by {} removed from the list", human(self.kept.iter().map(|d| d.got).sum()), many(self.kept.len(), "download"))))
                .child(btn("drop-kept", "Delete them", p).on_click(cx.listener(|me, _, _, cx| me.drop_kept(cx))))))
    }

    /// Instead of the buttons of a row: whether the files go with it.
    fn removal(&self, d: &Dl, p: Pal, cx: &mut Context<Self>) -> impl IntoElement {
        let id = d.id;
        let ask = if d.done() { "Delete the file from the folder too?".to_string() } else { format!("Delete the {} already downloaded?", human(d.got)) };
        let (yes, no) = if d.done() { ("Delete file", "Keep file") } else { ("Delete files", "Keep files") };
        div().flex_none().flex().items_center().gap(px(6.)).child(div().pr(px(6.)).text_size(px(13.)).child(ask))
            .child(btn(("remove-files", id), yes, p).text_color(p.crit).on_click(cx.listener(move |me, _, _, cx| me.remove(id, true, cx))))
            .child(btn(("remove-only", id), no, p).on_click(cx.listener(move |me, _, _, cx| me.remove(id, false, cx))))
            .child(btn(("remove-not", id), "Cancel", p).child(hint("Esc", false, p)).on_click(cx.listener(|me, _, _, cx| { me.asking = None; cx.notify(); })))
    }

    /// The state of the client, not of the page: the network on the left, the index and the disk on the right.
    fn footer(&self, narrow: bool, p: Pal) -> impl IntoElement {
        let s = &self.status;
        let (dot, state) = match s.link { Link::Online => (0x1fa35c, "Online"), Link::Starting => (0xd28e05, "Connecting"), Link::Offline => (0xd03b3b, "Offline") };
        let item = |t: String| div().flex_none().child(t);
        let failed = self.streams.iter().find_map(|s| s.player().end.and_then(Result::err)).filter(|_| narrow || self.view != View::Search);
        let msg = failed.map_or_else(|| self.msg.clone(), |e| format!("the player stopped: {e}"));
        div().flex_none().h(px(25.)).flex().items_center().gap(px(14.)).px(px(12.)).border_t_1().border_color(p.line).bg(p.plane).text_size(px(12.)).text_color(p.ink2).whitespace_nowrap()
            .child(div().flex_none().flex().items_center().gap(px(6.)).child(div().size(px(7.)).rounded_full().bg(Hsla::from(rgb(dot)))).child(state))
            .children(s.net.iter().map(|t| item(t.clone())))
            .child(div().flex_1().min_w_0().truncate().text_color(p.ink).child(whole("whole-msg", msg, p)))
            .when(!narrow, |d| d.children(s.rest().into_iter().map(item)))
    }
}

/// 100% only when nothing is missing.
fn percent(got: u64, size: u64) -> String { format!("{}%", if got >= size { 100 } else { (got * 100 / size.max(1)).min(99) }) }

/// Words of a file name as a search for another copy of it.
fn words(name: &str) -> String {
    let base = name.rsplit('/').next().unwrap_or(name);
    base.rsplit_once('.').map_or(base, |x| x.0).split(|c: char| !c.is_alphanumeric()).filter(|w| !w.is_empty()).collect::<Vec<_>>().join(" ")
}

/// What is here along the file, in `n` pieces: a piece that is not complete yet is paler.
fn bar(d: &Dl, p: Pal, h: Pixels, n: usize) -> impl IntoElement {
    div().h(h).flex().gap(px(1.)).rounded(px(3.)).overflow_hidden().when(!d.active() && !d.whole(), |x| x.opacity(0.45))
        .children(pieces(&d.map, n).into_iter().map(|v| div().flex_1().h_full().bg(p.track).when(v > 0, |x| x.child(div().size_full().bg(p.bar.opacity(if v == 255 { 1.0 } else { 0.2 + 0.35 * v as f32 / 255.0 }))))))
}

/// The width of a piece in the panel, as in the list of downloads of a usual window.
const PIECE: f32 = 10.;

/// The map in fewer pieces. Only what is complete is 255, and what has anything at all is not 0.
fn pieces(map: &[u8], n: usize) -> Vec<u8> {
    let n = n.clamp(1, map.len().max(1));
    (0..n).map(|i| {
        let part = &map[i * map.len() / n..(i + 1) * map.len() / n];
        let sum: usize = part.iter().map(|v| *v as usize).sum();
        if sum == 0 { 0 } else { (sum / part.len()).max(1) as u8 }
    }).collect()
}

/// A download in the panel: the parts that are here, where the player is, and the numbers one under another.
fn progress(d: &Dl, player: Option<&Player>, width: f32, p: Pal) -> Div {
    let (got, size) = (human(d.got), human(d.hit.size));
    let failed = match player.map(|pl| &pl.end) { Some(Some(Err(e))) => Some(e), _ => None };
    let title = match (&d.st, player) {
        _ if failed.is_some() => "The player stopped".into(),
        (_, Some(pl)) => pl.says(d.got > 0 || d.peers > 0),
        (St::Play, _) => "Playing".into(), (St::Run, _) => "Downloading".into(), (St::Wait, _) => "Waiting for its turn".into(), (St::Saving, _) => "Copying to the folder".into(), (St::Failed(_), _) => "Stopped".into(),
        _ if d.whole() => "Not saved to the folder yet".into(), _ if d.stream => "Played".into(), _ => "Paused".to_string(),
    };
    let at = player.filter(|_| failed.is_none()).and_then(|pl| Some((pl.pos? / pl.len.filter(|l| *l > 0.0)?).clamp(0.0, 1.0) as f32));
    let mut t = part(&title, "", p).child(div().pt(px(2.)).pb(px(7.)).child(div().relative().child(bar(d, p, px(10.), ((width - 24.) / PIECE) as usize))
        .children(at.map(|a| div().absolute().top(px(-2.)).h(px(14.)).w(px(3.)).rounded(px(1.)).left(relative(a)).bg(p.ink)))));
    let error = failed.or(match &d.st { St::Failed(e) => Some(e), _ => None });
    if let Some(e) = error { t = t.child(div().pb(px(4.)).text_size(px(13.)).text_color(p.crit).child(e.clone())); }
    t = t.child(if d.whole() { fact("Downloaded", "the whole file".into(), p) } else if d.stream { fact("On disk", format!("{got} of {size}"), p) } else { fact("Downloaded", format!("{got} of {size}, {}", percent(d.got, d.hit.size)), p) });
    if d.st == St::Play && !d.whole() {
        // what the player holds, and what is on the disk after it at the file's mean bitrate
        let ahead = match d.len.filter(|l| *l > 0.0) {
            Some(l) => { let part = d.ahead as f64 / d.hit.size.max(1) as f64 + player.and_then(Player::ahead).unwrap_or(0.0) / l; format!("{}, {}", clock(part * l), human((part * d.hit.size as f64) as u64)) }
            None => human(d.ahead),
        };
        t = t.child(fact("Ahead", ahead, p));
    }
    if matches!(d.st, St::Run | St::Play) && !d.whole() {
        t = t.child(fact("Speed", format!("{}/s", human(d.rate as u64)), p));
        let time = left(d.hit.size.saturating_sub(d.got) as f64 / d.rate.max(1.0));
        if !d.stream { t = t.child(fact("Time", if d.rate > 0.0 && !time.is_empty() { time } else { "unknown".into() }, p)); }
        t = t.child(fact("From", if d.peers == 0 { "looking for peers".into() } else { many(d.peers, "peer") }, p));
    }
    t
}

fn status(d: &Dl, p: Pal) -> impl IntoElement {
    let of = format!("{} of {}", human(d.got), human(d.hit.size));
    let row = div().flex().flex_wrap().gap_x(px(14.)).text_size(px(13.)).text_color(p.ink2);
    match &d.st {
        St::Play if d.whole() => row.child(format!("The whole file is downloaded, {}", human(d.hit.size))),
        St::Play if d.stream && d.got > 0 => row.child(div().font_weight(FontWeight::SEMIBOLD).text_color(p.ink).child(format!("{}/s", human(d.rate as u64)))).child(format!("Playing, {} kept of {}", human(d.got), human(d.hit.size))).child(many(d.peers, "peer")),
        St::Run | St::Play if d.got == 0 && d.peers == 0 => row.child("Looking for peers"),
        St::Run | St::Play => row.child(div().font_weight(FontWeight::SEMIBOLD).text_color(p.ink).child(format!("{}/s", human(d.rate as u64)))).child(of)
            .when(d.rate > 0.0, |x| x.child(left(d.hit.size.saturating_sub(d.got) as f64 / d.rate))).child(many(d.peers, "peer")),
        St::Wait => row.child("Waiting for its turn").when(d.got > 0, |x| x.child(of)),
        St::Paused if d.whole() => row.child(format!("Downloaded, {}. Not saved to the folder yet", human(d.hit.size))),
        St::Paused if d.stream => row.child(format!("Played, {} kept of {}", human(d.got), human(d.hit.size))),
        St::Paused => row.child(format!("Paused at {of}")),
        St::Saving => row.child("Copying to the folder"),
        St::Done(_) => row.child(human(d.hit.size)),
        St::Failed(e) => row.text_color(p.crit).child(div().min_w_0().child(format!("Stopped at {of}: {e}"))),
    }
}

impl Render for App {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let p = pal(cx);
        let narrow = is_narrow(window);
        self.panel = !narrow;
        self.look(cx);
        self.watch_fields(window, cx);
        self.side_fit = self.side_room(self.side_w, window);
        self.fit = self.cols;
        if !narrow { self.fit[0] = self.cols[0].min(self.room(narrow, window) - self.cols[1..].iter().sum::<f32>()).max(COL_MIN); }
        let shown = |i: usize| match i { 0 => self.files.is_none() && !narrow, 2 => self.files.is_none(), _ => true };
        self.name_w = f32::from(window.viewport_size().width) - if narrow { 0. } else { self.side_fit } - 24. - 48. - (0..3).filter(|i| shown(*i)).map(|i| self.fit[i]).sum::<f32>();
        div().size_full().flex().flex_col().bg(p.s).text_color(p.ink).text_size(px(14.)).line_height(relative(1.35)).key_context("Bdx").track_focus(&self.page_focus)
            .on_action(cx.listener(|me, _: &FocusSearch, window, cx| me.focus_input(window, cx)))
            .on_action(cx.listener(|me, _: &ToggleDownloads, window, cx| me.toggle_downloads(window, cx)))
            .on_action(cx.listener(|me, _: &ToggleSettings, window, cx| me.toggle_page(View::Settings, window, cx)))
            .on_action(cx.listener(|me, _: &Down, window, cx| me.step(1, window, cx)))
            .on_action(cx.listener(|me, _: &Up, window, cx| me.step(-1, window, cx)))
            .on_action(cx.listener(|me, _: &PageDown, window, cx| me.step(15, window, cx)))
            .on_action(cx.listener(|me, _: &PageUp, window, cx| me.step(-15, window, cx)))
            .on_action(cx.listener(|me, _: &Get, window, cx| if let Some(h) = me.target() { me.get(h, window, cx) }))
            .on_action(cx.listener(|me, _: &Play, _, cx| if let Some(h) = me.target() { me.play(h, cx) }))
            .on_action(cx.listener(|me, _: &CopyMagnet, _, cx| if let Some(h) = me.target() { me.copy_magnet(&h, cx) }))
            .on_action(cx.listener(|me, _: &ListFiles, _, cx| if me.files.is_none() { if let Some(h) = me.target() { me.list_files(h, cx) } }))
            .on_action(cx.listener(|me, _: &Back, window, cx| me.back(window, cx)))
            .on_action(|_: &Quit, _, cx| cx.quit())
            .child(self.header(p, cx))
            .map(|d| match self.view {
                View::Home => d.child(self.home(p, cx)),
                View::Search => d.child(self.filters(p, cx)).child(self.results(p, narrow, cx)),
                View::Downloads => d.child(self.downloads(p, cx)),
                View::Settings => d.child(self.settings(p, cx)),
            })
            .child(self.footer(narrow, p))
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_piece_is_full_only_when_all_of_it_is_here() {
        assert_eq!(super::pieces(&[255; 120], 29), [255; 29]);
        assert_eq!(super::pieces(&[255, 255, 255, 0, 0, 0, 0, 1], 4), [255, 127, 0, 1]);
        assert_eq!(super::pieces(&[9, 8], 50), [9, 8]);
        assert_eq!(super::pieces(&[0; 120], 7).len(), 7);
    }
}
