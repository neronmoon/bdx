//! bdx-desktop: search every file in public torrents, download and play it. The window is GPUI (gpui.rs), laid out in ui.rs.

mod app;
mod common;
mod detail;
mod downloads;
mod peers;
mod icons;
mod play;
mod progress;
mod settings;
mod subs;
mod status;
#[allow(dead_code)]
#[path = "../../bdx/src/fetch.rs"]
mod fetch;
#[allow(dead_code)]
#[path = "../../bdx/src/kind.rs"]
mod kind;
#[allow(dead_code)]
#[path = "../../music/src/quality.rs"]
mod quality;
#[allow(dead_code)]
#[path = "../../music/src/video.rs"]
mod video;
mod ui;

/// fetch.rs is shared with the terminal client and formats sizes with this.
pub use common::human;

use gpui_kit::*;
use std::path::PathBuf;
use std::sync::Arc;

actions!(bdx, [FocusSearch, ToggleDownloads, ToggleSettings, Up, Down, PageUp, PageDown, Get, Play, CopyMagnet, ListFiles, Back, Quit]);

fn home() -> PathBuf { PathBuf::from(std::env::var("HOME").unwrap_or_else(|_| ".".into())) }

/// Cmd on macOS, Ctrl elsewhere.
#[cfg(target_os = "macos")]
macro_rules! main_key { ($k:literal) => { concat!("cmd-", $k) } }
#[cfg(not(target_os = "macos"))]
macro_rules! main_key { ($k:literal) => { concat!("ctrl-", $k) } }

fn keys() -> Vec<KeyBinding> {
    let (all, list, input) = (Some("Bdx"), Some("Hits"), Some("Bdx > Input"));
    vec![
        KeyBinding::new(main_key!("k"), FocusSearch, all), KeyBinding::new(main_key!("f"), FocusSearch, all), KeyBinding::new("/", FocusSearch, list),
        KeyBinding::new(main_key!("j"), ToggleDownloads, all), KeyBinding::new(main_key!(","), ToggleSettings, all), KeyBinding::new(main_key!("q"), Quit, all),
        KeyBinding::new("down", Down, input), KeyBinding::new("up", Up, input),
        KeyBinding::new("down", Down, list), KeyBinding::new("up", Up, list), KeyBinding::new("j", Down, list), KeyBinding::new("k", Up, list),
        KeyBinding::new("pagedown", PageDown, list), KeyBinding::new("pageup", PageUp, list),
        KeyBinding::new("enter", Get, list), KeyBinding::new("space", Play, list), KeyBinding::new("c", CopyMagnet, list), KeyBinding::new("f", ListFiles, list),
        KeyBinding::new("escape", Back, all), KeyBinding::new("escape", Back, input),
    ]
}

fn main() -> anyhow::Result<()> {
    // BDX_DESKTOP_DIR: another place for the list and the cache (checks run next to the user's own window)
    let own = std::env::var_os("BDX_DESKTOP_DIR").map(PathBuf::from);
    let data = own.clone().unwrap_or_else(|| home().join(".local/share/bdx"));
    let cache = own.map_or_else(|| home().join(".cache/bdx/desktop"), |d| d.join("cache"));
    std::fs::create_dir_all(&data)?;
    std::fs::create_dir_all(&cache)?;
    // two sessions in one cache would write over each other
    let lock = std::fs::File::create(data.join("desktop.lock"))?;
    if lock.try_lock().is_err() { anyhow::bail!("bdx is already running"); }

    let file = data.join("desktop.json");
    let saved = downloads::load(&file);
    downloads::tidy_cache(&cache, &saved.dls, &saved.kept);
    fetch::clean_cache(&cache);
    let rt = tokio::runtime::Runtime::new()?;
    let bt = rt.block_on(bt::Session::start(cache.clone(), 6883))?;
    let port = rt.block_on(bt::http::serve(bt.clone(), 0))?;
    bt::torrent::set_ahead(32 << 20);
    let net = Arc::new(fetch::Net { rt: rt.handle().clone(), bt, port, cache });

    gpui_kit::application().with_assets(icons::Icons).run(move |cx| {
        gpui_kit::init(cx);
        cx.bind_keys(keys());
        cx.on_window_closed(|cx, _| if cx.windows().is_empty() { cx.quit() }).detach();
        let opts = WindowOptions {
            window_bounds: Some(WindowBounds::Windowed(Bounds::centered(None, size(px(1200.), px(720.)), cx))),
            window_min_size: Some(size(px(560.), px(360.))),
            titlebar: Some(TitlebarOptions { title: Some("bdx".into()), ..Default::default() }),
            app_id: Some("bdx-desktop".into()),
            ..Default::default()
        };
        gpui_kit::open_window(opts, cx, move |window, cx| cx.new(|cx| app::App::new(net, saved, file, window, cx))).detach_and_log_err(cx);
    });
    // peers get no goodbye; what they sent is in the cache already
    rt.shutdown_timeout(std::time::Duration::from_millis(300));
    drop(lock);
    Ok(())
}
