//! A file being played by mpv while it downloads: what the player says (over its IPC socket) and what the swarms give.

use crate::fetch::Net;
use bdx_search::{Hit, Index};
use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::Duration;

/// What mpv reports, by its own property names.
const PROPS: [&str; 7] = ["pause", "paused-for-cache", "cache-buffering-state", "time-pos", "duration", "demuxer-cache-time", "current-tracks/sub/external-filename"];

/// Our end of the line to mpv.
#[derive(Clone)]
struct Line(Arc<Mutex<Box<dyn Write + Send>>>);
impl std::fmt::Debug for Line { fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("Line") } }
impl Line { fn say(&self, command: Value) { let _ = self.0.lock().unwrap().write_all(format!("{}\n", json!({ "command": command })).as_bytes()); } }

#[derive(Default, Clone, Debug)]
pub struct Player {
    pub pause: bool,
    /// Stopped to wait for data, and how full the buffer is, in percent.
    pub waits: bool,
    pub filled: f64,
    pub pos: Option<f64>,
    pub len: Option<f64>,
    /// Data is there up to this second.
    pub till: Option<f64>,
    /// The player is gone: closed, or with what went wrong.
    pub end: Option<Result<(), String>>,
    /// The subtitle file on the screen, if it is one of ours.
    pub sub: Option<String>,
    /// Subtitle files it was given, and commands that wait until it has opened the film.
    given: Vec<String>,
    queue: Vec<Value>,
    stop: bool,
    sock: Option<Line>,
}

impl Player {
    fn set(&mut self, name: &str, v: &Value) {
        match name {
            "pause" => self.pause = v.as_bool().unwrap_or(false),
            "paused-for-cache" => self.waits = v.as_bool().unwrap_or(false),
            "cache-buffering-state" => self.filled = v.as_f64().unwrap_or(0.0),
            "time-pos" => self.pos = v.as_f64(),
            "duration" => self.len = v.as_f64(),
            "demuxer-cache-time" => self.till = v.as_f64(),
            "current-tracks/sub/external-filename" => self.sub = v.as_str().map(str::to_string),
            _ => {}
        }
    }

    /// Sends what waits, once there is a film to add it to.
    fn flush(&mut self) {
        let Some(s) = self.sock.clone().filter(|_| self.pos.is_some()) else { return };
        for c in self.queue.drain(..) { s.say(c); }
    }

    /// The state in words. `found`: some peer or some data is there.
    pub fn says(&self, found: bool) -> String {
        let at = |p: f64| match self.len { Some(l) => format!("{} of {}", clock(p), clock(l)), None => clock(p) };
        match self.pos {
            _ if !found => "Looking for peers".into(),
            None => "Loading the beginning".into(),
            Some(p) if self.waits => format!("Buffering {:.0}% at {}", self.filled, at(p)),
            Some(p) if self.pause => format!("Paused at {}", at(p)),
            Some(p) => format!("Playing {}", at(p)),
        }
    }

    /// Seconds that can be played without any more data.
    pub fn ahead(&self) -> Option<f64> { Some((self.till? - self.pos?).max(0.0)) }
}

/// 1:02:03
pub fn clock(s: f64) -> String {
    let s = s.max(0.0) as u64;
    if s >= 3600 { format!("{}:{:02}:{:02}", s / 3600, s / 60 % 60, s % 60) } else { format!("{}:{:02}", s / 60, s % 60) }
}

pub struct Stream {
    pub id: usize,
    pub hit: Hit,
    player: Arc<Mutex<Player>>,
}

impl Stream {
    /// Joins the swarms and starts mpv on a thread of its own.
    pub fn start(id: usize, hit: Hit, title: String, net: Arc<Net>, idx: Option<Arc<Index>>, args: Vec<String>) -> Stream {
        let player = Arc::new(Mutex::new(Player::default()));
        let (p, h) = (player.clone(), hit.clone());
        std::thread::spawn(move || {
            let sock = bt::os::ipc_path(&format!("bdx-desktop-{}-{id}", std::process::id()));
            let r = net.open(idx.as_deref(), &h).ok_or("bad infohash".to_string()).and_then(|url| run(&url, &title, &args, &sock, &p, || found(&net, &h)));
            let _ = std::fs::remove_file(&sock);
            p.lock().unwrap().end = Some(r);
        });
        Stream { id, hit, player }
    }

    pub fn player(&self) -> Player { self.player.lock().unwrap().clone() }

    /// It was given no subtitles yet.
    pub fn no_subs(&self) -> bool { self.player.lock().unwrap().given.is_empty() }

    /// Adds a subtitle file, once; `show`: and switches it on.
    pub fn give_sub(&self, file: &Path, title: &str, lang: &str, show: bool) {
        let mut p = self.player.lock().unwrap();
        let f = file.to_string_lossy().into_owned();
        if p.given.contains(&f) && !show { return; }
        // "cached" selects a file that was added before instead of adding it again
        p.queue.push(json!(["sub-add", f, if show { "cached" } else { "auto" }, title, lang]));
        if show { p.queue.push(json!(["set_property", "sub-visibility", true])); }
        if !p.given.contains(&f) { p.given.push(f); }
        p.flush();
    }

    pub fn hide_sub(&self) {
        let mut p = self.player.lock().unwrap();
        p.queue.push(json!(["set_property", "sid", "no"]));
        p.flush();
    }

    /// Closes the player.
    pub fn stop(&self) {
        let mut p = self.player.lock().unwrap();
        p.stop = true;
        if let Some(s) = &p.sock { s.say(json!(["quit"])); }
    }
}

/// Has any swarm of the file sent a part of it?
fn found(net: &Net, h: &Hit) -> bool {
    let Some((ih, fi)) = h.torrents.first().and_then(|t| Some((bt::unhex(&t.0)?, t.1 as usize))) else { return false };
    net.bt.holder(&ih, fi).or_else(|| Some((net.bt.get(&ih)?, fi))).is_some_and(|(t, f)| t.file_got(f) > 0)
}

fn run(url: &str, title: &str, args: &[String], sock: &str, p: &Mutex<Player>, found: impl Fn() -> bool) -> Result<(), String> {
    if p.lock().unwrap().stop { return Ok(()); }
    let mut c = Command::new("mpv").args(["--force-window=immediate", "--ytdl=no", "--cache=yes", "--network-timeout=120"]).args(args)
        .arg(format!("--title={title}")).arg(format!("--force-media-title={title}")).arg(format!("--input-ipc-server={sock}")).args(["--", url])
        .stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).spawn()
        .map_err(|e| if e.kind() == std::io::ErrorKind::NotFound { "mpv is not installed".to_string() } else { format!("mpv: {e}") })?;
    if let Some(s) = connect(sock, &mut c) { listen(s, p, &mut c); }
    match c.wait() {
        // what mpv returns when it could not play the file
        Ok(s) if s.code() == Some(2) => Err(if p.lock().unwrap().pos.is_none() && !found() { "nobody has sent this file yet: try again later or another copy".into() } else { "mpv could not play this file".into() }),
        Ok(s) if s.code() == Some(1) => Err("mpv did not start".into()),
        _ => Ok(()),
    }
}

/// mpv opens its socket a moment after it starts.
fn connect(sock: &str, c: &mut Child) -> Option<bt::os::Ipc> {
    for _ in 0..200 {
        if let Ok(s) = bt::os::ipc(sock) { return Some(s); }
        if c.try_wait().ok().flatten().is_some() { return None; }
        std::thread::sleep(Duration::from_millis(50));
    }
    None
}

/// Follows the player until it closes the socket.
fn listen((from, to): bt::os::Ipc, p: &Mutex<Player>, c: &mut Child) {
    let s = Line(Arc::new(Mutex::new(to)));
    for (i, n) in PROPS.iter().enumerate() { s.say(json!(["observe_property", i + 1, n])); }
    {
        let mut p = p.lock().unwrap();
        // stopped while it was starting
        if p.stop { let _ = c.kill(); return; }
        p.sock = Some(s);
    }
    for l in BufReader::new(from).lines() {
        let Ok(l) = l else { break };
        let Ok(v) = serde_json::from_str::<Value>(&l) else { continue };
        if v["event"] == "property-change" { let mut p = p.lock().unwrap(); p.set(v["name"].as_str().unwrap_or(""), &v["data"]); if !p.queue.is_empty() { p.flush(); } }
    }
    p.lock().unwrap().sock = None;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_player_in_words() {
        let mut p = Player::default();
        assert_eq!(p.says(false), "Looking for peers");
        assert_eq!(p.says(true), "Loading the beginning");
        for (n, v) in [("time-pos", json!(83.4)), ("duration", json!(3723.0)), ("demuxer-cache-time", json!(100.4))] { p.set(n, &v); }
        assert_eq!(p.says(true), "Playing 1:23 of 1:02:03");
        assert_eq!(p.ahead().unwrap().round(), 17.0);
        p.set("pause", &json!(true));
        assert_eq!(p.says(true), "Paused at 1:23 of 1:02:03");
        p.set("paused-for-cache", &json!(true));
        p.set("cache-buffering-state", &json!(40));
        assert_eq!(p.says(true), "Buffering 40% at 1:23 of 1:02:03");
        p.set("time-pos", &Value::Null);
        assert_eq!(p.says(true), "Loading the beginning");
    }
}
