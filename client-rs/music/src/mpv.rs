//! mpv in idle mode, driven over its JSON IPC socket.

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Default, Clone)]
pub struct State {
    pub pos: Option<f64>,
    pub dur: Option<f64>,
    pub paused: bool,
    pub volume: f64,
    /// mpv exited (its window was closed or it crashed); the next load starts a new one
    pub closed: bool,
}

struct Proc {
    child: Child,
    sock: Box<dyn Write + Send>,
    path: String,
}

pub struct Mpv {
    p: Mutex<Option<Proc>>,
    on_end: Sender<String>,
    video: bool,
    n: Mutex<u32>,
    pub st: Arc<Mutex<State>>,
}

impl Mpv {
    /// on_end gets the end-file reason ("eof", "error", ...) of every file mpv stops playing, and "closed" when mpv exits.
    pub fn start(on_end: Sender<String>, video: bool) -> std::io::Result<Mpv> {
        let m = Mpv { p: Mutex::new(None), on_end, video, n: Mutex::new(0),
                      st: Arc::new(Mutex::new(State { volume: 100.0, ..Default::default() })) };
        let p = m.spawn()?;
        *m.p.lock().unwrap() = Some(p);
        Ok(m)
    }

    fn spawn(&self) -> std::io::Result<Proc> {
        let n = { let mut n = self.n.lock().unwrap(); *n += 1; *n };
        let path = bt::os::ipc_path(&format!("bdx-music-{}-{n}", std::process::id()));
        let _ = std::fs::remove_file(&path);
        let mut args = vec!["--idle=yes".to_string(), "--no-terminal".into(), "--ytdl=no".into(), format!("--input-ipc-server={path}"),
                            "--cache=yes".into(), "--network-timeout=120".into()];
        if self.video {
            // a window of its own; mpv keys work in it too (space, arrows, f for fullscreen, j for subtitles)
            args.extend(["--force-window=immediate", "--keep-open=no", "--demuxer-max-bytes=512MiB", "--demuxer-readahead-secs=60",
                         "--title=bdx video: ${media-title}", "--sub-auto=no"].map(String::from));
        } else {
            args.extend(["--no-video", "--audio-display=no", "--demuxer-max-bytes=128MiB", "--demuxer-readahead-secs=120"].map(String::from));
        }
        if let Ok(x) = std::env::var("BDX_MPV_ARGS") { args.extend(x.split_whitespace().map(String::from)); }
        let volume = self.st.lock().unwrap().volume;
        args.push(format!("--volume={volume}"));
        let child = Command::new("mpv").args(&args).stdin(Stdio::null()).stdout(Stdio::null()).stderr(Stdio::null()).spawn()?;
        let mut sock = None;
        for _ in 0..100 {
            if let Ok(s) = bt::os::ipc(&path) { sock = Some(s); break; }
            std::thread::sleep(Duration::from_millis(50));
        }
        let (rd, mut sock) = sock.ok_or_else(|| std::io::Error::other("mpv IPC socket did not appear"))?;
        { let mut s = self.st.lock().unwrap(); s.closed = false; s.pos = None; s.dur = None; s.paused = false; }
        let (st2, on_end) = (self.st.clone(), self.on_end.clone());
        std::thread::spawn(move || {
            for line in BufReader::new(rd).lines() {
                let Ok(line) = line else { break };
                let Ok(m) = serde_json::from_str::<Value>(&line) else { continue };
                match m["event"].as_str() {
                    Some("property-change") => {
                        let mut s = st2.lock().unwrap();
                        let d = &m["data"];
                        match m["name"].as_str() {
                            Some("time-pos") => s.pos = d.as_f64(),
                            Some("duration") => s.dur = d.as_f64(),
                            Some("pause") => s.paused = d.as_bool().unwrap_or(false),
                            Some("volume") => { if let Some(v) = d.as_f64() { s.volume = v; } }
                            _ => {}
                        }
                    }
                    Some("end-file") => { let _ = on_end.send(m["reason"].as_str().unwrap_or("").to_string()); }
                    _ => {}
                }
            }
            // the socket closed: this mpv is gone
            if let Ok(mut s) = st2.lock() { s.closed = true; }
            let _ = on_end.send("closed".into());
        });
        for (i, p) in ["time-pos", "duration", "pause", "volume"].iter().enumerate() {
            let _ = sock.write_all(format!("{}\n", json!({ "command": ["observe_property", i + 1, p] })).as_bytes());
        }
        Ok(Proc { child, sock, path })
    }

    pub fn closed(&self) -> bool { self.st.lock().unwrap().closed }

    pub fn cmd(&self, c: Value) {
        if let Some(p) = self.p.lock().unwrap().as_mut() {
            let _ = p.sock.write_all(format!("{}\n", json!({ "command": c })).as_bytes());
        }
    }

    /// Plays url from start (seconds); starts a new mpv when the last one was closed.
    pub fn load(&self, url: &str, title: &str, start: f64) {
        {
            let mut p = self.p.lock().unwrap();
            let dead = match p.as_mut() { Some(x) => self.st.lock().unwrap().closed || x.child.try_wait().ok().flatten().is_some(), None => true };
            if dead {
                if let Some(mut old) = p.take() { let _ = old.child.kill(); let _ = old.child.wait(); let _ = std::fs::remove_file(&old.path); }
                match self.spawn() { Ok(x) => *p = Some(x), Err(_) => return }
            }
        }
        { let mut s = self.st.lock().unwrap(); s.pos = None; s.dur = None; }
        let mut opts = format!("force-media-title={}", title.replace(',', " "));
        if start > 0.0 { opts += &format!(",start={start:.1}"); }
        self.cmd(json!(["loadfile", url, "replace", -1, opts]));
        self.cmd(json!(["set_property", "pause", false]));
    }
}

impl Drop for Mpv {
    fn drop(&mut self) {
        if let Some(mut p) = self.p.lock().unwrap().take() {
            let _ = p.sock.write_all(format!("{}\n", json!({ "command": ["quit"] })).as_bytes());
            std::thread::sleep(Duration::from_millis(200));
            let _ = p.child.kill();
            let _ = p.child.wait();
            let _ = std::fs::remove_file(&p.path);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn talks_to_mpv() {
        // nothing to talk to
        if Command::new("mpv").arg("--version").stdout(Stdio::null()).status().is_err() { return; }
        let (tx, rx) = std::sync::mpsc::channel();
        let m = Mpv::start(tx, false).unwrap();
        m.cmd(json!(["set_property", "volume", 37]));
        for _ in 0..100 { if m.st.lock().unwrap().volume == 37.0 { break; } std::thread::sleep(Duration::from_millis(50)); }
        assert_eq!(m.st.lock().unwrap().volume, 37.0);
        m.cmd(json!(["quit"]));
        assert_eq!(rx.recv_timeout(Duration::from_secs(5)).unwrap(), "closed");
        assert!(m.closed());
    }
}
