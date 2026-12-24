"""bdx music: search songs in public torrents and play them while they download, in the best quality available.

  bdx-music                 start with an empty search box
  bdx-music pink floyd      start with a search
Keys: / search   Enter play   a add to queue   Tab songs/albums   q quality   v versions of a song
      space pause   n/p next/previous   ←/→ seek 10 s   +/- volume   x quit
Quality modes (q): Макс (hi-res first), CD (16-bit lossless first), MP3 (lossy, less traffic), Быстро (most peers).
Needs mpv and the system python3 with libtorrent (streamd.py); downloaded files stay in ~/.cache/bdx/music.
"""
import curses, json, locale, os, socket, subprocess, sys, threading, time, unicodedata, urllib.parse, urllib.request
here = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, here)
from quality import MODES, HIRES, LOSSLESS_T, HIGH, annotate, songs, albums, pick, ranked, classify, is_audio, split_title

START_TIMEOUT = 35   # s without playback before another version of the song is tried
NO_PEERS = 12       # s with no live peer before another version is tried
RACE = 4            # versions of a song whose swarms are joined when it starts
WARM_TOP = 6         # best versions of the top songs whose swarms are joined right after a search

def human(n):
    for u in ("Б", "К", "М", "Г"):
        if n < 1024 or u == "Г":
            return f"{n:.0f}{u}" if u == "Б" else f"{n:.1f}{u}" if n < 10 else f"{n:.0f}{u}"
        n /= 1024

def mmss(t):
    if t is None:
        return "--:--"
    t = int(t); return f"{t // 60}:{t % 60:02d}"

def width(s):
    return sum(2 if unicodedata.east_asian_width(c) in "WF" else 0 if unicodedata.combining(c) else 1 for c in s)

def fit(s, w):
    """s cut or padded to exactly w terminal cells."""
    out = []; n = 0
    for c in s:
        cw = 2 if unicodedata.east_asian_width(c) in "WF" else 0 if unicodedata.combining(c) else 1
        if n + cw > w - (1 if width(s) > w else 0):
            break
        out.append(c); n += cw
    r = "".join(out) + ("…" if width(s) > w else "")
    return r + " " * (w - width(r))

# ---------------- streamd and mpv ----------------

class Stream:
    """The local streaming daemon (system python3 + libtorrent)."""
    def __init__(self):
        self.p = subprocess.Popen(["/usr/bin/python3", os.path.join(here, "streamd.py")], stdin=subprocess.PIPE,
                                  stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        self.base = f"http://127.0.0.1:{int(self.p.stdout.readline().split()[1])}"
    def url(self, ih, fi):
        return f"{self.base}/stream/{ih}/{fi}"
    def get(self, path, timeout=5):
        try:
            return json.load(urllib.request.urlopen(f"{self.base}/{path}", timeout=timeout))
        except Exception:
            return None
    def bg(self, path, timeout=60):
        threading.Thread(target=self.get, args=(path, timeout), daemon=True).start()

class Mpv:
    """mpv in idle mode, driven over its JSON IPC socket."""
    def __init__(self, on_end):
        rt = os.environ.get("XDG_RUNTIME_DIR") or "/tmp"
        self.sock_path = os.path.join(rt, f"bdx-music-{os.getpid()}.sock")
        self.p = subprocess.Popen(["mpv", "--idle=yes", "--no-video", "--no-terminal", "--audio-display=no", "--ytdl=no",
                                   f"--input-ipc-server={self.sock_path}", "--cache=yes", "--demuxer-max-bytes=128MiB",
                                   "--demuxer-readahead-secs=120", "--network-timeout=120",
                                   *os.environ.get("BDX_MPV_ARGS", "").split()],
                                  stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        for _ in range(100):
            try:
                self.s = socket.socket(socket.AF_UNIX); self.s.connect(self.sock_path); break
            except OSError:
                time.sleep(0.05)
        self.on_end = on_end; self.lock = threading.Lock()
        self.pos = self.dur = None; self.paused = False; self.volume = 100; self.cache = None
        threading.Thread(target=self._read, daemon=True).start()
        for i, prop in enumerate(("time-pos", "duration", "pause", "volume", "demuxer-cache-time"), 1):
            self.cmd("observe_property", i, prop)
    def cmd(self, *args):
        with self.lock:
            try:
                self.s.sendall((json.dumps({"command": list(args)}) + "\n").encode())
            except OSError:
                pass
    def _read(self):
        buf = b""
        while True:
            try:
                d = self.s.recv(65536)
            except OSError:
                return
            if not d:
                return
            buf += d
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                try:
                    m = json.loads(line)
                except ValueError:
                    continue
                ev = m.get("event")
                if ev == "property-change":
                    v = m.get("data"); n = m.get("name")
                    if n == "time-pos": self.pos = v
                    elif n == "duration": self.dur = v
                    elif n == "pause": self.paused = bool(v)
                    elif n == "volume" and v is not None: self.volume = v
                    elif n == "demuxer-cache-time": self.cache = v
                elif ev == "end-file":
                    self.on_end(m.get("reason"))
    def load(self, url, title, start=0):
        self.pos = self.dur = self.cache = None
        opts = f"force-media-title={title.replace(',', ' ')}" + (f",start={start:.1f}" if start else "")
        self.cmd("loadfile", url, "replace", -1, opts)
        self.cmd("set_property", "pause", False)
    def close(self):
        self.cmd("quit"); 
        try:
            self.p.wait(2)
        except Exception:
            self.p.kill()
        try:
            os.unlink(self.sock_path)
        except OSError:
            pass

# ---------------- app state ----------------

class App:
    def __init__(self, query):
        self.lock = threading.RLock(); self.msg = "загружаю индекс…"; self.idx = None
        self.query = query; self.editing = not query; self.edit = query
        self.files = []; self.mode = 0; self.view = "songs"; self.items = []; self.cur = 0; self.top = 0
        self.versions = None  # (song, cursor) when the versions list is open
        self.queue = []; self.qpos = -1; self.playing = None; self.load_t = 0; self.tried = set(); self.searching = False
        self.hover = (None, 0); self.falling = False; self.stream_stat = None; self.started = False; self.song_t = 0
        self.stream = Stream(); self.mpv = Mpv(self.on_end)
        threading.Thread(target=self.load_index, daemon=True).start()

    def load_index(self):
        from index import Index
        try:
            idx = Index(); mf = idx.mf
        except Exception as e:
            self.msg = f"индекс недоступен: {e}"; return
        self.idx = idx
        self.msg = f"{mf['ndocs'] / 1e6:.2f} млн файлов в {mf['ntorrents']:,} раздачах".replace(",", " ")
        if self.query:
            self.search(self.query)

    def search(self, q):
        if not self.idx:
            self.query = q; return
        self.searching = True; self.msg = f"ищу «{q}»…"
        def run():
            t = time.time()
            try:
                res, st = self.idx.search(q, 200)
            except Exception as e:
                self.msg = f"ошибка поиска: {e}"; self.searching = False; return
            with self.lock:
                self.files = annotate(res); self.query = q; self.cur = self.top = 0; self.versions = None
                self.regroup(); self.searching = False
                n = len(self.items)
                self.msg = f"«{q}»: {n} {'песен' if self.view == 'songs' else 'альбомов'} за {time.time() - t:.1f} с"
            # join the swarms of the likely picks while the user looks: a few versions of the top songs,
            # so that a play can start from a version with live peers
            seen = set()
            for n, it in enumerate(self.items[:WARM_TOP]):
                vs = ranked(it["versions"], self.mode)[:RACE if n < 3 else 1] if self.view == "songs" else it["tracks"][:1]
                for v in vs:
                    ih, fi = v["torrents"][0]
                    if ih not in seen:  # the top song's versions fetch their first piece (keeps seeds connected)
                        seen.add(ih); self.stream.bg(f"head/{ih}/{fi}" if n == 0 else f"warm/{ih}")
        threading.Thread(target=run, daemon=True).start()

    def regroup(self):
        self.items = songs(self.files, self.mode) if self.view == "songs" else albums(self.files, self.mode)
        if self.view == "albums":
            for al in self.items:
                al["best"] = pick(al["tracks"], self.mode)
        self.cur = min(self.cur, max(0, len(self.items) - 1))

    # ---- playback ----
    def entry(self, f, song=None):
        """Queue entry for one file version; song keeps the alternatives for quality switches and fallback."""
        ih, fi = f["torrents"][0]
        return {"ih": ih, "fi": fi, "name": f["name"], "title": f.get("title") or f["name"], "artist": f.get("artist", ""),
                "label": f["label"], "tier": f["tier"], "size": f["size"], "peers": f["peers"], "torrent": f["torrent"],
                "versions": song["versions"] if song else None}

    def play_at(self, i, start=0):
        if not 0 <= i < len(self.queue):
            return
        self.qpos = i; e = self.queue[i]; self.playing = e; self.load_t = time.time(); self.started = False
        self.mpv.load(self.stream.url(e["ih"], e["fi"]), f"{e['artist']} — {e['title']}" if e["artist"] else e["title"], start)
        if i + 1 < len(self.queue):  # the next track downloads in the background
            n = self.queue[i + 1]; self.stream.bg(f"prefetch/{n['ih']}/{n['fi']}")

    def on_end(self, reason):
        if reason == "eof":
            with self.lock:
                if self.qpos + 1 < len(self.queue):
                    self.play_at(self.qpos + 1)
                else:
                    self.playing = None
        elif reason == "error":
            self.fallback("не открылся")

    def fallback(self, why):
        """Another version of the playing song at the same position: the best for the mode among the versions
        whose swarm has live peers (they were joined when the song started), else the next best."""
        e = self.playing
        if not e or self.falling:
            return
        if not e["versions"]:
            self.msg = f"{why}: других версий нет"; return
        self.falling = True
        threading.Thread(target=self._fallback, args=(e, why), daemon=True).start()

    def _fallback(self, e, why):
        try:
            self.tried.add((e["ih"], e["fi"]))
            rest = [v for v in ranked(e["versions"], self.mode) if tuple(v["torrents"][0]) not in self.tried]
            if not rest:
                self.msg = f"{why}: все версии перепробованы"; return
            live = [v for v in rest[:RACE * 2] if (self.stream.get(f"status/{v['torrents'][0][0]}", 1) or {}).get("live")]
            v = (live or rest)[0]
            for w in rest[1:RACE]:
                self.stream.bg(f"warm/{w['torrents'][0][0]}")
            with self.lock:
                if self.playing is not e:
                    return
                self._switch(v, e, why)
        finally:
            self.falling = False

    def _switch(self, v, e, why):
        self.queue[self.qpos] = self.entry(v, {"versions": e["versions"]})
        self.msg = f"{why} — беру {v['label']} из «{v['torrent'][:40]}»"
        self.play_at(self.qpos, self.mpv.pos or 0)

    def enqueue(self, play):
        if not self.items:
            return
        it = self.items[self.cur]
        if self.view == "songs":
            if self.versions:
                song, vc = self.versions; es = [self.entry(song["versions"][vc], song)]
            else:
                threading.Thread(target=self.start_song, args=(it, play), daemon=True).start(); return
            self.add(es, play)
        else:
            self.msg = f"открываю альбом «{it['name'][:50]}»…"
            threading.Thread(target=self.add_album, args=(it, play), daemon=True).start()

    def start_song(self, song, play):
        """The best version for the mode among those whose swarm already has live peers (joined after the search)."""
        self.song_t = time.time()
        cands = ranked(song["versions"], self.mode)
        for w in cands[:RACE]:
            self.stream.bg(f"warm/{w['torrents'][0][0]}")
        st = {}
        def get(v):
            st[id(v)] = self.stream.get(f"status/{v['torrents'][0][0]}", 1) or {}
        ts = [threading.Thread(target=get, args=(v,)) for v in cands[:RACE * 2]]
        [t.start() for t in ts]; [t.join() for t in ts]
        live = [v for v in cands[:RACE * 2] if st.get(id(v), {}).get("live")]
        v = live[0] if live else cands[0]
        if v is not cands[0]:
            self.msg = f"{cands[0]['label']} без пиров — играю {v['label']} из «{v['torrent'][:40]}»"
        self.add([self.entry(v, song)], play)

    def add(self, es, play):
        if not es[0].get("versions"):
            self.song_t = time.time()
        with self.lock:
            at = len(self.queue)
            if play and self.qpos >= 0:
                at = self.qpos + 1
            self.queue[at:at] = es
            if play or self.playing is None:
                self.tried = set(); self.play_at(at)
            else:
                self.msg = f"в очереди: {len(self.queue) - self.qpos - 1}"

    def add_album(self, al, play):
        """All audio files of the album's torrent, in path order (the full list comes with the metadata)."""
        ih = al["ih"]; files = self.stream.get(f"files/{ih}", timeout=90)
        if not isinstance(files, list):
            self.msg = "у альбома нет пиров (метаданные не пришли)"; return
        es = []
        for fi, (path, size) in sorted(enumerate(files), key=lambda x: x[1][0]):
            name = path.rsplit("/", 1)[-1]
            if not is_audio(name) or size < 200 << 10:
                continue
            tier, label = classify(path, al["name"]); a, t = split_title(name)
            es.append({"ih": ih, "fi": fi, "name": name, "title": t, "artist": a, "label": label, "tier": tier,
                       "size": size, "peers": al["peers"], "torrent": al["name"], "versions": None})
        if not es:
            self.msg = "в раздаче нет аудиофайлов"; return
        self.add(es, play); self.msg = f"альбом: {len(es)} треков"

    def set_mode(self, m):
        with self.lock:
            self.mode = m % len(MODES); self.regroup()
            self.msg = f"качество: {MODES[self.mode][0]}"
            e = self.playing
            if e and e["versions"]:  # the playing song switches to the new mode's version at the same position
                v = pick(e["versions"], self.mode)
                if tuple(v["torrents"][0]) != (e["ih"], e["fi"]):
                    self.queue[self.qpos] = self.entry(v, {"versions": e["versions"]}); self.tried = set()
                    self.play_at(self.qpos, self.mpv.pos or 0); self.msg += f" — играю {v['label']}"

    def tick(self):
        """Watchdog: no playback START_TIMEOUT s after a load -> another version; head-prefetch the hovered row."""
        e = self.playing
        if e and self.mpv.pos is not None and not self.started:
            self.started = True; self.msg = f"старт за {time.time() - self.song_t:.1f} с: {e['label']}, «{e['torrent'][:50]}»"
        if e and self.mpv.pos is None:
            st = self.stream_stat or {}; age = time.time() - self.load_t
            if age > START_TIMEOUT:
                self.fallback("долго нет данных")
            elif age > NO_PEERS and st.get("ih") == e["ih"] and not st.get("peers"):
                self.fallback("нет пиров")
        if self.items and not self.editing:
            it = self.items[self.cur]; b = it["best"]
            key = tuple(b["torrents"][0])
            if self.hover[0] != key:
                self.hover = (key, time.time())
            elif self.hover[1] and time.time() - self.hover[1] > 0.6:
                self.stream.bg(f"head/{key[0]}/{key[1]}"); self.hover = (key, 0)

# ---------------- drawing ----------------

C_HIRES, C_LOSSLESS, C_HIGH, C_DIM, C_SEL, C_BAR, C_HEAD = range(1, 8)

def tier_color(t):
    return curses.color_pair({HIRES: C_HIRES, LOSSLESS_T: C_LOSSLESS, HIGH: C_HIGH}.get(t, C_DIM))

def draw(scr, app):
    scr.erase(); H, W = scr.getmaxyx()
    if H < 8 or W < 50:
        scr.addstr(0, 0, "окно слишком маленькое"[:W - 1]); return
    def put(y, x, s, attr=0):
        try:
            scr.addstr(y, x, fit(s, max(0, W - x - (1 if y == H - 1 else 0))) if x + width(s) >= W else s, attr)
        except curses.error:
            pass
    modes = "  ".join(f"[{n}]" if i == app.mode else n for i, (n, _) in enumerate(MODES))
    put(0, 0, fit(f" bdx music   качество (q): {modes}   вид (Tab): {'песни' if app.view == 'songs' else 'альбомы'}", W), curses.color_pair(C_HEAD) | curses.A_BOLD)
    box = app.edit if app.editing else app.query
    put(1, 0, " поиск: ", curses.A_BOLD); put(1, 8, box + ("█" if app.editing else ""), curses.A_UNDERLINE if app.editing else 0)
    put(2, 0, fit(" " + ("⏳ " if app.searching else "") + app.msg, W), curses.color_pair(C_DIM))
    list_h = H - 7; y0 = 4
    with app.lock:
        if app.versions:
            song, vc = app.versions
            put(3, 0, fit(f"  версии «{song['best']['title']}» — Enter играть, Esc назад", W), curses.A_BOLD)
            rows = song["versions"]; cur = vc
        else:
            if app.view == "songs":
                hdr = f"  {'#':>3}  {fit('песня', W - 62)}{fit('исполнитель', 18)}{fit('качество', 14)}{'размер':>7} {'пиры':>5} {'верс':>5}"
            else:
                hdr = f"  {'#':>3}  {fit('альбом (раздача)', W - 44)}{fit('качество', 14)}{'треков':>7} {'пиры':>5} {'всего':>7}"
            put(3, 0, fit(hdr, W), curses.A_BOLD); rows = app.items; cur = app.cur
        if cur < app.top: app.top = cur
        if cur >= app.top + list_h: app.top = cur - list_h + 1
        for i in range(app.top, min(len(rows), app.top + list_h)):
            r = rows[i]; sel = i == cur
            if app.versions:
                line = f"  {i + 1:>3}  {fit(r['label'], 14)}{human(r['size']):>7} {r['peers']:>5}  {fit(r['name'], 40)}  {r['torrent']}"
                t = r["tier"]
            elif app.view == "songs":
                b = r["best"]; t = b["tier"]
                line = f"  {i + 1:>3}  {fit(b['title'], W - 62)}{fit(b['artist'], 18)}{fit(b['label'], 14)}{human(b['size']):>7} {b['peers']:>5} {len(r['versions']):>5}"
            else:
                t = r["tier"]
                line = f"  {i + 1:>3}  {fit(r['name'], W - 44)}{fit(r['label'], 14)}{len(r['tracks']):>7} {r['peers']:>5} {human(r['size']):>7}"
            put(y0 + i - app.top, 0, fit(line, W), curses.color_pair(C_SEL) | curses.A_BOLD if sel else tier_color(t))
        # now playing
        e = app.playing; m = app.mpv; yb = H - 3
        if e:
            st = app.stream_stat if (app.stream_stat or {}).get("ih") == e["ih"] else {}
            pos, dur = m.pos, m.dur
            state = "⏸" if m.paused else ("⏳" if pos is None else "▶")
            who = f"{e['artist']} — {e['title']}" if e["artist"] else e["title"]
            put(yb, 0, fit(f" {state} {who}   [{e['label']}]  {e['torrent']}", W), curses.color_pair(C_BAR) | curses.A_BOLD)
            frac = (pos / dur) if pos and dur else 0
            bw = max(10, W - 62); fill = int(bw * frac)
            have = st.get("have", 0) / st["size"] if st.get("size") else 0
            hb = int(bw * have)
            bar = "".join("█" if j < fill else ("▒" if j < hb else "░") for j in range(bw))
            net = f"пиров {st.get('peers', 0)}  {st.get('rate', 0) / 2**20:.1f} МБ/с  скачано {have * 100:.0f}%" if st.get("meta") else "ищу пиров…"
            put(yb + 1, 0, fit(f" {mmss(pos)} {bar} {mmss(dur)}  {net}  гр {m.volume:.0f}%  очередь {len(app.queue) - app.qpos - 1}", W))
        else:
            put(yb, 0, fit(" ничего не играет", W), curses.color_pair(C_DIM))
        help_ = "Enter играть  a в очередь  / поиск  Tab вид  q качество  v версии  пробел пауза  n/p трек  ←→ ±10с  +/- громкость  x выход"
        put(H - 1, 0, fit(" " + help_, W - 1), curses.color_pair(C_DIM))

def main(scr, app):
    curses.curs_set(0); curses.use_default_colors(); scr.timeout(200); scr.keypad(True)
    for i, (fg, bg) in enumerate([(curses.COLOR_MAGENTA, -1), (curses.COLOR_GREEN, -1), (curses.COLOR_CYAN, -1), (8 if curses.COLORS > 8 else curses.COLOR_WHITE, -1),
                                  (curses.COLOR_BLACK, curses.COLOR_CYAN), (curses.COLOR_YELLOW, -1), (curses.COLOR_BLACK, curses.COLOR_WHITE)], 1):
        curses.init_pair(i, fg, bg)
    last_stat = 0
    while True:
        if time.time() - last_stat > 1 and app.playing:
            e = app.playing
            def upd(e=e):
                s = app.stream.get(f"status/{e['ih']}/{e['fi']}", 2)
                if s is not None:
                    s["ih"] = e["ih"]; app.stream_stat = s
            threading.Thread(target=upd, daemon=True).start()
            last_stat = time.time()
        app.tick(); draw(scr, app); scr.refresh()
        try:
            k = scr.get_wch()
        except curses.error:
            continue
        if k == curses.KEY_RESIZE:
            continue
        if app.editing:
            if k in ("\n", "\r", curses.KEY_ENTER):
                app.editing = False
                if app.edit.strip():
                    app.search(app.edit.strip())
            elif k == "\x1b":
                app.editing = False; app.edit = app.query
            elif k in (curses.KEY_BACKSPACE, "\x7f", "\b"):
                app.edit = app.edit[:-1]
            elif k == "\x15":  # ctrl-u
                app.edit = ""
            elif isinstance(k, str) and k.isprintable():
                app.edit += k
            continue
        rows = app.versions[0]["versions"] if app.versions else app.items
        def move(d):
            if app.versions:
                s, c = app.versions; app.versions = (s, max(0, min(len(rows) - 1, c + d)))
            else:
                app.cur = max(0, min(len(rows) - 1, app.cur + d))
        if k in ("x", "\x03"):
            return
        elif k in ("/", "i"):
            app.editing = True; app.edit = ""
        elif k in (curses.KEY_DOWN, "j"): move(1)
        elif k in (curses.KEY_UP, "k"): move(-1)
        elif k == curses.KEY_NPAGE: move(10)
        elif k == curses.KEY_PPAGE: move(-10)
        elif k == curses.KEY_HOME: move(-10**6)
        elif k == curses.KEY_END: move(10**6)
        elif k in ("\n", "\r", curses.KEY_ENTER):
            app.enqueue(True); app.versions = None
        elif k == "a":
            app.enqueue(False)
        elif k == "\t" and not app.versions:
            app.view = "albums" if app.view == "songs" else "songs"; app.cur = 0; app.regroup()
        elif k == "q":
            app.set_mode(app.mode + 1)
        elif k == "v" and app.view == "songs" and app.items and not app.versions:
            app.versions = (app.items[app.cur], 0)
        elif k == "\x1b":
            app.versions = None
        elif k == " ":
            app.mpv.cmd("cycle", "pause")
        elif k == "n":
            with app.lock: app.play_at(app.qpos + 1)
        elif k == "p":
            with app.lock: app.play_at(max(0, app.qpos - 1))
        elif k == curses.KEY_RIGHT:
            app.mpv.cmd("seek", 10)
        elif k == curses.KEY_LEFT:
            app.mpv.cmd("seek", -10)
        elif k in ("+", "="):
            app.mpv.cmd("add", "volume", 5)
        elif k == "-":
            app.mpv.cmd("add", "volume", -5)

if __name__ == "__main__":
    locale.setlocale(locale.LC_ALL, "")
    os.environ.setdefault("ESCDELAY", "25")
    app = App(" ".join(sys.argv[1:]))
    try:
        curses.wrapper(main, app)
    finally:
        app.mpv.close(); app.stream.p.stdin.close()
