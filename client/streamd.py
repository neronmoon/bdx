"""Streams one file of a torrent over local HTTP while it downloads (libtorrent; run with the system python3).

  /usr/bin/python3 client/streamd.py [--port 0] [--dir ~/.cache/bdx/music]
Prints "port N" on stdout once listening and exits when stdin closes (the parent died).

  GET /stream/<ih>/<fi>   the file's bytes, Range supported; blocks until the needed pieces arrive
                          (pieces right after the read position get deadlines, the rest go in order)
  GET /status/<ih>/<fi>   {"meta", "peers", "rate", "have" (bytes of this file), "size", "name"}
  GET /files/<ih>         [[path, size], ...] once the metadata is there (waits up to 60 s)
  GET /prefetch/<ih>/<fi> start downloading a file in the background (the next track)
  GET /warm/<ih>          join the swarm and fetch metadata only (top search results, before a play)
  GET /head/<ih>/<fi>     fetch the first piece of a file (the row under the cursor)
"""
import argparse, json, os, sys, threading, time, urllib.parse
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
import warnings
import libtorrent as lt
warnings.filterwarnings("ignore", category=DeprecationWarning)

TRACKERS = ["udp://tracker.opentrackr.org:1337/announce", "udp://open.stealth.si:80/announce",
            "udp://tracker.torrent.eu.org:451/announce", "udp://exodus.desync.com:6969/announce",
            "udp://open.demonii.com:1337/announce", "udp://explodie.org:6969/announce"]
AHEAD = 6 << 20      # bytes after the read position that get piece deadlines
CHUNK = 256 << 10    # bytes written per socket send
SETTLE = 0.3         # s after a block is received before it is read from disk

p = argparse.ArgumentParser()
p.add_argument("--port", type=int, default=0)
p.add_argument("--dir", default=os.path.expanduser("~/.cache/bdx/music"))
p.add_argument("--listen", default="0.0.0.0:6891", help="BitTorrent listen interface")
a = p.parse_args()
os.makedirs(a.dir, exist_ok=True)

ses = lt.session({
    "listen_interfaces": a.listen, "enable_dht": True, "enable_lsd": True, "enable_upnp": True, "enable_natpmp": True,
    "alert_mask": lt.alert_category.status | lt.alert_category.piece_progress | lt.alert_category.block_progress | lt.alert_category.storage | lt.alert_category.error,
    "connections_limit": 400, "request_timeout": 6, "piece_timeout": 6, "peer_connect_timeout": 7,
    # every added torrent is active at once (libtorrent queues all but 3 downloads by default: warm-ups would stall a play)
    "active_downloads": -1, "active_seeds": -1, "active_limit": -1, "active_dht_limit": -1, "active_tracker_limit": -1,
    "active_lsd_limit": -1,
    "user_agent": "bdx-music/0.1", "dht_bootstrap_nodes":
        "router.bittorrent.com:6881,router.utorrent.com:6881,dht.transmissionbt.com:6881,dht.libtorrent.org:25401",
})
cv = threading.Condition()
pieces = {}     # (ih, piece) -> bytes from read_piece
handles = {}    # ih -> torrent_handle
wanted = {}     # ih -> set of file indexes with non-zero priority
heads = {}      # ih -> set of file indexes whose first and last pieces are wanted (warm-up before a play)

def alerts():
    while True:
        ses.wait_for_alert(500)
        for al in ses.pop_alerts():
            if isinstance(al, lt.read_piece_alert):
                with cv:
                    pieces[(str(al.handle.info_hash()), al.piece)] = bytes(al.buffer) if not al.error.value() else b""
                    cv.notify_all()
            elif isinstance(al, lt.metadata_received_alert):
                ih = str(al.handle.info_hash())
                n = al.handle.torrent_file().num_files()
                al.handle.prioritize_files([7 if i in wanted.get(ih, ()) else 0 for i in range(n)])
                for fi in heads.get(ih, ()):
                    want_head(al.handle, fi)
                with cv:
                    cv.notify_all()
            elif isinstance(al, (lt.piece_finished_alert, lt.block_finished_alert, lt.torrent_finished_alert, lt.torrent_checked_alert)):
                with cv:
                    cv.notify_all()
threading.Thread(target=alerts, daemon=True).start()

def handle(ih):
    with cv:
        h = handles.get(ih)
        if h is None:
            atp = lt.parse_magnet_uri(f"magnet:?xt=urn:btih:{ih}" + "".join(f"&tr={urllib.parse.quote(t, safe='')}" for t in TRACKERS))
            atp.save_path = a.dir
            atp.file_priorities = [0] * 10000  # nothing until a file is asked for (extra entries are ignored)
            atp.flags |= lt.torrent_flags.sequential_download
            h = handles[ih] = ses.add_torrent(atp)
            wanted[ih] = set(); heads[ih] = set()
        return h

def head_pieces(ti, fi):
    fs = ti.files(); plen = ti.piece_length()
    return fs.file_offset(fi) // plen, (fs.file_offset(fi) + fs.file_size(fi) - 1) // plen

def want_head(h, fi):
    """Only the first and last pieces of a file (the file itself stays at priority 0)."""
    ti = h.torrent_file()
    for pc in sorted(set(head_pieces(ti, fi))):
        if not h.have_piece(pc):
            if h.piece_priority(pc) < 7:
                h.piece_priority(pc, 7)
            h.set_piece_deadline(pc, 2000)

def meta(h, timeout):
    end = time.time() + timeout
    with cv:
        while not h.status().has_metadata:
            if not cv.wait(min(1, max(0, end - time.time()))) and time.time() >= end:
                return None
    return h.torrent_file()

def want(ih, h, fi, prio=7):
    wanted[ih].add(fi)
    ti = h.torrent_file()
    if ti is not None:
        h.file_priority(fi, prio)
    if h.status().flags & lt.torrent_flags.paused:
        h.resume()

def read_piece(ih, h, pc, deadline_s=120):
    """Bytes of one piece, waiting for it to download."""
    key = (ih, pc); end = time.time() + deadline_s
    with cv:
        while not h.have_piece(pc):
            if time.time() > end:
                raise TimeoutError(f"piece {pc}")
            cv.wait(0.5)
        if key not in pieces:
            h.read_piece(pc)
            while key not in pieces:
                if time.time() > end:
                    raise TimeoutError(f"read {pc}")
                cv.wait(0.5)
        b = pieces[key]
        if len(pieces) > 64:  # small cache: the last pieces read
            for k in list(pieces)[:32]:
                pieces.pop(k, None)
    return b

def stat(ih, fi):
    h = handles.get(ih)
    if h is None:
        return {"meta": False}
    s = h.status(); ti = h.torrent_file()
    out = {"meta": ti is not None, "peers": s.num_peers, "seeds": s.num_seeds, "rate": s.download_rate,
           "known": s.list_peers, "known_seeds": s.list_seeds, "complete": max(0, s.num_complete)}
    out["live"] = bool(s.num_peers or s.list_seeds or out["complete"])  # seeds seen recently (a warm swarm drops idle seeds)
    if ti is not None and fi is not None and fi < ti.num_files():
        first, last = head_pieces(ti, fi)
        out["head"] = h.have_piece(first) and h.have_piece(last)
        fs = ti.files(); out.update(plen=ti.piece_length(), size=fs.file_size(fi), name=fs.file_name(fi),
                                    have=h.file_progress(flags=lt.torrent_handle.piece_granularity)[fi])
    return out

CT = {"mp3": "audio/mpeg", "flac": "audio/flac", "ogg": "audio/ogg", "opus": "audio/ogg", "m4a": "audio/mp4",
      "wav": "audio/wav", "aac": "audio/aac"}

class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *x):
        pass
    def js(self, obj, code=200):
        b = json.dumps(obj).encode()
        self.send_response(code); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b)
    def do_GET(self):
        parts = urllib.parse.urlsplit(self.path).path.strip("/").split("/")
        try:
            if parts[0] == "status":
                return self.js(stat(parts[1].lower(), int(parts[2]) if len(parts) > 2 else None))
            ih = parts[1].lower(); h = handle(ih)
            if parts[0] == "files":
                ti = meta(h, 60)
                if ti is None:
                    return self.js({"error": "no metadata"}, 504)
                fs = ti.files()
                return self.js([[fs.file_path(i), fs.file_size(i)] for i in range(fs.num_files())])
            if parts[0] == "warm":
                return self.js({"ok": True})
            fi = int(parts[2])
            if parts[0] == "head":  # first and last pieces of a file: a play starts at once, and it shows the swarm is alive
                heads[ih].add(fi)
                if h.torrent_file() is not None:
                    want_head(h, fi)
                return self.js({"ok": True})
            if parts[0] == "prefetch":
                wanted[ih].add(fi)
                if h.torrent_file() is not None:
                    want(ih, h, fi, 4)
                return self.js({"ok": True})
            if parts[0] == "stream":
                return self.stream(ih, h, fi)
            self.js({"error": "not found"}, 404)
        except (BrokenPipeError, ConnectionResetError):
            pass

    def stream(self, ih, h, fi):
        want(ih, h, fi)
        ti = meta(h, 90)
        if ti is None:
            return self.js({"error": "no metadata"}, 504)
        want(ih, h, fi)
        fs = ti.files(); size = fs.file_size(fi); base = fs.file_offset(fi); plen = ti.piece_length()
        start, end = 0, size - 1
        rg = self.headers.get("Range")
        if rg and rg.startswith("bytes="):
            s, _, e = rg[6:].split(",")[0].partition("-")
            if s:
                start = int(s); end = int(e) if e else size - 1
            else:
                start = max(0, size - int(e))
        if start >= size:
            self.send_response(416); self.send_header("Content-Range", f"bytes */{size}")
            self.send_header("Content-Length", "0"); self.end_headers(); return
        end = min(end, size - 1)
        self.send_response(206 if rg else 200)
        self.send_header("Content-Type", CT.get(fs.file_name(fi).rsplit(".", 1)[-1].lower(), "application/octet-stream"))
        self.send_header("Accept-Ranges", "bytes"); self.send_header("Content-Length", str(end - start + 1))
        if rg:
            self.send_header("Content-Range", f"bytes {start}-{end}/{size}")
        self.end_headers()
        pos = start
        last_pc = (base + size - 1) // plen
        if start == 0 and not h.have_piece(last_pc):  # the demuxer reads the end of the file right after the start
            h.set_piece_deadline(last_pc, 1500)
        path = os.path.join(a.dir, fs.file_path(fi)); f = None; t_wait = time.time()
        try:
            while pos <= end:
                pc = (base + pos) // plen; poff = base + pos - pc * plen
                ahead = max(2, AHEAD // plen)
                for i, q in enumerate(range(pc, min(last_pc, pc + ahead) + 1)):
                    if not h.have_piece(q):
                        h.set_piece_deadline(q, 400 + 300 * i)
                n = ready(h, pc, poff, plen) - poff  # bytes at pos already on disk (whole piece or finished blocks)
                if f is None and n > 0 and os.path.exists(path):
                    f = open(path, "rb")
                if n <= 0 or f is None:
                    if time.time() - t_wait > 180:
                        raise TimeoutError(f"no data at {pos}")
                    with cv:
                        cv.wait(0.25)
                    continue
                f.seek(pos); data = f.read(min(n, end - pos + 1, CHUNK))
                if not data:
                    with cv:
                        cv.wait(0.25)
                    continue
                self.wfile.write(data); pos += len(data); t_wait = time.time()
        finally:
            if f:
                f.close()
            h.clear_piece_deadlines()  # a seek opens a new request; its pieces go first

seen = {}  # (piece, block) -> when it was first seen received

def ready(h, pc, poff, plen):
    """End offset (in the piece) of the data available from poff: the piece end if the piece is done, else the
    end of the run of received blocks that starts at poff's block. libtorrent 2 keeps a received block in state 2
    ("writing") until the whole piece is hashed, so a block counts once it has been received for SETTLE s
    (its write to disk is done by then); unhashed data is fine for audio."""
    if h.have_piece(pc):
        return plen
    now = time.time()
    for dp in h.get_download_queue():
        if dp["piece_index"] == pc:
            bs = 16 << 10; b = poff // bs; blocks = dp["blocks"]
            while b < len(blocks) and blocks[b]["state"] >= 2:
                t = seen.setdefault((pc, b), now)
                if now - t < SETTLE:
                    break
                b += 1
            if len(seen) > 100000:
                seen.clear()
            return min(plen, b * bs)
    return 0

srv = ThreadingHTTPServer(("127.0.0.1", a.port), H); srv.daemon_threads = True
threading.Thread(target=srv.serve_forever, daemon=True).start()
print(f"port {srv.server_address[1]}", flush=True)
try:
    sys.stdin.read()  # parent gone -> stdin closes -> exit
except KeyboardInterrupt:
    pass
