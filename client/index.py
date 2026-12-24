"""Live bdx index: every segment listed in <base>/manifest.json, searched at once (shared by bdx and bdx-music)."""
import json, os, sys, time, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from client import Client, HttpRemote

BASE = "https://bdx.balc.one/live"
TRACKERS = ["udp://tracker.opentrackr.org:1337/announce", "udp://open.stealth.si:80/announce",
            "udp://tracker.torrent.eu.org:451/announce", "udp://exodus.desync.com:6969/announce"]

def human(n):
    for u in ("Б", "КБ", "МБ", "ГБ", "ТБ"):
        if n < 1024 or u == "ТБ":
            return f"{n:.0f} {u}" if u == "Б" else f"{n:.1f} {u}"
        n /= 1024

def ago(t):
    s = max(0, int(time.time() - t))
    return f"{s // 60} мин назад" if s < 3600 else f"{s // 3600} ч назад" if s < 86400 else f"{s // 86400} дн назад"

def fetch_json(url):
    for i in range(4):
        try:
            rq = urllib.request.Request(f"{url}?{int(time.time())}", headers={"User-Agent": "bdx-client"})
            return json.load(urllib.request.urlopen(rq, timeout=30))
        except OSError:
            if i == 3:
                raise
            time.sleep(1)

class Index:
    """All segments of the live index; a search runs on every segment at once and merges the results."""
    def __init__(self, base=BASE):
        self.base = base; self.mf = fetch_json(f"{base}/manifest.json"); segs = self.mf["segments"]
        self.pool = ThreadPoolExecutor(max(1, len(segs)))
        self.rems = [HttpRemote(f"{base}/{s['id']}", threads=12) for s in segs]
        self.cls = list(self.pool.map(Client, self.rems))

    def search(self, q, k):
        prefix = q.endswith("*"); q = q.rstrip("*").strip()
        before = [(r.rounds, r.reqs, r.bytes) for r in self.rems]; t = time.time()
        outs = list(self.pool.map(lambda c: c.search(q, prefix=prefix, k=k), self.cls))
        stat = {"ms": (time.time() - t) * 1000, "rounds": max((r.rounds - b[0] for r, b in zip(self.rems, before)), default=0),
                "reqs": sum(r.reqs - b[1] for r, b in zip(self.rems, before)), "kb": sum(r.bytes - b[2] for r, b in zip(self.rems, before)) / 1024}
        best = {}
        for si, (res, _) in enumerate(outs):
            for r in res:
                key = (r[3], r[1]); rank = (r[5], -r[0])
                if key not in best or rank < best[key][0]:
                    best[key] = (rank, si, r)
        res = [(si, r) for _, si, r in sorted(best.values(), key=lambda x: x[0])[:k]]
        # infohashes of every torrent that holds each result (one extra parallel read, not part of the search)
        need = sorted({(si, tid) for si, r in res for tid, _ in r[2]})
        def read(si):
            ts = [t for s, t in need if s == si]
            return si, dict(zip(ts, self.rems[si].round([(self.cls[si].root["tors"], t * 20, 20) for t in ts])))
        hs = {}
        for si, d in self.pool.map(read, sorted({s for s, _ in need})):
            for t, h in d.items():
                hs[(si, t)] = h.hex()
        out = [{"name": r[3], "size": r[1], "peers": r[0], "torrent": r[4], "fuzzy": r[5] != 0,
                "torrents": [(hs[(si, tid)], fi) for tid, fi in r[2]]} for si, r in res]
        return out, stat

def magnet(r):
    ih, fi = r["torrents"][0]
    return (f"magnet:?xt=urn:btih:{ih}&dn={urllib.parse.quote(r['torrent'])}&so={fi}"
            + "".join(f"&tr={urllib.parse.quote(t, safe='')}" for t in TRACKERS))

