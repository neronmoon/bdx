"""Search the segmented index from a local dir (latency model) or over HTTP Range (real network).

  --base data/seg/test-260k                local files, latency = waves * RTT + bytes / bw
  --base https://<bucket host>/test-260k   real ranged GETs, all reads of a wave in parallel

Queries: two tokens from the name of a random file group; hit = that group is in the top 20.
Roots of all segments are fetched once at start (the client caches them) and timed separately.
"""
import argparse, http.client, json, os, random, sys, threading, time, urllib.parse
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from seglib import Segment, search, query_tokens, rvarint, parse_docs

p = argparse.ArgumentParser()
p.add_argument("--base", required=True)
p.add_argument("--n", type=int, default=50)
p.add_argument("--seed", type=int, default=1)
p.add_argument("--rtt", type=float, default=0.3, help="latency model for local mode")
p.add_argument("--bw", type=float, default=5e6)
p.add_argument("--local", default=None, help="local copy of the index, used to pick queries")
p.add_argument("--pace", type=float, default=0.0, help="pause between queries (s); use 1 for r2.dev")
p.add_argument("-v", action="store_true")
a = p.parse_args()

class LocalRemote:
    def __init__(self, d):
        self.d = d; self.f = {}; self.rounds = 0; self.bytes = 0; self.reqs = 0
    def get(self, name):
        with open(os.path.join(self.d, name), "rb") as f:
            return f.read()
    def round(self, reqs):
        self.rounds += 1; out = []
        for sid, off, ln in reqs:
            f = self.f.get(sid) or self.f.setdefault(sid, open(os.path.join(self.d, sid + ".bin"), "rb"))
            f.seek(off); b = f.read(ln); out.append(b); self.bytes += len(b); self.reqs += 1
        return out

class HttpRemote:
    def __init__(self, base, workers=32):
        u = urllib.parse.urlsplit(base)
        self.host, self.path, self.https = u.netloc, u.path.rstrip("/"), u.scheme == "https"
        self.tl = threading.local(); self.pool = ThreadPoolExecutor(workers)
        self.rounds = 0; self.bytes = 0; self.reqs = 0; self.throttled = 0
    def conn(self):
        c = getattr(self.tl, "c", None)
        if c is None:
            c = self.tl.c = (http.client.HTTPSConnection if self.https else http.client.HTTPConnection)(self.host, timeout=30)
        return c
    def _get(self, name, rng=None):
        for attempt in range(6):
            try:
                c = self.conn()
                c.request("GET", f"{self.path}/{name}", headers={"Range": f"bytes={rng[0]}-{rng[0] + rng[1] - 1}"} if rng else {})
                r = c.getresponse(); b = r.read()
                if r.status == 429 and attempt < 5:
                    self.throttled += 1; time.sleep(0.5 * 2 ** attempt); continue
                if r.status not in (200, 206):
                    raise IOError(f"{name}: HTTP {r.status}")
                if rng and r.status == 200:
                    b = b[rng[0]:rng[0] + rng[1]]
                return b
            except (http.client.HTTPException, OSError):
                self.tl.c = None
                if attempt == 5:
                    raise
    def get(self, name):
        return self._get(name)
    def round(self, reqs):
        self.rounds += 1
        out = list(self.pool.map(lambda r: self._get(r[0] + ".bin", (r[1], r[2])) if r[2] > 0 else b"", reqs))
        self.bytes += sum(map(len, out)); self.reqs += len(reqs)
        return out

http_mode = a.base.startswith("http")
mk = (lambda: HttpRemote(a.base)) if http_mode else (lambda: LocalRemote(a.base))
rem = mk()
t0 = time.time()
man = json.loads(rem.get("manifest.json"))
roots = list(rem.pool.map(lambda s: json.loads(rem.get(s["root"])), man["segments"])) if http_mode else [json.loads(rem.get(s["root"])) for s in man["segments"]]
segs = [Segment(s["id"], r) for s, r in zip(man["segments"], roots)]
zdict = rem.get(man["zdict"]) if man.get("zdict") else None
t_roots = time.time() - t0
root_kb = sum(s["root_bytes"] for s in man["segments"]) / 1e3

# queries from a local copy (doc pages read directly)
loc = LocalRemote(a.local or a.base)
rnd = random.Random(a.seed); qs = []
weights = [s.r["ndocs"] for s in segs]
while len(qs) < a.n:
    s = rnd.choices(segs, weights)[0]; d = rnd.randrange(s.r["ndocs"])
    dp = s.r["doc_page"]; po = s.r["page_offs"]; pg = d // dp
    b = loc.round([(s.id, s.D + po[pg], po[pg + 1] - po[pg])])[0]
    _, size, fname, _, _ = list(parse_docs(s, b, zdict))[d - pg * dp]
    toks = query_tokens(fname)
    if len(toks) >= 2:
        qs.append(((fname, size), rnd.sample(toks, 2)))

rows = []
for target, q in qs:
    r = mk() if not http_mode else rem
    r0, b0, q0 = r.rounds, r.bytes, r.reqs
    t1 = time.time()
    hits = search(segs, r, q, zdict=zdict)
    dt = time.time() - t1
    waves, kb, nreq = r.rounds - r0, (r.bytes - b0) / 1e3, r.reqs - q0
    t = dt if http_mode else waves * a.rtt + (r.bytes - b0) / a.bw
    hit = any((h["name"], h["size"]) == target for h in hits)
    rows.append(dict(t=t, waves=waves, kb=kb, reqs=nreq, hit=hit))
    if http_mode and a.pace:
        time.sleep(a.pace)  # r2.dev rate-limits bursts; custom domains do not need this
    if a.v:
        top = hits[0]["name"][:50] if hits else "-"
        print(f"{' '.join(q)[:28]:28} {t:5.2f}s waves={waves} reqs={nreq:3} {kb:6.0f}KB hit={int(hit)} top={top}", flush=True)

def pct(xs, q):
    xs = sorted(xs); return xs[min(len(xs) - 1, int(q * len(xs)))]
T = [r["t"] for r in rows]
mode = "http" if http_mode else f"model rtt={a.rtt*1000:.0f}ms bw={a.bw/1e6:.0f}MB/s"
ok = pct(T, .95) <= 3
print(f"{mode} fmt={man.get('fmt', 1)} segs={len(segs)} roots={root_kb:.0f}KB in {t_roots:.2f}s  n={len(rows)}  p50={pct(T,.5):.2f}s p95={pct(T,.95):.2f}s max={max(T):.2f}s  "
      f"waves p50={pct([r['waves'] for r in rows],.5)} p95={pct([r['waves'] for r in rows],.95)}  reqs p50={pct([r['reqs'] for r in rows],.5)}  "
      f"KB p50={pct([r['kb'] for r in rows],.5):.0f}  429s={getattr(rem, 'throttled', 0)}  recall20={sum(r['hit'] for r in rows)/len(rows):.2f}  {'PASS' if ok else 'FAIL'}")
