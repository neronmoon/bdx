"""Benchmark the custom inverted index with a simulated remote reader.

A query runs in rounds; reads inside one round are independent (sent in parallel).
Latency estimate = rounds x RTT + bytes / bandwidth. root.json is assumed cached.
Posting lists are read in chunks from the start (most popular docs first) until 20 results
are found or the lists end.
"""
import argparse, bisect, json, os, random, re, struct

TOK = re.compile(r"[^\W_]+")

def unvarints(b, start_prev=-1):
    out, n, shift, prev = [], 0, 0, start_prev
    for x in b:
        n |= (x & 0x7F) << shift
        if x & 0x80:
            shift += 7
        else:
            prev = prev + n + 1; out.append(prev); n = 0; shift = 0
    return out, prev, (shift != 0 or n != 0)

class Remote:
    def __init__(self, d):
        self.f = {n: open(os.path.join(d, n), "rb") for n in ("docs.dat", "post.dat", "terms.dat")}
        self.bytes = 0; self.rounds = 0
    def round(self, reqs):
        self.rounds += 1; out = []
        for name, off, ln in reqs:
            f = self.f[name]; f.seek(off); b = f.read(ln); self.bytes += len(b); out.append(b)
        return out

def pct(xs, q):
    xs = sorted(xs); return xs[min(len(xs) - 1, int(q * len(xs)))]

p = argparse.ArgumentParser()
p.add_argument("--idx", required=True)
p.add_argument("--n", type=int, default=300)
p.add_argument("--seed", type=int, default=1)
p.add_argument("--chunk", type=int, default=16384)
p.add_argument("--rtt", type=float, default=0.3)
p.add_argument("--bw", type=float, default=5e6, help="bytes/s")
p.add_argument("--label", default="")
a = p.parse_args()

root = json.load(open(os.path.join(a.idx, "root.json")))
root_kb = os.path.getsize(os.path.join(a.idx, "root.json")) / 1024
FT, BO, PO, DP = root["first_terms"], root["block_offs"], root["page_offs"], root["doc_page"]

def read_docs(rem, ids):
    pages = sorted({d // DP for d in ids})
    bufs = rem.round([("docs.dat", PO[pg], PO[pg + 1] - PO[pg]) for pg in pages])
    out = {}
    for pg, b in zip(pages, bufs):
        i, d = 0, pg * DP
        while i < len(b):
            ih = b[i:i + 20].hex(); size, seeders, ln = struct.unpack_from("<QIH", b, i + 20)
            name = b[i + 34:i + 34 + ln].decode("utf-8", "replace"); i += 34 + ln
            out[d] = (ih, name, size, seeders); d += 1
    return out

def lookup_terms(rem, ts):
    blocks = sorted({bisect.bisect_right(FT, t) - 1 for t in ts})
    blocks = [b for b in blocks if b >= 0]
    bufs = rem.round([("terms.dat", BO[b], BO[b + 1] - BO[b]) for b in blocks])
    found = {}
    for b in bufs:
        i = 0
        while i < len(b):
            vals = []
            for _ in range(1):
                n = s = 0
                while True:
                    x = b[i]; i += 1; n |= (x & 0x7F) << s; s += 7
                    if not x & 0x80: break
                ln = n
            term = b[i:i + ln].decode("utf-8"); i += ln
            for _ in range(3):
                n = s = 0
                while True:
                    x = b[i]; i += 1; n |= (x & 0x7F) << s; s += 7
                    if not x & 0x80: break
                vals.append(n)
            if term in ts: found[term] = vals
    return found

def search(rem, q, k=20):
    ts = list(dict.fromkeys(q))
    info = lookup_terms(rem, set(ts))
    if len(info) < len(ts): return []
    state = {t: dict(off=info[t][1], end=info[t][1] + info[t][2], prev=-1, ids=[], done=False, carry=b"") for t in ts}
    while True:
        reqs = [(t, s) for t, s in state.items() if not s["done"]]
        bufs = rem.round([("post.dat", s["off"], min(a.chunk, s["end"] - s["off"])) for _, s in reqs])
        for (t, s), b in zip(reqs, bufs):
            s["off"] += len(b); data = s["carry"] + b
            # keep incomplete trailing varint for next chunk
            cut = len(data)
            while cut > 0 and data[cut - 1] & 0x80: cut -= 1
            ids, s["prev"], _ = unvarints(data[:cut], s["prev"]); s["carry"] = data[cut:]
            s["ids"].extend(ids); s["done"] = s["off"] >= s["end"]
        # docs below min(last seen id) across lists are fully known for all lists
        horizon = min((s["ids"][-1] if s["ids"] else -1) if not s["done"] else float("inf") for s in state.values())
        sets = [set(s["ids"]) for s in state.values()]
        common = sorted(set.intersection(*sets))
        settled = [d for d in common if d <= horizon]
        if len(settled) >= k or all(s["done"] for s in state.values()):
            return (settled if len(settled) >= k else common)[:k]

rnd = random.Random(a.seed)
ndocs = root["ndocs"]
rem0 = Remote(a.idx)
queries = []
while len(queries) < a.n:
    d = rnd.randrange(ndocs)
    doc = read_docs(rem0, [d])[d]
    toks = [w for w in TOK.findall(doc[1].lower()) if len(w) >= 3 and not w.isdigit()]
    toks = list(dict.fromkeys(toks))
    if len(toks) < 2: continue
    queries.append((doc[0], rnd.sample(toks, 2)))

res = []
for ih, q in queries:
    rem = Remote(a.idx)
    ids = search(rem, q)
    docs = read_docs(rem, ids) if ids else {}
    res.append(dict(rounds=rem.rounds, kb=rem.bytes / 1024, hit=any(v[0] == ih for v in docs.values())))

rs = [r["rounds"] for r in res]; kb = [r["kb"] for r in res]
lat = [r["rounds"] * a.rtt + r["kb"] * 1024 / a.bw for r in res]
ok = pct(rs, .5) <= 10 and pct(lat, .95) <= 3
print(f"{a.label:<14} chunk={a.chunk//1024:>3}K rounds p50={pct(rs,.5)} p95={pct(rs,.95)} max={max(rs)}  "
      f"KB p50={pct(kb,.5):.0f} p95={pct(kb,.95):.0f}  est p50={pct(lat,.5):.2f}s p95={pct(lat,.95):.2f}s  "
      f"recall20={sum(r['hit'] for r in res)/len(res):.3f}  root={root_kb:.0f}KB  {'PASS' if ok else 'FAIL'}")
