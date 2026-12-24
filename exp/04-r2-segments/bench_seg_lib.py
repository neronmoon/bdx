"""Shared helpers: open a local index, pick queries from it."""
import json, os, random
from seglib import Segment, query_tokens, parse_docs

class LocalRemote:
    def __init__(self, d):
        self.d = d; self.f = {}; self.rounds = 0; self.bytes = 0; self.reqs = 0
    def round(self, reqs):
        self.rounds += 1; out = []
        for sid, off, ln in reqs:
            f = self.f.get(sid) or self.f.setdefault(sid, open(os.path.join(self.d, sid + ".bin"), "rb"))
            f.seek(off); b = f.read(ln); out.append(b); self.bytes += len(b); self.reqs += 1
        return out

def load_local(d):
    man = json.load(open(os.path.join(d, "manifest.json")))
    segs = [Segment(s["id"], json.load(open(os.path.join(d, s["root"])))) for s in man["segments"]]
    zdict = open(os.path.join(d, man["zdict"]), "rb").read() if man.get("zdict") else None
    return segs, zdict, LocalRemote(d)

def pick_queries(segs, zdict, loc, n, seed=1):
    rnd = random.Random(seed); qs = []
    weights = [s.r["ndocs"] for s in segs]
    while len(qs) < n:
        s = rnd.choices(segs, weights)[0]; d = rnd.randrange(s.r["ndocs"])
        dp = s.r["doc_page"]; po = s.r["page_offs"]; pg = d // dp
        b = loc.round([(s.id, s.D + po[pg], po[pg + 1] - po[pg])])[0]
        _, size, fname, _, _ = list(parse_docs(s, b, zdict))[d - pg * dp]
        toks = query_tokens(fname)
        if len(toks) >= 2:
            qs.append(((fname, size), rnd.sample(toks, 2)))
    return qs
