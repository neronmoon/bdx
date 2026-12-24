"""Search over the bdx inverted index through any 'remote' that serves byte ranges in rounds.

remote.round(reqs) takes [(file, offset, length), ...] issued in parallel and returns the bytes.
"""
import bisect, json, os, re, struct

TOK = re.compile(r"[^\W_]+")

def tokens(name):
    return list(dict.fromkeys(w for w in TOK.findall(name.lower()) if len(w) >= 3 and not w.isdigit()))

def _varint(b, i):
    n = s = 0
    while True:
        x = b[i]; i += 1; n |= (x & 0x7F) << s; s += 7
        if not x & 0x80:
            return n, i

def unvarints(b, prev):
    out, n, shift = [], 0, 0
    for x in b:
        n |= (x & 0x7F) << shift
        if x & 0x80:
            shift += 7
        else:
            prev = prev + n + 1; out.append(prev); n = 0; shift = 0
    return out, prev

class Index:
    def __init__(self, root_path):
        r = json.load(open(root_path))
        self.ndocs, self.DP = r["ndocs"], r["doc_page"]
        self.PO, self.FT, self.BO = r["page_offs"], r["first_terms"], r["block_offs"]

    def read_docs(self, rem, ids):
        pages = sorted({d // self.DP for d in ids})
        bufs = rem.round([("docs.dat", self.PO[p], self.PO[p + 1] - self.PO[p]) for p in pages])
        out = {}
        for pg, b in zip(pages, bufs):
            i, d = 0, pg * self.DP
            while i < len(b):
                ih = b[i:i + 20].hex(); size, seeders, ln = struct.unpack_from("<QIH", b, i + 20)
                out[d] = (ih, b[i + 34:i + 34 + ln].decode("utf-8", "replace"), size, seeders)
                i += 34 + ln; d += 1
        return out

    def lookup_terms(self, rem, ts):
        blocks = sorted({b for b in (bisect.bisect_right(self.FT, t) - 1 for t in ts) if b >= 0})
        bufs = rem.round([("terms.dat", self.BO[b], self.BO[b + 1] - self.BO[b]) for b in blocks])
        found = {}
        for b in bufs:
            i = 0
            while i < len(b):
                ln, i = _varint(b, i); term = b[i:i + ln].decode("utf-8"); i += ln
                df, i = _varint(b, i); off, i = _varint(b, i); pl, i = _varint(b, i)
                if term in ts:
                    found[term] = (df, off, pl)
        return found

    def search(self, rem, q, k=20, chunk=65536):
        ts = list(dict.fromkeys(q))
        info = self.lookup_terms(rem, set(ts))
        if len(info) < len(ts):
            return []
        st = {t: dict(off=info[t][1], end=info[t][1] + info[t][2], prev=-1, ids=[], done=False, carry=b"") for t in ts}
        while True:
            reqs = [(t, s) for t, s in st.items() if not s["done"]]
            bufs = rem.round([("post.dat", s["off"], min(chunk, s["end"] - s["off"])) for _, s in reqs])
            for (t, s), b in zip(reqs, bufs):
                s["off"] += len(b); data = s["carry"] + b; cut = len(data)
                while cut > 0 and data[cut - 1] & 0x80:
                    cut -= 1
                ids, s["prev"] = unvarints(data[:cut], s["prev"]); s["carry"] = data[cut:]
                s["ids"].extend(ids); s["done"] = s["off"] >= s["end"]
            horizon = min((s["ids"][-1] if s["ids"] else -1) if not s["done"] else float("inf") for s in st.values())
            common = sorted(set.intersection(*[set(s["ids"]) for s in st.values()]))
            settled = [d for d in common if d <= horizon]
            if len(settled) >= k or all(s["done"] for s in st.values()):
                return (settled if len(settled) >= k else common)[:k]

class FileRemote:
    """Local files; counts rounds and bytes (used for the simulated-network model)."""
    def __init__(self, d):
        self.f = {n: open(os.path.join(d, n), "rb") for n in ("docs.dat", "post.dat", "terms.dat")}
        self.bytes = 0; self.rounds = 0
    def round(self, reqs):
        self.rounds += 1; out = []
        for name, off, ln in reqs:
            f = self.f[name]; f.seek(off); b = f.read(ln); self.bytes += len(b); out.append(b)
        return out

def make_queries(idx, rem, n, seed):
    import random
    rnd = random.Random(seed); qs = []
    while len(qs) < n:
        d = rnd.randrange(idx.ndocs)
        doc = idx.read_docs(rem, [d])[d]
        toks = tokens(doc[1])
        if len(toks) >= 2:
            qs.append((doc[0], rnd.sample(toks, 2)))
    return qs
