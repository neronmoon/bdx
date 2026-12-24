"""Segmented bdx index: build one immutable segment from torrent metadata, search many segments.

A segment is two objects:
  <id>.root.json  small, cached by the client: section offsets, first term of every term block,
                  offsets of doc pages
  <id>.bin        terms | post | docs, read with ranged reads in waves

Documents are file groups: same file name (case-folded) and same size = same file. A group keeps
its torrents (infohash + file index), a score (sum of seeders) and docids are assigned by score,
so posting lists start with the most popular files.
"""
import bisect, json, re, struct, zlib
from collections import Counter, defaultdict
from array import array

TOK = re.compile(r"[^\W_]+")
DOC_PAGE = 64
TERM_BLOCK = 64
MAX_TORRENTS_PER_DOC = 8

def toks(s):
    return {w for w in TOK.findall(s.lower()) if len(w) >= 2}

def query_tokens(s):
    return list(dict.fromkeys(w for w in TOK.findall(s.lower()) if len(w) >= 3 and not w.isdigit()))

def varint(n, out):
    while n >= 0x80:
        out.append((n & 0x7F) | 0x80); n >>= 7
    out.append(n)

def rvarint(b, i):
    n = s = 0
    while True:
        x = b[i]; i += 1; n |= (x & 0x7F) << s; s += 7
        if not x & 0x80:
            return n, i

# ---------------- build ----------------

def build_zdict(torrents, size=32768):
    """Shared zlib dictionary for doc pages: the most useful substrings of file names."""
    c = Counter()
    for t in torrents:
        for path, _ in t["files"]:
            fname = path.rsplit("/", 1)[-1]
            for w in re.findall(r"[^ .\-_\[\]()]+[ .\-_\[\]()]?", fname):
                c[w] += 1
    words = [w for w, n in sorted(c.items(), key=lambda x: x[1] * len(x[0])) if n > 2]
    out = bytearray()
    for w in reversed(words):  # zlib favours the end of the dictionary, so most useful last
        b = w.encode("utf-8", "replace")
        if len(out) + len(b) > size:
            break
        out[:0] = b
    return bytes(out)

def build_segment(torrents, out_prefix, min_size=256 << 10, fmt=1, zdict=None):
    """torrents: iterable of dicts {ih, name, seeders, files}.
    fmt 1: doc records carry every infohash (20 B each) and the torrent name.
    fmt 2: torrents go to a table (tid), docs keep the first infohash + tids of the rest,
           doc pages and torrent pages are zlib-compressed with a shared dictionary."""
    groups = {}
    tors = []  # fmt 2: tid -> (ih, seeders, name)
    for t in torrents:
        ih = bytes.fromhex(t["ih"]); sd = int(t.get("seeders") or 0)
        tid = len(tors); tors.append((ih, sd, t["name"]))
        for fi, (path, size) in enumerate(t["files"]):
            if size < min_size:
                continue
            fname = path.rsplit("/", 1)[-1]
            key = (fname.lower(), size)
            g = groups.get(key)
            if g is None:
                g = groups[key] = [fname, size, 0, [], t["name"]]
            g[2] += sd + 1
            if len(g[3]) < MAX_TORRENTS_PER_DOC:
                g[3].append((ih, fi, tid))
    order = sorted(groups.values(), key=lambda g: -g[2])
    groups = None
    post = defaultdict(lambda: array("I"))
    docs = bytearray(); page_offs = [0]; page = bytearray()
    def flush():
        nonlocal page
        if fmt == 2:
            co = zlib.compressobj(9, zdict=zdict) if zdict else zlib.compressobj(9)
            docs.extend(co.compress(bytes(page)) + co.flush())
        else:
            docs.extend(page)
        page_offs.append(len(docs)); page = bytearray()
    for d, (fname, size, score, tl, tname) in enumerate(order):
        for w in toks(fname) | toks(tname):
            post[w].append(d)
        rec = bytearray()
        varint(score, rec); varint(size, rec); varint(len(tl), rec)
        nb = fname.encode("utf-8", "replace")[:300]
        if fmt == 2:
            for j, (ih, fi, tid) in enumerate(tl):
                if j == 0:
                    rec += ih
                else:
                    varint(tid, rec)
                varint(fi, rec)
            varint(len(nb), rec); rec += nb
        else:
            for ih, fi, _ in tl:
                rec += ih; varint(fi, rec)
            tb = tname.encode("utf-8", "replace")[:200]
            varint(len(nb), rec); rec += nb; varint(len(tb), rec); rec += tb
        page += rec
        if (d + 1) % DOC_PAGE == 0:
            flush()
    if page:
        flush()
    torsb = bytearray(); tor_offs = [0]
    if fmt == 2:
        for k in range(0, len(tors), DOC_PAGE):
            pg = bytearray()
            for ih, sd, name in tors[k:k + DOC_PAGE]:
                nb = name.encode("utf-8", "replace")[:300]
                pg += ih; varint(sd, pg); varint(len(nb), pg); pg += nb
            co = zlib.compressobj(9, zdict=zdict) if zdict else zlib.compressobj(9)
            torsb += co.compress(bytes(pg)) + co.flush(); tor_offs.append(len(torsb))
    terms = sorted(post)
    postb = bytearray(); termb = bytearray(); first_terms = []; block_offs = [0]
    for k, w in enumerate(terms):
        ids = post[w]; off = len(postb); prev = -1
        for d in ids:
            varint(d - prev - 1, postb); prev = d
        if k % TERM_BLOCK == 0:
            if k:
                block_offs.append(len(termb))
            first_terms.append(w)
        wb = w.encode(); varint(len(wb), termb); termb += wb
        varint(len(ids), termb); varint(off, termb); varint(len(postb) - off, termb)
    block_offs.append(len(termb))
    with open(out_prefix + ".bin", "wb") as f:
        f.write(termb); f.write(postb); f.write(docs); f.write(torsb)
    d0 = len(termb) + len(postb)
    root = {"fmt": fmt, "ndocs": len(order), "doc_page": DOC_PAGE,
            "sec": {"terms": [0, len(termb)], "post": [len(termb), len(postb)], "docs": [d0, len(docs)],
                    "tors": [d0 + len(docs), len(torsb)]},
            "first_terms": first_terms, "block_offs": block_offs, "page_offs": page_offs, "tor_offs": tor_offs}
    with open(out_prefix + ".root.json", "w") as f:
        json.dump(root, f, ensure_ascii=False, separators=(",", ":"))
    return {"ndocs": len(order), "nterms": len(terms), "bin_bytes": len(termb) + len(postb) + len(docs) + len(torsb),
            "terms": len(termb), "post": len(postb), "docs": len(docs), "tors": len(torsb), "ntorrents": len(tors)}

# ---------------- search ----------------

class Segment:
    def __init__(self, sid, root):
        self.id = sid; self.r = root
        self.T, self.P, self.D = (root["sec"][k][0] for k in ("terms", "post", "docs"))

def unvarints(b, prev):
    out, n, shift = [], 0, 0
    for x in b:
        n |= (x & 0x7F) << shift
        if x & 0x80:
            shift += 7
        else:
            prev = prev + n + 1; out.append(prev); n = 0; shift = 0
    return out, prev

def parse_docs(s, b, zdict=None):
    """Yields (score, size, fname, tname_or_None, torrents) for one doc page."""
    if s.r.get("fmt", 1) == 2:
        do = zlib.decompressobj(zdict=zdict) if zdict else zlib.decompressobj()
        b = do.decompress(b) + do.flush()
    i = 0
    while i < len(b):
        score, i = rvarint(b, i); size, i = rvarint(b, i); nt, i = rvarint(b, i); tl = []
        for j in range(nt):
            if s.r.get("fmt", 1) == 2 and j > 0:
                tid, i = rvarint(b, i); ref = ("tid", tid)
            else:
                ref = b[i:i + 20].hex(); i += 20
            fi, i = rvarint(b, i); tl.append((ref, fi))
        ln, i = rvarint(b, i); fname = b[i:i + ln].decode("utf-8", "replace"); i += ln
        tname = None
        if s.r.get("fmt", 1) == 1:
            ln, i = rvarint(b, i); tname = b[i:i + ln].decode("utf-8", "replace"); i += ln
        yield score, size, fname, tname, tl

def search(segs, rem, q, k=20, chunk=65536, zdict=None):
    """Searches all segments together: every wave reads from every segment in parallel."""
    ts = list(dict.fromkeys(q))
    # wave 1: term blocks of every segment
    reqs = []
    for s in segs:
        for b in sorted({bisect.bisect_right(s.r["first_terms"], t) - 1 for t in ts} - {-1}):
            bo = s.r["block_offs"]; reqs.append((s, b, (s.id, s.T + bo[b], bo[b + 1] - bo[b])))
    bufs = rem.round([r[2] for r in reqs]) if reqs else []
    found = defaultdict(dict)
    for (s, _, _), b in zip(reqs, bufs):
        i = 0
        while i < len(b):
            ln, i = rvarint(b, i); term = b[i:i + ln].decode(); i += ln
            df, i = rvarint(b, i); off, i = rvarint(b, i); pl, i = rvarint(b, i)
            if term in ts:
                found[s.id][term] = (off, pl)
    st = {}
    for s in segs:
        if len(found[s.id]) == len(ts):
            st[s.id] = (s, {t: dict(off=found[s.id][t][0], end=sum(found[s.id][t]), prev=-1, ids=[], done=False, carry=b"") for t in ts})
    res = {}
    # waves 2..: posting chunks, all unfinished segments together
    while st:
        reqs = [(sid, t, x) for sid, (s, tt) in st.items() for t, x in tt.items() if not x["done"]]
        bufs = rem.round([(sid, st[sid][0].P + x["off"], min(chunk, x["end"] - x["off"])) for sid, t, x in reqs])
        for (sid, t, x), b in zip(reqs, bufs):
            x["off"] += len(b); data = x["carry"] + b; cut = len(data)
            while cut > 0 and data[cut - 1] & 0x80:
                cut -= 1
            ids, x["prev"] = unvarints(data[:cut], x["prev"]); x["carry"] = data[cut:]
            x["ids"].extend(ids); x["done"] = x["off"] >= x["end"]
        for sid in list(st):
            s, tt = st[sid]
            horizon = min((x["ids"][-1] if x["ids"] else -1) if not x["done"] else float("inf") for x in tt.values())
            common = sorted(set.intersection(*[set(x["ids"]) for x in tt.values()]))
            settled = [d for d in common if d <= horizon]
            if len(settled) >= k or all(x["done"] for x in tt.values()):
                res[sid] = (s, (settled if len(settled) >= k else common)[:k]); del st[sid]
    # last wave: doc pages of every segment
    reqs = []
    for sid, (s, ids) in res.items():
        dp = s.r["doc_page"]; po = s.r["page_offs"]
        for pg in sorted({d // dp for d in ids}):
            reqs.append((s, pg, set(ids), (sid, s.D + po[pg], po[pg + 1] - po[pg])))
    bufs = rem.round([r[3] for r in reqs]) if reqs else []
    hits = []
    for (s, pg, want, _), b in zip(reqs, bufs):
        d = pg * s.r["doc_page"]
        for score, size, fname, tname, tl in parse_docs(s, b, zdict):
            if d in want:
                hits.append(dict(score=score, size=size, name=fname, torrent=tname, torrents=tl, seg=s.id))
            d += 1
    hits.sort(key=lambda h: -h["score"])
    return hits[:k]
