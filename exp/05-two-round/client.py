"""Two-round search client: reads only the bucket files it needs, in at most two rounds of parallel range reads.

Round 1: main bucket of every query word (+ transliteration, + typo candidates from the cached frequent-word
         dictionary), deletion-index buckets for rare words, prefix bucket for the last word in prefix mode.
Round 2 (only if needed): main buckets of typo/prefix candidates found in round 1, and deep records of the
         rarest word when the inline heads did not give k results.
Other query words are checked locally against the text of each record, so no posting-list intersection is needed.
"""
import http.client, json, os, threading, time, urllib.parse, zlib
from concurrent.futures import ThreadPoolExecutor
from common import *

MAX_CAND = 10      # corrections kept per query word (like Lucene max_expansions)
MAX_PREFIX = 8     # completions kept for the last word in prefix mode

class LocalRemote:
    def __init__(self, d):
        self.d = d; self.f = {}; self.rounds = self.reqs = self.bytes = self.throttled = 0
    def round(self, reqs):
        self.rounds += 1; out = []
        for name, off, ln in reqs:
            f = self.f.get(name) or self.f.setdefault(name, open(os.path.join(self.d, name), "rb"))
            f.seek(off); b = f.read() if ln is None else f.read(ln); out.append(b)
        self.reqs += len(reqs); self.bytes += sum(map(len, out))
        return out

class HttpRemote:
    def __init__(self, base, threads=48):
        u = urllib.parse.urlsplit(base); self.host = u.netloc; self.path = u.path.rstrip("/"); self.https = u.scheme == "https"
        self.tl = threading.local(); self.pool = ThreadPoolExecutor(threads)
        self.rounds = self.reqs = self.bytes = self.throttled = 0
    def _get(self, name, off, ln):
        hdr = {} if ln is None else {"Range": f"bytes={off}-{off + ln - 1}"}
        for att in range(6):
            c = getattr(self.tl, "c", None)
            if c is None:
                c = (http.client.HTTPSConnection if self.https else http.client.HTTPConnection)(self.host, timeout=30); self.tl.c = c
            try:
                c.request("GET", name if name.startswith("/") else f"{self.path}/{name}", headers=hdr); r = c.getresponse(); b = r.read()
            except Exception:
                self.tl.c = None; time.sleep(0.2 * (att + 1)); continue
            if r.status == 429 or r.status >= 500:
                self.throttled += 1; time.sleep(0.5 * 2 ** att); continue
            if r.status not in (200, 206):
                raise RuntimeError(f"{name}: HTTP {r.status}")
            if ln is not None and r.status == 200:
                b = b[off:off + ln]
            return b
        raise RuntimeError(f"{name}: giving up")
    def round(self, reqs):
        self.rounds += 1; out = list(self.pool.map(lambda q: self._get(*q), reqs))
        self.reqs += len(reqs); self.bytes += sum(map(len, out))
        return out

_DICTS = {}  # absolute dictionary path -> bytes

class Table:
    def __init__(self, t):
        self.B = t["B"]; sizes = unpack_sizes(t["sizes"], self.B); starts = {b: n for b, n in t["shards"]}
        self.loc = [None] * self.B; name = None; off = 0
        for b, s in enumerate(sizes):
            if b in starts:
                name = starts[b]; off = 0
            self.loc[b] = (name, off, s); off += s
    def where(self, key):
        return self.loc[h64(key) % self.B]

class Client:
    """Typo-tolerant search over static files in at most two rounds of parallel range reads.

    Round 1: for every query word - its main bucket (exact match) and the deletion-index buckets of all its
             symmetric-delete keys (every dictionary word within the allowed edit distance, see max_typos);
             for the last word in prefix mode - the prefix buckets of the prefix and its one-typo variants.
    Round 2: main buckets of the corrections/completions picked in round 1, read together with their deep
             records (the pointer comes with the deletion/prefix item), and deep records of the rarest word
             when the inline heads were not enough.
    Ranking (as in Meilisearch): more query words matched, then fewer typos in total, then popularity.
    """
    def __init__(self, rem):
        self.rem = rem
        root, = rem.round([("root.json", 0, None)]); self.root = r = json.loads(root)
        dn = [r["zdict"]] + [r[k]["dict"] for k in ("del", "pre") if r[k].get("dict")]
        # one round; shared dictionaries (absolute paths, as streamed segments use) are fetched once per process
        need = [n for n in dn if n not in _DICTS]
        got = dict(zip(need, rem.round([(n, 0, None) for n in need]))) if need else {}
        for n in dn:
            if n.startswith("/"):
                _DICTS.setdefault(n, got.get(n)); got[n] = _DICTS[n]
        self.zdict = got[r["zdict"]]
        self.adict = {k: got.get(r[k].get("dict")) for k in ("del", "pre")}
        self.tab = {k: Table(r[k]) for k in ("main", "del", "pre")}
        self.cache = {}; self.deep_budget = 1 << 20

    def _round(self, main=(), dels=(), pres=(), deep=()):
        """One round of parallel reads; returns (main entries, deletion items, prefix items, deep blobs)."""
        reqs = []; meta = []
        for kind, keys in (("main", main), ("del", dels), ("pre", pres)):
            byb = {}
            for k in keys:
                loc = self.tab[kind].where(k)
                if loc[2]:
                    byb.setdefault(loc, set()).add(k)
            for loc, ks in byb.items():
                reqs.append(loc); meta.append((kind, ks))
        if deep:
            per = max(64 << 10, self.deep_budget // len(deep))
            for e in deep:
                reqs.append((self.root["deep"][e.dfile - 1], e.doff, min(e.dlen, per))); meta.append(("deep", e))
        ents, dl, pr, dp = {}, {}, {}, {}
        if not reqs:
            return ents, dl, pr, dp
        for (kind, x), b in zip(meta, self.rem.round(reqs)):
            if kind == "main":
                ents.update(parse_main(b, x))
            elif kind == "deep":
                dp[x.term] = (b, len(b) < x.dlen)
            else:
                ad = self.adict[kind]
                (dl if kind == "del" else pr).update(parse_aux(zd(b, ad) if ad else zlib.decompress(b), x))
        return ents, dl, pr, dp

    def _recs(self, key, blob, partial=False):
        r = self.cache.get(key)
        if r is None:
            r = list(iter_recs(zd(blob, self.zdict, partial), partial)); self.cache[key] = r
        return r

    def _rank(self, T, ents, deep, k):
        """Soft AND: rank by (query words missing, total typos, -popularity); at most one word may be missing (3+ words)."""
        act = [t for t in T if t["cand"]]
        allow_missing = 1 if len(act) >= 3 else 0
        best = {}
        def quick(low):
            miss = sum(1 for t in act if not any(c in low for c in t["cand"]) and not (t["prefix"] and t["w"] in low))
            return miss <= allow_missing or any("а" <= c <= "я" for c in low)
        def score(toks, ftoks):
            """(words missing, total typos, words matched only in the torrent name, not in the file name)."""
            miss = typos = attr = 0
            for t in act:
                d = min((t["cand"][x] for x in toks if x in t["cand"]), default=None)
                if t["prefix"] and any(x.startswith(t["w"]) for x in toks):
                    d = 0
                if d is None:
                    miss += 1
                    continue
                typos += d
                if not any(x in t["cand"] or (t["prefix"] and x.startswith(t["w"])) for x in ftoks):
                    attr += 1
            return None if miss > allow_missing else (miss, typos, attr)
        srcs = [(("i", e.term), e.blob, False) for e in ents.values()] + [(("d", t), b, p) for t, (b, p) in deep.items()]
        for key, blob, part in srcs:
            n0 = 0
            for s, z, refs, fn, tn in self._recs(key, blob, part):
                low = norm(fn + " " + tn)
                if not quick(low):
                    continue
                ft = tokens(fn)
                sc = score(ft | tokens(tn), ft)
                if sc is None:
                    continue
                if sc == (0, 0, 0):
                    n0 += 1
                rank = (sc[0], sc[1], sc[2], -s); kk = (fn, z)
                if kk not in best or rank < best[kk][0]:
                    best[kk] = (rank, (s, z, refs, fn, tn, sc[0] * 10 + sc[1]))
                if n0 >= k:
                    break  # one list is in score order: the rest of it cannot enter the top k
        return [r for _, r in sorted(best.values(), key=lambda x: x[0])[:k]]

    def search(self, text, prefix=False, k=20):
        self.cache = {}
        ws = list(dict.fromkeys(words(text)))
        if not ws:
            return [], {"exact": True}
        T = []; main = set(); dels = set(); pres = set()
        for i, w in enumerate(ws):
            t = {"w": w, "alts": {w}, "prefix": prefix and i == len(ws) - 1 and len(w) >= 3, "d": max_typos(len(w))}
            tr = translit(w)
            if tr:
                t["alts"].add(tr)
            main |= t["alts"]
            for x in t["alts"]:
                if t["d"]:
                    dels |= {key for key in deletes_upto(x, t["d"]) if len(key) >= 2}
            if t["prefix"]:
                p = w[:PRE_MAX]; t["pkeys"] = {p} | ({x for x in deletes(p) if len(x) >= 3} if len(p) >= 4 else set())
                pres |= t["pkeys"]
            T.append(t)
        ents, dl, pr, _ = self._round(main, dels, pres)
        pending = set(); dloc = {}
        for t in T:
            cand = {}  # word -> edits
            for x in t["alts"]:
                if x in ents:
                    cand[x] = 0
            corr = {}
            for x in t["alts"]:
                if not t["d"]:
                    continue
                for key in deletes_upto(x, t["d"]):
                    for c, df, *loc in dl.get(key, ()):
                        if c in cand or c in corr:
                            continue
                        e = osa(x, c, t["d"])
                        if e <= t["d"]:
                            corr[c] = (e, df); dloc[c] = loc
            for c in sorted(corr, key=lambda c: (corr[c][0], -corr[c][1]))[:MAX_CAND]:
                cand[c] = corr[c][0]
            if t["prefix"]:
                p = t["w"]; comp = {}
                for key in t["pkeys"]:
                    for c, df, *loc in pr.get(key, ()):
                        if c.startswith(p):
                            comp[c] = (0, df)
                        elif len(p) >= 4 and min(osa(p, c[:n], 1) for n in (len(p) - 1, len(p), len(p) + 1)) <= 1:
                            comp.setdefault(c, (1, df))
                        else:
                            continue
                        dloc[c] = loc
                for c in sorted(comp, key=lambda c: (comp[c][0], -comp[c][1]))[:MAX_PREFIX]:
                    cand.setdefault(c, comp[c][0])
            t["cand"] = cand; t["df"] = {c: (ents[c].df if c in ents else (corr.get(c) or comp.get(c))[1]) for c in cand} if t["prefix"] \
                else {c: (ents[c].df if c in ents else corr[c][1]) for c in cand}
            pending |= {c for c in cand if c not in ents}
        act = [t for t in T if t["cand"]]
        missing = [t["w"] for t in T if not t["cand"]]
        if not act:
            return [], {"exact": True, "fuzzy": False, "missing": missing}
        # typo results only fill up: if exact words alone give k full matches, stop after round 1
        if not missing and not any(t["prefix"] for t in T) and all(any(c in ents for c in t["alts"]) for t in T):
            saved = [t["cand"] for t in T]
            for t in T:
                t["cand"] = {c: 0 for c in t["alts"] if c in ents}
            res = self._rank(T, ents, {}, k)
            if sum(1 for r in res if r[5] == 0) >= k:
                return res, {"exact": False, "fuzzy": False, "missing": []}
            for t, c in zip(T, saved):
                t["cand"] = c
        # rarest word drives the result set; its list (inline + deep) must be read deep enough
        drv = min(act, key=lambda t: sum(t["df"].values()))
        res = self._rank(T, ents, {}, k)
        full = sum(1 for r in res if r[5] == 0)
        need_deep = []
        for c in drv["cand"]:
            if c in ents:
                if ents[c].dlen and (full < k or pending):
                    need_deep.append(ents[c])
            elif c in dloc and dloc[c][2]:
                e = Entry(); e.term, e.dfile, e.doff, e.dlen = c, *dloc[c]; need_deep.append(e)
        deep = {}
        if pending or need_deep:
            e2, _, _, deep = self._round(pending, deep=need_deep); ents.update(e2)
            res = self._rank(T, ents, deep, k)
        exact = not missing and not drv["prefix"] and all(
            c in ents and ents[c].nin + (ents[c].ndeep if c in deep and not deep[c][1] else 0) == ents[c].df for c in drv["cand"])
        fuzzy = any(r[5] % 10 for r in res)  # some shown result needed a correction
        return res, {"exact": exact, "fuzzy": fuzzy, "missing": missing}
