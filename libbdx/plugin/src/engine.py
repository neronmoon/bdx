"""The plugin itself."""
import json, os, sys, tempfile, threading
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote, unquote, urlsplit
from urllib.request import ProxyHandler, Request, build_opener


def bdecode(b, i=0):
    c = b[i:i + 1]
    if c == b"i": j = b.index(b"e", i); return int(b[i + 1:j]), j + 1
    if c == b"l" or c == b"d":
        out, i = [], i + 1
        while b[i:i + 1] != b"e": v, i = bdecode(b, i); out.append(v)
        return (out if c == b"l" else dict(zip(out[::2], out[1::2]))), i + 1
    j = b.index(b":", i)
    n = int(b[i:j])
    return b[j + 1:j + 1 + n], j + 1 + n


def bencode(v):
    if isinstance(v, int): return b"i%de" % v
    if isinstance(v, bytes): return b"%d:%s" % (len(v), v)
    if isinstance(v, list): return b"l" + b"".join(map(bencode, v)) + b"e"
    return b"d" + b"".join(bencode(k) + bencode(v[k]) for k in sorted(v)) + b"e"


class Cdn:
    """Pieces of the files of one index, kept in memory."""

    def __init__(self, http, path, cache): self.http, self.path, self.cache = http, path, cache

    def read(self, what):
        cut = [[(f"{self.path}/{name}", at, n) for name, at, n in split(*w)] for w in what]
        need = list(dict.fromkeys(p for c in cut for p in c if p not in self.cache))
        if need: self.cache.update(zip(need, self.http.get(need)))
        return [b"".join(self.cache[p] for p in c) for c in cut]


class Copy:
    """A copy of the whole index at an address."""

    def __init__(self, base, key=None):
        self.http = Http(base)
        raw = self.http.get([("circle.bin", None, 0)])[0]
        c = bdecode(raw)[0]
        sig = c.pop(b"sig")
        if key and c[b"key"] != key or not verify(c[b"key"], bencode(c), sig): raise ValueError("a bad signature")
        cache, gone = {}, c.get(b"gone", b"")
        self.gone = {gone[i:i + 20] for i in range(0, len(gone), 20)}  # still in the parts, but removed since
        self.parts = [Index(Cdn(self.http, p[b"path"].decode(), cache), {k.decode(): v for k, v in p[b"meta"].items()}, DICT) for p in c[b"parts"]]

    def search(self, text, limit=100, tell=None):
        """The query as a person typed it: when little is found, also in another layout, transliterated, with typos corrected."""
        # an old index would have to look through all records of the word
        first = numbered(text) if any(p.meta["rules"] > 1 for p in self.parts) else None
        got, more = self.find(first, limit, tell) if first else ([], False)
        if len(got) < FEW:
            had = {h["ih"] for h in got}
            new, m = self.find(written(text), limit, tell and (lambda h: h["ih"] in had or tell(h)))
            got, more = (got + [h for h in new if h["ih"] not in had])[:limit], more or m
        d = doubts(text) if len(got) < FEW else []
        q = second(text, max(self.parts, key=lambda p: p.meta["torrents"]).near(d)) if d else None
        if q:
            had = {h["ih"] for h in got}
            new, m = self.find(q, limit, tell and (lambda h: h["ih"] in had or tell(h)))
            got, more = (got + [h for h in new if h["ih"] not in had])[:limit], more or m
        return got, more

    def find(self, q, limit=100, tell=None):
        """Torrents by popularity; whether there may be more. tell gets each as it comes, once."""
        lock, told = threading.Lock(), set()

        def once(h):
            with lock:
                if h["ih"] not in told and h["ih"] not in self.gone: told.add(h["ih"]); tell(h)
        with ThreadPoolExecutor(len(self.parts)) as ex: got = list(ex.map(lambda p: p.find(q, limit, 600, tell and once), self.parts))
        hits = {}
        for h in (h for g in got for h in g[0]):
            if h["ih"] in self.gone: continue
            if h["ih"] not in hits or hits[h["ih"]]["peers"] < h["peers"]: hits[h["ih"]] = h
        out = sorted(hits.values(), key=lambda h: (-h["peers"], h["ih"]))
        return out[:limit], len(out) > limit or any(g[1] for g in got)


def title(q, h):
    """What to show for a torrent: a file by its own name when the torrent is about more than that."""
    whole = keys(words(h["name"]))
    if len(h["files"]) >= h["total"] or all(t.startswith("kind:") or any(x in whole for x in q.any(t)) for t in q.terms): return h["name"], h["size"]
    f = h["files"][0]
    return f"{f['path'].rsplit('/', 1)[-1]}  [{len(h['files'])} of {h['total']} files in {h['name']}]", h["size"]


def card():
    """Where a node on this computer leaves its address: api/src/http.rs."""
    env = os.environ.get
    if sys.platform == "win32": base = env("LOCALAPPDATA") or ""
    elif sys.platform == "darwin": base = os.path.expanduser("~/Library/Application Support")
    else: base = env("XDG_DATA_HOME") or os.path.expanduser("~/.local/share")
    return os.path.join(base, "bdx", "node.json")


def nearby(what, limit, tell):
    """Asks a node on this computer, which asks others and its own copies. True: it has looked through the whole index."""
    with open(card(), encoding="utf-8") as f: c = json.load(f)
    # only this computer, and never through a proxy: the token goes with the request
    if urlsplit(c["address"]).hostname != "127.0.0.1": raise ValueError("not this computer")
    ask = Request(f"{c['address']}/search?q={quote(what)}&limit={limit}", headers={"Authorization": "Bearer " + c["token"]})
    with build_opener(ProxyHandler({})).open(ask, timeout=5) as r:
        for l in r:
            h = json.loads(l)
            if "done" in h: return h["checked"] >= 0.999
            h["ih"], h["total"] = bytes.fromhex(h["ih"]), h["files_total"]
            tell(h)
    return False


class bdx:
    url = "https://github.com/neronmoon/bdx"
    name = "bdx"
    supported_categories = {"all": "", "movies": "video", "tv": "video", "anime": "video", "music": "audio", "games": "app", "software": "app", "pictures": "image", "books": "book"}

    def search(self, what, cat="all"):
        what = unquote(what.replace("+", " "))
        kind = self.supported_categories.get(cat, "")
        what += f" kind:{kind}" if kind else ""
        q = written(what)
        last, shown = None, set()

        def show(h):
            if h["ih"] in shown: return
            shown.add(h["ih"])
            name, size = title(q, h)
            prettyPrinter({"link": f"magnet:?xt=urn:btih:{h['ih'].hex()}&dn={quote(h['name'])}", "name": name.replace("|", " "), "size": f"{size} B",
                           "seeds": h["peers"], "leech": -1, "engine_url": self.url, "desc_link": "", "pub_date": h["time"] or -1})
            sys.stdout.flush()
        try:
            if nearby(what, 200, show): return
        except (OSError, ValueError, KeyError): pass
        # the addresses given, then those heard of before, then whoever is found in the DHT
        tried = set()
        for more in (lambda: [(c, None) for c in COPIES], remembered, wander):
            for base, key in (c[:2] for c in more()[:8]):
                if base in tried: continue
                tried.add(base)
                try:
                    c = Copy(base, key)
                    c.search(what, 200, show)
                    return look(c.http)
                except (OSError, ValueError, KeyError) as e: last = e
        print(f"bdx: {last}", file=sys.stderr)
