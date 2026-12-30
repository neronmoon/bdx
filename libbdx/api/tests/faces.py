"""One set of checks through every way into the library: Rust, C, Python and HTTP, then RSS and Torznab.

    cargo build --release -p bdx-api --examples && python3 api/tests/faces.py
"""
import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import threading
import urllib.error
import urllib.request
import xml.etree.ElementTree as ET

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "..", "..", "target", "release")
sys.path.insert(0, os.path.join(HERE, ".."))
import bdx  # noqa: E402

LIB = os.path.join(OUT, {"darwin": "libbdx.dylib", "win32": "bdx.dll"}.get(sys.platform, "libbdx.so"))
QUIET = {"role": "node", "dht": False, "router": False, "crawl": 0, "disk": 1 << 40}


class Line:
    """A program that takes a method and its parameters in a line."""

    def __init__(self, program, config):
        self.p = subprocess.Popen([program, json.dumps(config)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, encoding="utf-8")

    def _ask(self, line):
        self.p.stdin.write(line + "\n")
        self.p.stdin.flush()
        return json.loads(self.p.stdout.readline())

    def call(self, method, **p):
        r = self._ask(method + " " + json.dumps(p))
        if "error" in r:
            raise bdx.Error(r["error"])
        return r

    def next(self, timeout):
        return self._ask("next %d" % (timeout * 1000))

    def stop(self):
        self.p.stdin.close()
        assert self.p.wait(20) == 0, "the program ended badly"


def catalogue():
    """A Wikidata of three pages, so that the checks need no network. It counts what it was asked."""
    import http.server, urllib.parse
    s = lambda v: [{"mainsnak": {"datavalue": {"value": v}}, "rank": "normal"}]
    name = lambda **l: {k: {"value": v} for k, v in l.items()}
    pages = {"Q1": {"labels": name(ru="Матрица", en="The Matrix"), "claims": {"P345": s("tt0133093"), "P4947": s("603"), "P1476": s({"text": "The Matrix", "language": "en"}), "P577": s({"time": "+1999-07-14T00:00:00Z"}) + s({"time": "+1999-03-31T00:00:00Z"}), "P136": s({"id": "Q2"}), "P495": s({"id": "Q3"})}},
             "Q2": {"labels": name(en="Action film"), "claims": {}}, "Q3": {"labels": name(en="United States"), "claims": {"P297": s("US")}}}

    class One(http.server.BaseHTTPRequestHandler):
        def do_GET(self):
            q = dict(urllib.parse.parse_qsl(urllib.parse.urlparse(self.path).query))
            if q["action"] == "query":
                r = {"query": {"search": [{"title": "Q1"}] if q["srsearch"] == "haswbstatement:P345=tt0133093" else []}}
            else:
                r = {"entities": {i: pages[i] for i in q["ids"].split("|")}}
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps(r).encode())

        def log_message(self, *a):
            pass

    h = http.server.ThreadingHTTPServer(("127.0.0.1", 0), One)
    threading.Thread(target=h.serve_forever, daemon=True).start()
    os.environ["BDX_WIKIDATA"] = "http://127.0.0.1:%d" % h.server_port


class Http:
    """The same over HTTP; the node itself is started from Python."""

    def __init__(self, config):
        self.node = bdx.Node(LIB, **config)
        r = self.node.http()
        self.base, self.token = r["address"], r["token"]
        self.sse = self.get("/events")

    def get(self, path, token=None, **heads):
        return urllib.request.urlopen(urllib.request.Request(self.base + path, headers={"Authorization": "Bearer " + (token or self.token), **heads}), timeout=20)

    def call(self, method, **p):
        q = urllib.request.Request(self.base + "/call/" + method, json.dumps(p).encode(), {"Authorization": "Bearer " + self.token})
        r = json.load(urllib.request.urlopen(q, timeout=20))
        if "error" in r:
            raise bdx.Error(r["error"])
        return r

    def next(self, timeout):
        got = []

        def read():
            for l in self.sse:
                if l.startswith(b"data: "):
                    got.append(json.loads(l[6:]))
                    return

        t = threading.Thread(target=read, daemon=True)
        t.start()
        t.join(timeout)
        return got[0] if got else None

    def stop(self):
        self.node.stop()


def refused(f, *a, **k):
    try:
        f(*a, **k)
    except bdx.Error as e:
        return str(e)
    raise AssertionError("was not refused")


def checks(n):
    s = n.call("status")
    assert s["torrents"] == 4 and s["ready"] == 65536, s
    r = n.call("search", text="big buck bunny")
    assert [h["name"] for h in r["hits"]] == ["Big Buck Bunny 1080p", "Big Buck Bunny 720p"] and r["checked"] == 1, r
    ih = r["hits"][0]["ih"]
    t = n.call("torrent", ih=ih)
    assert t["files"][1] == {"no": 1, "path": "cover.jpg", "size": 90000} and t["magnet"].startswith("magnet:?xt=urn:btih:" + ih), t
    names = lambda **p: [h["name"] for h in n.call("search", **p)["hits"]]
    assert names(text="bunny", where=[["res", "least", "1080p"]]) == ["Big Buck Bunny 1080p"] == names(where=[["res", "is", "1080p"]])
    assert names(text="bunny", where=[["res", "most", "720p"], ["kind", "is", "movie"]]) == ["Big Buck Bunny 720p"]
    r2 = n.call("search", text="bunny", where=[["year", "is", 2008]])
    assert r2["hits"] == [] and r2["unknown"] == {"count": 2, "fields": {"year": 2}, "more": False}, r2
    assert n.call("search", text="bunny", where=[["res", "least", "1080p"]])["unknown"]["count"] == 0 and n.call("search", text="bunny")["unknown"] is None
    refused(n.call, "search", where=[["season", "is", 1]])
    assert r["hits"][0]["fields"]["title"] == "Big Buck Bunny", r
    assert [h["ih"] for h in n.call("same", size=700000000)["hits"]] == [ih]
    here = tempfile.mkdtemp()
    try:
        with open(os.path.join(here, "The.Matrix.1080p.BluRay.mkv"), "wb") as f:
            f.write(b"not a film at all")
        r = n.call("inspect", path=here + "/The.Matrix.1080p.BluRay.mkv")
        assert r["fields"]["res"] == "1080p" and r["files"] == [["The.Matrix.1080p.BluRay.mkv", 17]], r
        r = n.call("release_draft", path=here + "/The.Matrix.1080p.BluRay.mkv", lang="ru", **{"from": "https://www.imdb.com/title/tt0133093/"})["fields"]
        assert r == {"kind": "movie", "title": "Матрица", "title_orig": "The Matrix", "year": 1999, "genre": ["action"], "country": ["US"], "ids": {"imdb": "tt0133093", "tmdb-movie": "603", "wikidata": "Q1"},
                     "res": "1080p", "source": "bluray", "container": "mkv"}, r
    finally:
        shutil.rmtree(here)
    assert n.call("release_draft", **{"from": "tt0000001"})["fields"] == {"ids": {"imdb": "tt0000001"}}
    refused(n.call, "release_draft", **{"from": "https://evil.example/title/tt0133093"})
    assert n.call("mirrors")["mirrors"] == []
    assert n.call("suggest", text="big bu")["texts"] == ["big buck", "big bunny"], n.call("suggest", text="big bu")
    assert n.call("suggest", text="ujh")["texts"] == [] and n.call("suggest", text="ufh")["texts"] == ["гарри"], n.call("suggest", text="ufh")
    r = n.call("configure", upload=50000, battery=True)
    assert r["upload"] == 50000 and r["resting"] and not n.call("configure", battery=False)["resting"], r
    assert n.call("configure", memory=8 << 20)["memory"] == 8 << 20
    r = n.call("configure", role="client")
    assert r["disk"] == 0 and r["crawl"] == 0, r
    r = n.call("configure", role="node", disk=1 << 30)
    assert r["disk"] == 1 << 30, r
    refused(n.call, "configure", role="king")
    refused(n.call, "configure", port=5)
    refused(n.call, "configure", disk=-1)
    f = n.call("parse_name", name="Show.S01E02.1080p.WEB-DL.H.264.mkv")["fields"]
    assert f == {"kind": "series", "title": "Show", "season": 1, "episodes": [2], "res": "1080p", "source": "web-dl", "vcodec": "h264", "container": "mkv"}, f
    assert n.call("search", text="гарри поттер")["hits"][0]["name"] == "Гарри Поттер 1"
    refused(n.call, "torrent", ih="00" * 20)
    refused(n.call, "torrent", ih="nothing")
    refused(n.call, "fly")

    with tempfile.TemporaryDirectory() as t:
        os.makedirs(t + "/show/b")
        for f, size in (("b/2.bin", 300000), ("a.bin", 5), (".hidden", 9)):
            open(t + "/show/" + f, "wb").write(b"x" * size)
        r = n.call("create", path=t + "/show", out=t + "/show.torrent", text="О раздаче", trackers=["udp://tracker.example:1"])
        raw = open(t + "/show.torrent", "rb").read()
        info = raw[raw.index(b"4:info") + 6:-1]
        assert r == {"ih": hashlib.sha1(info).hexdigest(), "size": 300005}, r
        assert info.startswith(b"d3:bdxd1:d32:" + hashlib.sha256("О раздаче".encode()).digest() + b"e5:filesld6:lengthi5e4:pathl5:a.bineed6:lengthi300000e4:pathl1:b5:2.bineee")
        data = b"x" * 300005
        assert info.endswith(b"6:pieces40:" + hashlib.sha1(data[:1 << 18]).digest() + hashlib.sha1(data[1 << 18:]).digest() + b"e")
    assert n.call("description", ih=ih)["texts"] == []
    # this node has no DHT to ask the torrent through
    refused(n.call, "describe", ih=ih, text="О раздаче")

    me = n.call("author_new")["author"]
    secret = n.call("author_export", author=me)["secret"]
    assert n.call("author_import", secret=secret)["author"] == me and me in n.call("authors")["authors"]
    sid = n.call("subscribe", **{"in": "release", "text": "bunny", "where": [["res", "least", "1080p"]]})["sid"]
    card = {"author": me, "no": 1, "fields": {"kind": "movie", "title": "Big Bunny", "year": 2008, "res": "1080p", "ids": {"imdb": "tt1254207"}},
            "extra": {"mood": "весело"}, "items": [{"ih": ih, "name": "Фильм"}]}
    a = n.call("release_put", **card)
    assert a["version"] == 1 and a["items"][0]["ih"] == ih and a["extra"] == card["extra"], a
    e = n.next(10)
    assert e and e["sid"] == sid and e["kind"] == "release" and e["doc"]["rid"] == a["rid"], e
    b = n.call("release_put", **card)
    assert b["version"] == 2 and b["rid"] == a["rid"], b
    assert n.next(10)["doc"]["version"] == 2
    refused(n.call, "release_put", version=1, **card)
    refused(n.call, "release_put", **{**card, "fields": {"kind": "movie"}})
    assert n.call("release_get", rid=a["rid"])["version"] == 2
    find = lambda **p: [r["rid"] for r in n.call("releases", **p)["releases"]]
    assert find(where=[["ids.imdb", "is", "tt1254207"]], author=me) == [a["rid"]] == find(item=ih, author=me)
    assert find(text="bunny", where=[["year", "least", 2009]]) == []
    assert [e["doc"]["version"] for e in n.call("events", since=0)["events"] if e["sid"] == sid] == [1, 2]

    m = n.call("say", to=a["rid"], text="привет", author=me)
    # that others may not write is for the other holders to say: node/tests/social.rs
    refused(n.call, "say", to=a["rid"], text="")
    n.call("hide", to=a["rid"], id=m["id"], author=me)
    assert [(x["text"], x["hidden"]) for x in n.call("messages", to=a["rid"])["messages"]] == [("привет", True)]
    n.call("delete", to=a["rid"], id=m["id"], author=me)
    assert n.call("messages", to=a["rid"])["messages"] == []
    assert sid in n.call("subscriptions")["sids"]
    return sid, a["rid"]


def feeds(n, sid):
    """What ready-made programs read."""
    def status(path, token=None, **h):
        try:
            return n.get(path, token, **h).status
        except urllib.error.HTTPError as e:
            return e.code

    assert status("/search?q=bunny", token="0" * 32) == 401
    assert status("/search?q=bunny", Host="evil.example") == 403
    assert status("/nothing") == 404 and status("/search") == 400
    lines = [json.loads(l) for l in n.get("/search?q=big+buck%20bunny&limit=1")]
    assert len(lines) == 2 and lines[1]["done"] and lines[1]["more"], lines
    assert b"&lt;2010&gt; &amp; friends" in n.get("/t/" + "79" * 20).read()
    key = "apikey=" + n.token
    items = lambda path: ET.fromstring(urllib.request.urlopen(n.base + path, timeout=20).read()).findall("./channel/item")
    r = items("/rss/%d?token=%s" % (sid, n.token))
    assert len(r) == 1 and r[0].find("title").text == "Big Bunny 2008 1080p Фильм", [ET.tostring(x) for x in r]
    assert r[0].find("enclosure").get("url").startswith("magnet:?xt=urn:btih:")
    caps = ET.fromstring(urllib.request.urlopen(n.base + "/torznab/api?t=caps&" + key).read())
    assert caps.find("searching/tv-search").get("available") == "yes"
    assert len(items("/torznab/api?t=search&q=bunny&" + key)) == 2
    assert items("/torznab/api?t=search&" + key) == []
    r = items("/torznab/api?t=movie&imdbid=1254207&" + key)
    attrs = {a.get("name"): a.get("value") for a in r[0].findall("{http://torznab.com/schemas/2015/feed}attr")}
    assert len(r) == 1 and attrs["infohash"] == "01" * 20 and attrs["size"] == "700090000" and attrs["seeders"] == "10", attrs


def plugin(n, d):
    """The plugin of qBittorrent asks the node on this computer when there is one."""
    where = os.path.join(HERE, "..", "..", "plugin")
    subprocess.run([sys.executable, os.path.join(where, "make.py")], check=True, stdout=subprocess.DEVNULL)

    def ask():
        # its copies are out of reach
        code = "import sys; sys.path.insert(0, sys.argv[1]); import bdx; bdx.COPIES = ['http://127.0.0.1:1']; bdx.bdx().search('buck%20bunny', 'movies')"
        return subprocess.run([sys.executable, "-c", code, where], capture_output=True, text=True, encoding="utf-8", timeout=60).stdout.splitlines()

    assert ask() == []
    n.call("http", announce=True)
    card = os.path.join(d, "bdx", "node.json")
    if sys.platform == "linux":
        assert os.stat(card).st_mode & 0o777 == 0o600
    r = ask()
    assert len(r) == 2 and "Big Buck Bunny 1080p" in r[0] and "magnet:?xt=urn:btih:" + "01" * 20 in r[0], r


def main():
    d = tempfile.mkdtemp(prefix="bdx-faces-")
    # where the address of a node is left for others
    for k in ("XDG_DATA_HOME", "LOCALAPPDATA", "HOME"):
        os.environ[k] = d
    bad = 0
    catalogue()
    try:
        example = lambda n: os.path.join(OUT, "examples", n)
        line = os.path.join(d, "line")
        subprocess.run(["cc", "-Wall", "-Wextra", "-Werror", "-o", line, os.path.join(HERE, "line.c"), LIB, "-Wl,-rpath," + os.path.dirname(os.path.abspath(LIB))], check=True)
        subprocess.run([example("seed"), os.path.join(d, "seed")], check=True)
        ways = {"Rust": lambda c: Line(example("line"), c), "C": lambda c: Line(line, c), "Python": lambda c: bdx.Node(LIB, **c), "HTTP": Http}
        for name, start in ways.items():
            home = os.path.join(d, name)
            shutil.copytree(os.path.join(d, "seed"), home)
            n = start({"dir": home, **QUIET})
            try:
                sid, rid = checks(n)
                if name == "HTTP":
                    feeds(n, sid)
                    plugin(n, d)
                n.stop()
                # nothing is lost when it starts again
                n = start({"dir": home, **QUIET})
                assert n.call("release_get", rid=rid)["version"] == 2 and sid in n.call("subscriptions")["sids"]
                print("PASS", name)
            except Exception as e:
                import traceback
                traceback.print_exc()
                print("FAIL", name, repr(e))
                bad = 1
            finally:
                n.stop()
        try:
            bdx.Node(LIB, disk=1)
            print("FAIL a node without a folder")
            bad = 1
        except bdx.Error as e:
            print("PASS no folder:", e)
    finally:
        shutil.rmtree(d, ignore_errors=True)
    return bad


if __name__ == "__main__":
    sys.exit(main())
