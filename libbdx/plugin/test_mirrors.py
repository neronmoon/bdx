"""Finds copies through a DHT at HOST:PORT and expects ADDRESS among them: test_mirrors.py HOST:PORT ADDRESS. Run by node/tests/copies.rs."""
import copy, os, sys, tempfile, time
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, here)
os.environ["HOME"] = os.environ["XDG_DATA_HOME"] = os.environ["LOCALAPPDATA"] = tempfile.mkdtemp()
import bdx
host, port = sys.argv[1].split(":")
bdx.ROUTERS, bdx.LOCAL = [(host, int(port))], True
t = time.monotonic()
got = bdx.wander()
assert [c[0] for c in got] == [sys.argv[2]], got
print(f"found in {time.monotonic() - t:.2f} s")
assert bdx.remembered() == got
good = got[0][3]
for k, v in ((b"url", b"http://127.0.0.1:1/x"), (b"t", good[b"t"] + 1), (b"sig", bytes(64)), (b"k", bytes(32)), (b"more", 1), (b"url", 5)):
    assert not bdx.cards([{**good, k: v}]), k
assert not bdx.cards([1, b"x", {}, []]) and not bdx.cards(b"x")
bdx.LOCAL = False
assert not bdx.cards([good])
for u, ok in (("https://bdx.example.org/net", 1), ("https://a.example:8443/x", 1), ("http://a.example/x", 0), ("https://192.168.1.1/x", 0), ("https://router.lan/", 0), ("https://localhost/x", 0), ("https://a.example@10.0.0.1/", 0), ("https://a.example/x@y", 0)):
    assert bool(bdx._open(u)) == bool(ok), u
# the plugin itself: the address given does not answer, the one found is asked with its key
bdx.LOCAL, asked = True, []
class Copy:
    def __init__(self, base, key=None):
        asked.append((base, key))
        if base == "https://127.0.0.1:1": raise OSError("closed")
        self.http = None
    def search(self, what, limit, tell): tell({"ih": bytes(20), "name": "film", "files": [], "total": 0, "size": 5, "peers": 1, "time": 0})
rows = []
bdx.Copy, bdx.COPIES, bdx.look, bdx.prettyPrinter = Copy, ["https://127.0.0.1:1"], lambda h: None, rows.append
for known in (True, False):
    if not known: os.remove(bdx._file())
    asked.clear(); rows.clear()
    bdx.bdx().search("film")
    assert asked == [("https://127.0.0.1:1", None), (sys.argv[2], good[b"k"])] and len(rows) == 1, (asked, rows)
print("PASS")
