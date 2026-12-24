"""Parity reference: the same output as examples/parity.rs, from the Python client (client/index.py).
Usage: .venv/bin/python client-rs/search/parity.py [-k N] [queries file; default stdin]
"""
import os, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "client"))
from index import Index, BASE

def clean(s):
    return s.replace("\t", " ").replace("\n", " ").replace("\r", " ")

args = sys.argv[1:]; k = 50
if args[:1] == ["-k"]:
    k = int(args[1]); args = args[2:]
text = open(args[0]).read() if args else sys.stdin.read()
t = time.time(); ix = Index(BASE)
segs = [s["id"] for s in ix.mf["segments"]]
print(f"OPEN\t{(time.time() - t) * 1000:.0f}\t{len(segs)}", file=sys.stderr)
print("@ segments " + ",".join(segs))
for q in text.splitlines():
    if not q.strip():
        continue
    hits, st = ix.search(q, k)
    print(f"TIME\t{q}\t{st['ms']:.0f}\t{st['rounds']}\t{st['reqs']}\t{st['kb']:.0f}", file=sys.stderr, flush=True)
    print(f"# {q}")
    for h in hits:
        ts = ",".join(f"{ih}:{fi}" for ih, fi in h["torrents"])
        print(f"{clean(h['name'])}\t{h['size']}\t{h['peers']}\t{clean(h['torrent'])}\t{ts}\t{int(h['fuzzy'])}")
sys.stdout.flush()
