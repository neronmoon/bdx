"""Which versions of a song are alive: joins the swarms of all versions at once and logs, per version,
when metadata, the first peer and the first piece arrive. For tuning how bdx-music picks a version.

  .venv/bin/python client/race_check.py "hotel california" [seconds=30]
"""
import json, os, sys, threading, time, urllib.request
here = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, here)
from index import Index
from quality import annotate, songs, ranked
from stream_check import start_streamd

q = sys.argv[1]; dur = float(sys.argv[2]) if len(sys.argv) > 2 else 30
song = songs(annotate(Index().search(q, 200)[0]), 0)[0]
vs = ranked(song["versions"], 0)[:16]
print(f"song: {song['key']}  versions: {len(song['versions'])} (checking {len(vs)})")
p, base = start_streamd()
def get(path, t=5):
    try:
        return json.load(urllib.request.urlopen(f"{base}/{path}", timeout=t))
    except Exception:
        return None
T0 = time.time(); ev = [{} for _ in vs]
for v in vs:
    ih, fi = v["torrents"][0]; threading.Thread(target=get, args=(f"head/{ih}/{fi}", 60), daemon=True).start()
try:
    while time.time() - T0 < dur:
        time.sleep(1)
        for i, v in enumerate(vs):
            ih, fi = v["torrents"][0]; s = get(f"status/{ih}/{fi}", 2) or {}; t = round(time.time() - T0, 1)
            for k, ok in (("meta", s.get("meta")), ("peer", s.get("peers")), ("live", s.get("live")), ("piece", s.get("head"))):
                if ok and k not in ev[i]:
                    ev[i][k] = t
            ev[i]["last"] = s
finally:
    p.stdin.close(); p.wait(5); __import__("shutil").rmtree(p.cache_dir, ignore_errors=True)
print(f"{'quality':14} {'idx peers':>9} {'meta':>5} {'peer':>5} {'live':>5} {'piece':>6} {'now peers':>9} {'seeds known':>11}  torrent")
for v, e in zip(vs, ev):
    s = e.get("last", {})
    print(f"{v['label'][:14]:14} {v['peers']:>9} {e.get('meta', '-'):>5} {e.get('peer', '-'):>5} {e.get('live', '-'):>5} {e.get('piece', '-'):>6} "
          f"{s.get('peers', 0):>9} {s.get('known_seeds', 0):>11}  {v['torrent'][:60]}")
