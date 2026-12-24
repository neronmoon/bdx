"""Runs ON the server with the crawler stopped: replaces every published segment that the rebuild covers
(log ranges ending at or before CUT, and the legacy segment) by the rebuilt ones. Keeps a backup of state.json."""
import json, sys, shutil, time
CUT = int(sys.argv[1]); segs_file = sys.argv[2]
ALL = len(sys.argv) > 3 and sys.argv[3] == "all"  # full rebuild: earlier rebuilt segments go too
p = "/opt/bdx/live/data/pub/state.json"
shutil.copy(p, p + f".before-rebuild-{int(time.time())}")
st = json.load(open(p))
new = []
for l in open(segs_file):
    i, n, d = l.split()
    new.append({"id": i, "level": 99, "ntorrents": int(n), "ndocs": int(d), "rebuilt": True})
# kept: segments past the cut, and (incremental) earlier rebuilt ones
keep = [s for s in st["segments"] if (s.get("b") is not None and s["b"] > CUT) or (s.get("rebuilt") and not ALL)]
drop = [s for s in st["segments"] if s not in keep]
old = [s for s in keep if s.get("rebuilt")]
st["segments"] = old + new + [s for s in keep if not s.get("rebuilt")]
json.dump(st, open(p, "w"))
print(f"segments: {len(new)} rebuilt + {len(keep)} kept, dropped {len(drop)} ({sum(s.get('ntorrents', 0) for s in drop)} torrents)")
