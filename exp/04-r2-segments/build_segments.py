"""Split a dump into LSM-like segments and write the manifest.

Plan (by torrent count): two base shards, one day segment, three hour segments - the shape
the client sees in production (several levels searched together).
"""
import argparse, gzip, json, os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from seglib import build_segment, build_zdict

p = argparse.ArgumentParser()
p.add_argument("--dump", required=True)
p.add_argument("--out", required=True)
p.add_argument("--fmt", type=int, default=1)
p.add_argument("--plan", default="base-0:100000,base-1:100000,day-0:40000,hour-0:7000,hour-1:7000,hour-2:6000")
a = p.parse_args()
os.makedirs(a.out, exist_ok=True)
plan = [(x.split(":")[0], int(x.split(":")[1])) for x in a.plan.split(",")]
zdict = None
if a.fmt == 2:
    with gzip.open(a.dump, "rt", encoding="utf-8") as g:
        zdict = build_zdict(json.loads(next(g)) for _ in range(20000))
    open(os.path.join(a.out, "zdict.bin"), "wb").write(zdict)
f = gzip.open(a.dump, "rt", encoding="utf-8")
segs = []
for sid, n in plan:
    t0 = time.time()
    batch = [json.loads(next(f)) for _ in range(n)]
    info = build_segment(batch, os.path.join(a.out, sid), fmt=a.fmt, zdict=zdict)
    info.update(id=sid, torrents=n, root=f"{sid}.root.json", bin=f"{sid}.bin",
                root_bytes=os.path.getsize(os.path.join(a.out, sid + ".root.json")))
    segs.append(info)
    print(f"{sid}: torrents={n} docs={info['ndocs']} terms={info['nterms']} bin={info['bin_bytes']/1e6:.1f}MB "
          f"(terms {info['terms']/1e6:.1f} post {info['post']/1e6:.1f} docs {info['docs']/1e6:.1f} tors {info['tors']/1e6:.1f}) root={info['root_bytes']/1e3:.0f}KB {time.time()-t0:.0f}s", flush=True)
json.dump({"version": int(time.time()), "fmt": a.fmt, "zdict": "zdict.bin" if zdict else None, "segments": segs}, open(os.path.join(a.out, "manifest.json"), "w"), indent=1)
