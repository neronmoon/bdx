"""Search the live index: every segment listed in <base>/manifest.json, searched in parallel and merged.

  .venv/bin/python exp/09-live-index/search_live.py                  # interactive
  .venv/bin/python exp/09-live-index/search_live.py "linkin park"
Segments are searched at the same time, so a query still takes at most 2 network rounds.
"""
import argparse, json, os, sys, time, urllib.request
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "05-two-round"))
from client import Client, HttpRemote

p = argparse.ArgumentParser()
p.add_argument("query", nargs="*")
p.add_argument("--base", default="https://bdx.balc.one/live")
p.add_argument("-k", type=int, default=20)
a = p.parse_args()

def human(n):
    for u in ("Б", "КБ", "МБ", "ГБ"):
        if n < 1024 or u == "ГБ":
            return f"{n:.0f} {u}" if u == "Б" else f"{n:.1f} {u}"
        n /= 1024

t = time.time()
def fetch_manifest():
    for i in range(4):
        try:
            rq = urllib.request.Request(f"{a.base}/manifest.json?{int(time.time())}", headers={"User-Agent": "bdx-search"})
            return json.load(urllib.request.urlopen(rq, timeout=30))
        except OSError:
            if i == 3:
                raise
            time.sleep(1)
mf = fetch_manifest()
segs = mf["segments"]
pool = ThreadPoolExecutor(len(segs) or 1)
rems = [HttpRemote(f"{a.base}/{s['id']}", threads=12) for s in segs]
cls = list(pool.map(Client, rems))
print(f"индекс: {mf['ndocs']:,} групп файлов, {mf['ntorrents']:,} раздач в {len(segs)} сегментах; "
      f"обновлён {time.strftime('%H:%M', time.localtime(mf['updated']))}; загрузка {time.time() - t:.2f} с".replace(",", " "))

def run(q):
    prefix = q.endswith("*"); q = q.rstrip("*").strip()
    if not q:
        return
    before = [(r.rounds, r.reqs, r.bytes) for r in rems]; t = time.time()
    outs = list(pool.map(lambda c: c.search(q, prefix=prefix, k=a.k), cls)); dt = time.time() - t
    rounds = max(r.rounds - b[0] for r, b in zip(rems, before)); reqs = sum(r.reqs - b[1] for r, b in zip(rems, before))
    kb = sum(r.bytes - b[2] for r, b in zip(rems, before)) / 1024
    best = {}
    for si, (res, _) in enumerate(outs):
        for r in res:
            key = (r[3], r[1]); rank = (r[5], -r[0])
            if key not in best or rank < best[key][0]:
                best[key] = (rank, si, r)
    res = sorted(best.values(), key=lambda x: x[0])[:a.k]
    print(f"\n{len(res)} результатов за {dt * 1000:.0f} мс: раундов {rounds}, запросов {reqs}, {kb:.0f} КБ")
    hs = {}
    for _, si, r in res:  # infohash of the first torrent of each result (one extra read, not part of the search)
        tid = r[2][0][0]
        if (si, tid) not in hs:
            hs[(si, tid)] = rems[si].round([(cls[si].root["tors"], tid * 20, 20)])[0]
    for i, (_, si, (score, size, refs, fname, tname, tier)) in enumerate(res, 1):
        mark = " " if tier == 0 else ("~" if tier < 10 else "-")
        print(f"{i:2}.{mark}{fname[:70]:70} {human(size):>9}  пиров~{score:<5} раздач {len(refs)}")
        print(f"     в раздаче: {tname[:60]}  magnet:?xt=urn:btih:{hs[(si, refs[0][0])].hex()}&so={refs[0][1]}")

if a.query:
    run(" ".join(a.query))
else:
    print("Запрос (окончание * — поиск по префиксу, пустая строка — выход):")
    while True:
        try:
            q = input("> ")
        except EOFError:
            break
        if not q.strip():
            break
        run(q)
