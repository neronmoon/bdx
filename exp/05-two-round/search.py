"""Interactive search over the two-round index (default: the x10 test index in R2).

  .venv/bin/python exp/05-two-round/search.py              # interactive
  .venv/bin/python exp/05-two-round/search.py "linkin park"
A query ending with '*' is a prefix search (search-as-you-type), e.g.  linkin pa*
"""
import argparse, os, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from client import Client, HttpRemote, LocalRemote

p = argparse.ArgumentParser()
p.add_argument("query", nargs="*")
p.add_argument("--base", default="https://bdx.balc.one/fz-test-2600k", help="index URL or a local index dir")
p.add_argument("-k", type=int, default=20)
a = p.parse_args()

def human(n):
    for u in ("Б", "КБ", "МБ", "ГБ"):
        if n < 1024 or u == "ГБ":
            return f"{n:.0f} {u}" if u == "Б" else f"{n:.1f} {u}"
        n /= 1024

rem = LocalRemote(a.base) if os.path.isdir(a.base) else HttpRemote(a.base)
t = time.time(); cl = Client(rem)
print(f"индекс: {cl.root['ndocs']:,} групп файлов, {cl.root['ntorrents']:,} раздач; загрузка {time.time() - t:.2f} с".replace(",", " "))

def run(q):
    prefix = q.endswith("*"); q = q.rstrip("*").strip()
    if not q:
        return
    r0, n0, b0 = rem.rounds, rem.reqs, rem.bytes; t = time.time()
    res, info = cl.search(q, prefix=prefix, k=a.k); dt = time.time() - t
    note = []
    if info.get("fuzzy"):
        note.append("с исправлением опечатки")
    if info.get("missing"):
        note.append("не найдено: " + ", ".join(info["missing"]))
    if prefix:
        note.append("префикс")
    print(f"\n{len(res)} результатов за {dt * 1000:.0f} мс: раундов {rem.rounds - r0}, запросов {rem.reqs - n0}, "
          f"{(rem.bytes - b0) / 1024:.0f} КБ" + (f" ({', '.join(note)})" if note else ""))
    if not res:
        return
    # infohashes of the first torrent of each result: one extra read of tors.bin (not part of the search)
    tids = sorted({r[2][0][0] for r in res})
    hs = dict(zip(tids, rem.round([(cl.root["tors"], tid * 20, 20) for tid in tids])))
    for i, (score, size, refs, fname, tname, tier) in enumerate(res, 1):
        mark = " " if tier == 0 else ("~" if tier < 10 else "-")
        print(f"{i:2}.{mark}{fname[:70]:70} {human(size):>9}  сидов~{score:<5} раздач {len(refs)}")
        print(f"     в раздаче: {tname[:60]}  magnet:?xt=urn:btih:{hs[refs[0][0]].hex()}&so={refs[0][1]}")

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
