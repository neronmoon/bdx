"""bdx — search files in public torrents (live index at bdx.balc.one).

  bdx                      interactive: type a query; then  o N  opens result N in the torrent client,
                           c N  copies its magnet link, m N  prints it; an empty line quits
  bdx linkin park          one search and exit
  bdx --base URL ...       another index (default https://bdx.balc.one/live)
A query ending with '*' is a prefix search (search as you type), e.g.  linkin pa*
All index segments are searched at the same time, so a search takes at most 2 network rounds.
"""
import argparse, json, os, subprocess, sys, time, urllib.parse, urllib.request
from concurrent.futures import ThreadPoolExecutor
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from index import Index, TRACKERS, human, ago, magnet

p = argparse.ArgumentParser(description="search files in public torrents")
p.add_argument("query", nargs="*")
p.add_argument("--base", default="https://bdx.balc.one/live")
p.add_argument("-k", type=int, default=20, help="results to show")
a = p.parse_args()

def show(res, stat):
    print(f"\n{len(res)} результатов за {stat['ms']:.0f} мс ({stat['rounds']} раунда, {stat['reqs']} запросов, {stat['kb']:.0f} КБ)")
    for i, r in enumerate(res, 1):
        mark = "~" if r["fuzzy"] else " "
        print(f"{i:2}.{mark}{r['name'][:72]:72} {human(r['size']):>9}  пиров~{r['peers']:<4} раздач {len(r['torrents'])}")
        print(f"      {r['torrent'][:90]}")

idx = Index(a.base)
mf = idx.mf
print(f"bdx: {mf['ndocs']:,} файлов в {mf['ntorrents']:,} раздачах, обновлено {ago(mf['updated'])}".replace(",", " "))
if a.query:
    show(*idx.search(" ".join(a.query), a.k)); sys.exit(0)

last = []
print("запрос; o N — открыть в торрент-клиенте, c N — скопировать magnet, m N — показать magnet; пустая строка — выход")
while True:
    try:
        line = input("> ").strip()
    except EOFError:
        break
    if not line:
        break
    cmd = line.split()
    if len(cmd) == 2 and cmd[0] in ("o", "c", "m") and cmd[1].isdigit():
        n = int(cmd[1])
        if not 1 <= n <= len(last):
            print("нет такого номера"); continue
        mg = magnet(last[n - 1])
        if cmd[0] == "o":
            subprocess.Popen(["xdg-open", mg], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL); print("открываю")
        elif cmd[0] == "c":
            subprocess.run(["wl-copy", mg]); print("magnet скопирован")
        else:
            print(mg)
        continue
    last, stat = idx.search(line, a.k)
    show(last, stat)
