"""Measure how many reads / round trips an FTS5 query needs when the DB is read page by page.

Every read SQLite makes goes through a counting VFS. A 'round trip' merges reads that are
adjacent to the previous one (what a range-request client with readahead would do).
Latency estimate = round trips x RTT (pessimistic: dependent reads are sequential).
"""
import argparse, json, random, re, statistics, sys, time
import apsw

class CountVFS(apsw.VFS):
    def __init__(self):
        self.reads = []
        super().__init__("count", "")
    def xOpen(self, name, flags):
        return CountFile(self, name, flags)

class CountFile(apsw.VFSFile):
    def __init__(self, vfs, name, flags):
        self._vfs = vfs
        super().__init__("", name, flags)
    def xRead(self, amount, offset):
        self._vfs.reads.append((offset, amount))
        return super().xRead(amount, offset)

def round_trips(reads):
    rt, prev_end = 0, None
    for off, amt in reads:
        if prev_end is None or off != prev_end:
            rt += 1
        prev_end = off + amt
    return rt

def pct(xs, q):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(q * len(xs)))]

p = argparse.ArgumentParser()
p.add_argument("--db", required=True)
p.add_argument("--n", type=int, default=300)
p.add_argument("--seed", type=int, default=1)
p.add_argument("--mode", choices=["rank", "norank"], default="rank")
p.add_argument("--rtt-http", type=float, default=0.05)
p.add_argument("--rtt-torrent", type=float, default=0.3)
p.add_argument("--json", action="store_true")
p.add_argument("--row", action="store_true", help="one table row (used by run.sh)")
a = p.parse_args()

vfs = CountVFS()
src = apsw.Connection(a.db, flags=apsw.SQLITE_OPEN_READONLY)
page = src.execute("pragma page_size").fetchone()[0]
maxid = src.execute("select max(id) from t").fetchone()[0]
rnd = random.Random(a.seed)
queries = []
while len(queries) < a.n:
    rid = rnd.randint(1, maxid)
    row = src.execute("select infohash, name from t where id=?", (rid,)).fetchone()
    if not row:
        continue
    toks = [w for w in re.findall(r"\w+", row[1].lower()) if len(w) >= 3 and not w.isdigit()]
    if len(toks) < 2:
        continue
    q = rnd.sample(toks, 2)
    queries.append((row[0], " ".join(f'"{w}"' for w in q)))
src.close()

order = "order by rank" if a.mode == "rank" else ""
sql = f"select t.infohash from f join t on t.id = f.rowid where f match ? {order} limit 20"

def run(conn, q):
    vfs.reads.clear()
    t0 = time.perf_counter()
    res = [r[0] for r in conn.execute(sql, (q,))]
    return res, list(vfs.reads), time.perf_counter() - t0

cold = []
for ih, q in queries:
    conn = apsw.Connection(a.db, flags=apsw.SQLITE_OPEN_READONLY, vfs="count")
    res, reads, dt = run(conn, q)
    conn.close()
    pages = {off // page for off, _ in reads}
    cold.append(dict(reads=len(reads), rt=round_trips(reads), pages=len(pages),
                     kb=sum(x for _, x in reads) / 1024, hit=ih in res, local_ms=dt * 1000))

conn = apsw.Connection(a.db, flags=apsw.SQLITE_OPEN_READONLY, vfs="count")
conn.execute("pragma cache_size=-65536")
warm = []
for i, (ih, q) in enumerate(queries):
    _, reads, _ = run(conn, q)
    if i >= 50:
        warm.append(round_trips(reads))
conn.close()

rts = [c["rt"] for c in cold]
kbs = [c["kb"] for c in cold]
out = dict(
    db=a.db, page_size=page, mode=a.mode, n=len(cold),
    rt_p50=pct(rts, .5), rt_p95=pct(rts, .95), rt_max=max(rts),
    kb_p50=round(pct(kbs, .5), 1), kb_p95=round(pct(kbs, .95), 1),
    est_http_p50_s=round(pct(rts, .5) * a.rtt_http, 2), est_http_p95_s=round(pct(rts, .95) * a.rtt_http, 2),
    est_torrent_p50_s=round(pct(rts, .5) * a.rtt_torrent, 2), est_torrent_p95_s=round(pct(rts, .95) * a.rtt_torrent, 2),
    warm_rt_mean=round(statistics.mean(warm), 1) if warm else None,
    recall20=round(sum(c["hit"] for c in cold) / len(cold), 3),
    local_ms_p50=round(pct([c["local_ms"] for c in cold], .5), 2),
)
out["pass"] = out["rt_p50"] <= 10 and out["est_torrent_p95_s"] <= 3
if a.row:
    print(f"{page:<8} {a.mode:<7} {out['rt_p50']:6} {out['rt_p95']:6} {out['kb_p50']:7} {out['est_http_p95_s']:8} "
          f"{out['est_torrent_p50_s']:9} {out['est_torrent_p95_s']:9} {str(out['warm_rt_mean']):>6} {out['recall20']:6} "
          f"{'PASS' if out['pass'] else 'FAIL':>5}")
elif a.json:
    print(json.dumps(out))
else:
    for k, v in out.items():
        print(f"{k:18} {v}")
