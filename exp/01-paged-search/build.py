"""Build an SQLite FTS5 index from torrents.csv for paged-read experiments."""
import argparse, csv, os, sys, time
import apsw

p = argparse.ArgumentParser()
p.add_argument("--csv", required=True)
p.add_argument("--out", required=True)
p.add_argument("--page-size", type=int, default=4096)
p.add_argument("--tokenize", default="unicode61 remove_diacritics 2")
a = p.parse_args()

t0 = time.time()
if os.path.exists(a.out):
    os.remove(a.out)
c = apsw.Connection(a.out)
c.execute(f"pragma page_size={a.page_size}; pragma journal_mode=off; pragma synchronous=off;")
c.execute("create table t(id integer primary key, infohash text, name text, size integer, seeders integer)")
c.execute(f"create virtual table f using fts5(name, content='t', content_rowid='id', tokenize='{a.tokenize}')")

csv.field_size_limit(10**8)
def rows():
    with open(a.csv, newline="", encoding="utf-8", errors="replace") as fh:
        r = csv.reader(fh)
        next(r)
        for rec in r:
            if len(rec) < 5:
                continue
            ih, name, size, _created, seeders = rec[:5]
            try:
                yield ih, name, int(size or 0), int(seeders or 0)
            except ValueError:
                continue

with c:
    c.executemany("insert into t(infohash,name,size,seeders) values(?,?,?,?)", rows())
with c:
    c.execute("insert into f(rowid, name) select id, replace(replace(name,'.',' '),'_',' ') from t")
    c.execute("insert into f(f) values('optimize')")
c.execute("vacuum")
n = c.execute("select count(*) from t").fetchone()[0]
c.close()
print(f"built {a.out}: rows={n} page_size={a.page_size} size={os.path.getsize(a.out)/1e6:.1f}MB in {time.time()-t0:.1f}s")
