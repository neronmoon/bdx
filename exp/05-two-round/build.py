"""Builds the two-round index from a JSONL.gz dump ({ih, name, seeders, files}).

Pipeline (external sort, bounded memory):
  1. files -> groups.txt (one line per file >= min size)          sort by (name, size)
  2. groups -> docs.txt (one line per group, score = sum seeders+1) sort by score desc  => docid = rank
  3. docs -> docs.bin (records) + postings.txt (term, docid)       sort by (term, docid)
  4. postings -> main entries (inline records), deep regions, freq dictionary, deletion keys, prefix keys
  5. entries -> hash buckets, packed into shard files; root.json holds bucket size tables.
Output files: main-*.bin, deep-*.bin, del-*.bin, pre-*.bin, tors.bin, zdict.bin, freq.bin, root.json;
docs.bin/docs.idx are local-only (query generation for the benchmark).
"""
import argparse, gzip, json, mmap, os, struct, subprocess, sys, time, zlib
from array import array
here = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, here); sys.path.insert(0, os.path.join(here, "..", "04-r2-segments"))
from common import *
from seglib import build_zdict

p = argparse.ArgumentParser()
p.add_argument("--dump", required=True); p.add_argument("--out", required=True); p.add_argument("--tmp", required=True)
p.add_argument("--deep", type=int, default=20000, help="records kept per term after the inline head")
p.add_argument("--codec", choices=("zstd", "zlib"), default="zstd", help="zstd: trained dictionaries for records and aux buckets")
p.add_argument("--zlevel", type=int, default=19, help="zstd level (decompression speed does not depend on it)")
p.add_argument("--main-kb", type=float, default=8); p.add_argument("--aux-kb", type=float, default=1.5)
p.add_argument("--shard-mb", type=int, default=240); p.add_argument("--min-size", type=int, default=256 << 10)
p.add_argument("--sort-mem", default="3G")
p.add_argument("--max-files", type=int, default=0, help="index at most this many files per torrent, the largest (0 = all)")
a = p.parse_args()
os.makedirs(a.out, exist_ok=True); os.makedirs(a.tmp, exist_ok=True)
T0 = time.time(); SHARD = a.shard_mb << 20
def log(*x): print(f"[{time.time() - T0:6.0f}s]", *x, flush=True)
def tmp(n): return os.path.join(a.tmp, n)
def xsort(src, dst, *keys):
    subprocess.run(["sort", "-t", "\t", *keys, "-S", a.sort_mem, "--parallel=8", "-T", a.tmp, "-o", dst, src],
                   check=True, env={**os.environ, "LC_ALL": "C"})
    os.remove(src)
def clean(s): return s.replace("\t", " ").replace("\n", " ").replace("\r", " ").replace("\x01", " ")

# zlib dictionary from the head of the dump (zstd: trained on real records after step 3)
ZL = 6 if a.codec == "zlib" else a.zlevel
if a.codec == "zlib":
    with gzip.open(a.dump, "rt", encoding="utf-8") as f:
        zdict = build_zdict(json.loads(next(f)) for _ in range(20000))
    open(os.path.join(a.out, "zdict.bin"), "wb").write(zdict)

# 1. files -> groups
ntor = nfiles = 0
with gzip.open(a.dump, "rt", encoding="utf-8") as f, open(tmp("groups.txt"), "w", encoding="utf-8") as g, \
        open(os.path.join(a.out, "tors.bin"), "wb") as tf:
    for line in f:
        t = json.loads(line); tf.write(bytes.fromhex(t["ih"])); sd = int(t.get("seeders") or 0); tname = clean(t["name"])
        files = list(enumerate(t["files"]))
        if a.max_files and len(files) > a.max_files:
            files = sorted(files, key=lambda x: -x[1][1])[:a.max_files]
        for fi, (path, size) in files:
            if size < a.min_size:
                continue
            fname = clean(path.rsplit("/", 1)[-1]); nfiles += 1
            g.write(f"{fname.lower()}\x01{size}\t{sd}\t{ntor}\t{fi}\t{fname}\t{tname}\n")
        ntor += 1
log(f"torrents={ntor} files>=min={nfiles}")
xsort(tmp("groups.txt"), tmp("groups.s"), "-k1,1")

# 2. groups -> docs (score-ordered)
MAXS = 10 ** 12; ndocs = 0
with open(tmp("groups.s"), encoding="utf-8") as f, open(tmp("docs.txt"), "w", encoding="utf-8") as d:
    key = None; rows = []
    def emit():
        global ndocs
        rows.sort(key=lambda r: -r[0]); score = sum(r[0] + 1 for r in rows)
        refs = ",".join(f"{r[1]}:{r[2]}" for r in rows[:8]); _, _, _, fname, tname, size = rows[0]
        d.write(f"{MAXS - score:013d}\t{fname}\t{tname}\t{size}\t{refs}\n"); ndocs += 1
    for line in f:
        k, sd, tid, fi, fname, tname = line.rstrip("\n").split("\t")
        if k != key:
            if rows:
                emit()
            key = k; rows = []
        rows.append((int(sd), int(tid), int(fi), fname, tname, int(k.rsplit("\x01", 1)[1])))
    if rows:
        emit()
os.remove(tmp("groups.s"))
log(f"docs={ndocs}")
xsort(tmp("docs.txt"), tmp("docs.s"), "-k1,1")

# 3. docs -> records + postings
offs = array("Q", [0]); npost = 0
with open(tmp("docs.s"), encoding="utf-8") as f, open(os.path.join(a.out, "docs.bin"), "wb") as db, \
        open(tmp("post.txt"), "w", encoding="utf-8") as pf:
    pos = 0
    for docid, line in enumerate(f):
        inv, fname, tname, size, refs = line.rstrip("\n").split("\t")
        refs = [tuple(map(int, r.split(":"))) for r in refs.split(",")]
        rec = enc_rec(MAXS - int(inv), int(size), refs, fname, tname); db.write(rec); pos += len(rec); offs.append(pos)
        ts = tokens(fname) | tokens(tname); npost += len(ts)
        pf.write("".join(f"{t}\t{docid:09d}\n" for t in ts))
os.remove(tmp("docs.s"))
with open(os.path.join(a.out, "docs.idx"), "wb") as f:
    offs.tofile(f)
log(f"postings={npost}")
if a.codec == "zstd":
    # samples: runs of score-adjacent records (as they sit in term lists), spread over the whole docs.bin
    import random
    rnd = random.Random(7); smp = []
    with open(os.path.join(a.out, "docs.bin"), "rb") as f:
        for _ in range(min(20000, max(1, ndocs // 30))):
            d0 = rnd.randrange(max(1, ndocs - 30)); f.seek(offs[d0]); smp.append(f.read(offs[min(d0 + 30, ndocs)] - offs[d0]))
    zdict = train_dict(smp, 256 << 10)
    open(os.path.join(a.out, "zdict.bin"), "wb").write(zdict)
    log(f"zstd records dict {len(zdict) >> 10}KB from {len(smp)} samples")
xsort(tmp("post.txt"), tmp("post.s"), "-k1,1", "-k2,2")

# 4. postings -> entries
dbf = open(os.path.join(a.out, "docs.bin"), "rb"); mm = mmap.mmap(dbf.fileno(), 0, access=mmap.ACCESS_READ)
def recs(ids): return b"".join(mm[offs[d]:offs[d + 1]] for d in ids)
ent = open(tmp("main.ent"), "wb"); ent_bytes = 0
deep_files = []; deep_f = None; deep_pos = 0
freq = []; nterms = 0; stats = dict(inline_recs=0, deep_recs=0, deep_bytes=0, main_bytes=0)
delf = open(tmp("del.txt"), "w", encoding="utf-8"); pref = open(tmp("pre.txt"), "w", encoding="utf-8")
def flush(term, df, ids):
    global ent_bytes, deep_f, deep_pos, nterms
    nterms += 1
    inline, deep = ids[:H_INLINE], ids[H_INLINE:]
    blob = zc(recs(inline), zdict, ZL); dfile = doff = dlen = 0
    if deep:
        dblob = zc(recs(deep), zdict, ZL)
        if deep_f is None or deep_pos + len(dblob) > SHARD:
            if deep_f: deep_f.close()
            deep_files.append(f"deep-{len(deep_files):03d}.bin"); deep_f = open(os.path.join(a.out, deep_files[-1]), "wb"); deep_pos = 0
        dfile, doff, dlen = len(deep_files), deep_pos, len(dblob); deep_f.write(dblob); deep_pos += len(dblob)
        stats["deep_bytes"] += len(dblob)
    e = enc_main(term, df, len(inline), len(deep), dfile, doff, dlen, blob)
    ent.write(struct.pack("<QI", h64(term), len(e))); ent.write(e); ent_bytes += len(e)
    stats["inline_recs"] += len(inline); stats["deep_recs"] += len(deep)
    if df > H_INLINE:
        freq.append((term, df))
    tail = f"\t{df:010d}\t{term}\t{dfile}\t{doff}\t{dlen}\n"
    if fuzzy_ok(term) and not term.isdigit():
        # symmetric delete keys: depth 2 for terms that a 5+ letter query may reach with 2 edits, else 1
        delf.write("".join(k + tail for k in deletes_upto(term, 2 if len(term) >= 4 else 1) if len(k) >= 2))
    if len(term) >= 4:
        keys = set()
        for L in range(3, min(len(term) - 1, PRE_MAX) + 1):
            keys.add(term[:L])
            if L >= 4:
                keys |= deletes(term[:L])  # one typo inside the typed prefix
        pref.write("".join(k + tail for k in keys if len(k) >= 3))
cap = H_INLINE + a.deep
with open(tmp("post.s"), encoding="utf-8") as f:
    cur = None; ids = []; df = 0
    for line in f:
        term, d = line.split("\t")
        if term != cur:
            if cur is not None:
                flush(cur, df, ids)
            cur = term; ids = []; df = 0
        df += 1
        if df <= cap:
            ids.append(int(d))
    if cur is not None:
        flush(cur, df, ids)
ent.close(); delf.close(); pref.close()
if deep_f: deep_f.close()
os.remove(tmp("post.s"))
log(f"terms={nterms} freq(df>{H_INLINE})={len(freq)} inline_recs={stats['inline_recs']} deep_recs={stats['deep_recs']}")
freq.sort(key=lambda x: -x[1])
open(os.path.join(a.out, "freq.bin"), "wb").write(zlib.compress("".join(f"{t}\t{d}\n" for t, d in freq).encode(), 9))

def aux_entries(src, top, desc):
    """Sorted 'key\tdf\tterm' lines -> aux entries file (hash, len, bytes)."""
    xsort(src, src + ".s", "-k1,1", "-k2,2r")
    out = open(src + ".ent", "wb"); total = 0; key = None; items = []
    def emit():
        nonlocal total
        e = enc_aux(key, items[:top]); out.write(struct.pack("<QI", h64(key), len(e))); out.write(e); total += len(e)
    with open(src + ".s", encoding="utf-8") as f:
        for line in f:
            k, df, t, f1, f2, f3 = line.rstrip("\n").split("\t")
            if k != key:
                if key is not None:
                    emit()
                key = k; items = []
            items.append((t, int(df), int(f1), int(f2), int(f3)))
        if key is not None:
            emit()
    out.close(); os.remove(src + ".s")
    return src + ".ent", total

def write_buckets(entpath, total, target, kind, compress):
    """Hash entries into B buckets (B = total/target), lay buckets out in order across shard files."""
    B = max(1, int(total // target)); nparts = min(64, B)
    parts = [open(tmp(f"{kind}.p{i}"), "wb") for i in range(nparts)]
    with open(entpath, "rb") as f:
        while True:
            hd = f.read(12)
            if not hd:
                break
            h, ln = struct.unpack("<QI", hd); e = f.read(ln); b = h % B
            parts[b * nparts // B].write(struct.pack("<II", b, ln)); parts[b * nparts // B].write(e)
    for x in parts: x.close()
    os.remove(entpath)
    adict = None
    if compress and a.codec == "zstd":
        # aux buckets are small (~1.5KB): a trained dictionary is what makes them compress
        import random
        smp = []; rnd = random.Random(7)
        for i in rnd.sample(range(nparts), min(nparts, 8)):
            with open(tmp(f"{kind}.p{i}"), "rb") as f:
                data = f.read(); j = 0; bk = {}
            while j < len(data):
                b, ln = struct.unpack_from("<II", data, j); j += 8; bk.setdefault(b, []).append(data[j:j + ln]); j += ln
            smp += [b"".join(v) for v in bk.values()]
        smp = rnd.sample(smp, min(len(smp), 20000)); adict = train_dict(smp, 64 << 10)
        open(os.path.join(a.out, f"{kind}-dict.bin"), "wb").write(adict)
    sizes = [0] * B; shards = []; sf = None; spos = 0; b0 = 0; nbytes = 0
    for i in range(nparts):
        buckets = {}
        with open(tmp(f"{kind}.p{i}"), "rb") as f:
            data = f.read()
        os.remove(tmp(f"{kind}.p{i}")); j = 0
        while j < len(data):
            b, ln = struct.unpack_from("<II", data, j); j += 8
            buckets.setdefault(b, []).append(data[j:j + ln]); j += ln
        b1 = b0
        while b1 < B and b1 * nparts // B == i:
            b1 += 1
        for b in range(b0, b1):
            if b not in buckets:
                continue
            blob = b"".join(buckets[b])
            if compress:
                blob = zc(blob, adict, ZL) if adict else zlib.compress(blob, 9)
            if sf is None or spos + len(blob) > SHARD:
                if sf: sf.close()
                shards.append([b, f"{kind}-{len(shards):03d}.bin"]); sf = open(os.path.join(a.out, shards[-1][1]), "wb"); spos = 0
            sf.write(blob); spos += len(blob); sizes[b] = len(blob); nbytes += len(blob)
        b0 = b1
    if sf: sf.close()
    log(f"{kind}: buckets={B} bytes={nbytes / 1e6:.1f}MB avg={nbytes / B / 1e3:.1f}KB max={max(sizes) / 1e3:.1f}KB shards={len(shards)}")
    r = {"B": B, "sizes": pack_sizes(sizes), "shards": shards, "bytes": nbytes}
    if adict:
        r["dict"] = f"{kind}-dict.bin"
    return r

root = {"fmt": 5, "codec": a.codec, "H": H_INLINE, "deep_cap": a.deep, "ndocs": ndocs, "ntorrents": ntor, "nterms": nterms, "nfreq": len(freq),
        "postings": npost, "zdict": "zdict.bin", "freq": "freq.bin", "tors": "tors.bin", "deep": deep_files,
        "deep_bytes": stats["deep_bytes"], "inline_recs": stats["inline_recs"], "deep_recs": stats["deep_recs"]}
root["main"] = write_buckets(tmp("main.ent"), ent_bytes, a.main_kb * 1000, "main", False)
e, tot = aux_entries(tmp("del.txt"), DEL_TOP, True); root["del"] = write_buckets(e, tot, a.aux_kb * 1000, "del", True)
e, tot = aux_entries(tmp("pre.txt"), PRE_TOP, True); root["pre"] = write_buckets(e, tot, a.aux_kb * 1000, "pre", True)
json.dump(root, open(os.path.join(a.out, "root.json"), "w"))
sz = {n: os.path.getsize(os.path.join(a.out, n)) for n in os.listdir(a.out)}
pub = {n: s for n, s in sz.items() if not n.startswith("docs.")}
log(f"done: public files={len(pub)} bytes={sum(pub.values()) / 1e6:.1f}MB "
    f"(main {root['main']['bytes'] / 1e6:.0f} deep {root['deep_bytes'] / 1e6:.0f} del {root['del']['bytes'] / 1e6:.0f} "
    f"pre {root['pre']['bytes'] / 1e6:.0f} tors {sz['tors.bin'] / 1e6:.0f}) root.json={sz['root.json'] / 1e3:.0f}KB freq.bin={sz['freq.bin'] / 1e3:.0f}KB")
