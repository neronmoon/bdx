"""Benchmark of the two-round index: rounds, requests, bytes, latency, hit@20 for exact / typo / prefix queries.

Queries come from random file groups of the local build (docs.bin): two words of the file name.
  exact  - the two words as they are;
  typo   - one word (>= 5 letters) gets one random edit (substitute / insert / delete / swap);
  prefix - the second word is cut to a random prefix (>= 3 letters), search-as-you-type.
Hit = the source group (name + size) is in the top 20.
Without --base: local reads + latency model (rounds x RTT + bytes / bandwidth + client CPU).
"""
import argparse, os, random, statistics, sys, time
from array import array
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from common import *
from client import Client, LocalRemote, HttpRemote

p = argparse.ArgumentParser()
p.add_argument("--idx", required=True); p.add_argument("--base")
p.add_argument("--n", type=int, default=100); p.add_argument("--seed", type=int, default=1)
p.add_argument("--rtt", type=float, default=0.3); p.add_argument("--bw", type=float, default=5e6)
p.add_argument("--types", default="exact,typo,typo2,extra,prefix,prefixtypo"); p.add_argument("-v", action="store_true")
p.add_argument("--oracle", action="store_true", help="compare with the true top-20 by a full scan of all groups (slow)")
a = p.parse_args()

offs = array("Q"); offs.frombytes(open(os.path.join(a.idx, "docs.idx"), "rb").read())
dbin = open(os.path.join(a.idx, "docs.bin"), "rb")
def doc(d):
    dbin.seek(offs[d]); return next(iter_recs(dbin.read(offs[d + 1] - offs[d])))
LAT = "abcdefghijklmnopqrstuvwxyz"; CYRL = "абвгдежзийклмнопрстуфхцчшщъыьэюя"
def typo(w, rnd):
    al = CYRL if any(c in CYRL for c in w) else LAT
    while True:
        i = rnd.randrange(len(w)); op = rnd.choice("sidt")
        if op == "s": x = w[:i] + rnd.choice(al) + w[i + 1:]
        elif op == "i": x = w[:i] + rnd.choice(al) + w[i:]
        elif op == "d": x = w[:i] + w[i + 1:]
        else:
            if i == len(w) - 1: continue
            x = w[:i] + w[i + 1] + w[i] + w[i + 2:]
        if x != w: return x
def gen(kind, n, rnd):
    out = []
    while len(out) < n:
        d = rnd.randrange(len(offs) - 1); s, z, refs, fn, tn = doc(d)
        ws = [w for w in dict.fromkeys(words(fn)) if len(w) >= 3 and not w.isdigit()]
        if len(ws) < 2: continue
        q = rnd.sample(ws, 2); orig = list(q)
        if kind == "typo":
            j = [i for i in range(2) if len(q[i]) >= 5]
            if not j: continue
            j = rnd.choice(j); q[j] = typo(q[j], rnd)
        if kind == "typo2":
            j = [i for i in range(2) if len(q[i]) >= 6]
            if not j: continue
            j = rnd.choice(j); q[j] = typo(typo(q[j], rnd), rnd)
            if osa(orig[j], q[j], 2) != 2: continue
        if kind == "prefixtypo":
            if len(q[1]) < 6: continue
            q[1] = typo(q[1][:rnd.randrange(4, len(q[1]))], rnd)
            if len(q[1]) < 4: continue
        if kind == "extra":
            q.append("qzx" + "".join(rnd.choice(LAT) for _ in range(4)))
        if kind == "prefix":
            if len(q[1]) < 4: continue
            q[1] = q[1][:rnd.randrange(3, len(q[1]))]
        out.append((" ".join(q), (fn, z), orig))
    return out

ORA = None
if a.oracle:
    t0 = time.time(); ORA = []
    for d in range(len(offs) - 1):
        s, z, refs, fn, tn = doc(d); ft = tokens(fn)
        ORA.append((" " + " ".join(ft | tokens(tn)) + " ", s, fn, z, " " + " ".join(ft) + " "))
    print(f"oracle: {len(ORA)} groups loaded in {time.time() - t0:.0f}s")
def oracle(qwords, prefix, k=20):
    """True top-k: groups (in score order) whose tokens contain every word (or its transliteration)."""
    conds = []
    for i, w in enumerate(qwords):
        alts = {w} | ({translit(w)} if translit(w) else set())
        conds.append((" " + w, True) if prefix and i == len(qwords) - 1 else (tuple(" " + x + " " for x in alts), False))
    out = []
    for s, sc, fn, z, fs in ORA:
        if all((c in s) if pre else any(x in s for x in c) for c, pre in conds):
            attr = sum(1 for c, pre in conds if not ((c in fs) if pre else any(x in fs for x in c)))
            out.append((attr, -sc, fn, z))
            if attr == 0 and sum(1 for o in out if o[0] == 0) >= k:
                break  # groups come in popularity order: k file-name matches are the top
    return [(fn, z) for _, _, fn, z in sorted(out)[:k]]
rem = HttpRemote(a.base) if a.base else LocalRemote(a.idx)
t0 = time.time(); cl = Client(rem); load = time.time() - t0
rb = rem.bytes; mode = "http" if a.base else f"model rtt={a.rtt * 1000:.0f}ms bw={a.bw / 1e6:.0f}MB/s"
print(f"{mode}  load: {rb / 1e3:.0f}KB in {load:.2f}s (root+zdict, cached by client)  docs={cl.root['ndocs']}")
rnd = random.Random(a.seed)
for kind in a.types.split(","):
    rows = []
    for q, target, orig in gen(kind, a.n, rnd):
        r0, q0, b0 = rem.rounds, rem.reqs, rem.bytes; t = time.time(); c0 = time.process_time()
        res, info = cl.search(q, prefix=kind.startswith("prefix")); wall = time.time() - t; cpu = time.process_time() - c0
        rounds, reqs, nb = rem.rounds - r0, rem.reqs - q0, rem.bytes - b0
        lat = wall if a.base else rounds * a.rtt + nb / a.bw + cpu
        got = [(r[3], r[1]) for r in res]; hit = target in got
        rec = None
        if ORA is not None:
            if kind == "prefixtypo":
                truth = oracle([orig[0], orig[1][:len(q.split()[1])]], True)
            else:
                truth = oracle([words(w)[0] for w in orig if words(w)] if kind != "prefix" else words(q), kind == "prefix")
            rec = len(set(truth) & set(got)) / len(truth) if truth else 1.0
        rows.append((lat, rounds, reqs, nb, hit, info.get("exact"), cpu, rec))
        if a.v:
            print(f"  {kind:6} {q[:40]:40} orig={' '.join(orig)[:30]:30} rec={rec if rec is None else round(rec, 2)} {lat:5.2f}s r={rounds} req={reqs:3} {nb / 1e3:6.0f}KB cpu={cpu * 1000:4.0f}ms hit={int(hit)} top={res[0][3][:40] if res else '-'}")
    L = sorted(r[0] for r in rows); n = len(rows)
    hist = {k: sum(1 for r in rows if r[1] == k) for k in sorted({r[1] for r in rows})}
    print(f"{kind:6} n={n} rounds={' '.join(f'{k}:{v}' for k, v in hist.items())}  p50={L[n // 2]:.2f}s p95={L[int(n * 0.95)]:.2f}s max={L[-1]:.2f}s  "
          f"reqs p50={statistics.median(r[2] for r in rows):.0f}  KB p50={statistics.median(r[3] for r in rows) / 1e3:.0f} p95={sorted(r[3] for r in rows)[int(n * 0.95)] / 1e3:.0f}  "
          f"hit@20={sum(r[4] for r in rows) / n:.2f}  "
          + (f"recall@20 vs scan={statistics.mean(r[7] for r in rows):.2f} (=1: {sum(1 for r in rows if r[7] == 1) / n:.2f})  " if ORA is not None else "")
          + f"exact={sum(1 for r in rows if r[5]) / n:.2f}  cpu p50={statistics.median(r[6] for r in rows) * 1000:.0f}ms  "
          f"429s={rem.throttled}  {'PASS' if max(r[1] for r in rows) <= 2 else 'FAIL'}")
