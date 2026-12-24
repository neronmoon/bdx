"""Compare parity outputs (OUT/rs.txt, OUT/py.txt + .err timings); exit 1 on any FAIL."""
import sys
from itertools import groupby

def load(p):
    segs, res, q = None, {}, None
    for line in open(p, encoding="utf-8"):
        line = line.rstrip("\n")
        if line.startswith("@ segments "):
            segs = line[11:].split(",")
        elif line.startswith("# "):
            q = line[2:]; res[q] = []
        elif q is not None:
            res[q].append(line)
    return segs, res

def times(p):
    out = {}
    for line in open(p, encoding="utf-8"):
        f = line.rstrip("\n").split("\t")
        if f[0] == "TIME":
            out[f[1]] = f[2:6]
        elif f[0] == "OPEN":
            out[None] = f[1:]
    return out

def groups(lines):
    """Runs of hits with the same merge rank as far as the output shows it: (fuzzy, peers)."""
    key = lambda l: (l.split("\t")[5], l.split("\t")[2])
    return [(k, sorted(g)) for k, g in groupby(lines, key)]

d = sys.argv[1]
sr, rs = load(f"{d}/rs.txt"); sp, py = load(f"{d}/py.txt")
tr, tp = times(f"{d}/rs.err"), times(f"{d}/py.err")
if sr != sp:
    print(f"NOTE segments differ: only rust {sorted(set(sr) - set(sp))}, only python {sorted(set(sp) - set(sr))}")
print(f"open ms: rust {tr[None][0]}  python {tp[None][0]}")
print(f"{'result':6} {'query':34} {'hits':>5} {'rs ms':>6} {'py ms':>6} {'rs rnd/req/KB':>15} {'py rnd/req/KB':>15}")
fails = 0
for q in py:
    a, b = rs.get(q), py[q]
    if a == b:
        st = "PASS"
    elif a is not None and len(a) == len(b) and groups(a)[:-1] == groups(b)[:-1] and \
            [k for k, _ in groups(a)] == [k for k, _ in groups(b)]:
        st = "PASS~" if groups(a)[-1] == groups(b)[-1] else "PASS~k"  # ~k: the tied group cut at k differs
    else:
        st = "FAIL"; fails += 1
    r, p = tr.get(q, ["?"] * 4), tp.get(q, ["?"] * 4)
    print(f"{st:6} {q[:34]:34} {len(b):5} {r[0]:>6} {p[0]:>6} {'/'.join(r[1:]):>15} {'/'.join(p[1:]):>15}")
    if st == "FAIL":
        sa, sb = set(a or []), set(b)
        for l in b:
            if l not in sa:
                print("   - py only:", l[:150])
        for l in a or []:
            if l not in sb:
                print("   + rs only:", l[:150])
print(f"{len(py) - fails}/{len(py)} PASS")
sys.exit(1 if fails else 0)
