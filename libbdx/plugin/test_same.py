"""The Python reader against the Rust one: test_same.py SEGMENT ANSWERS (made by bdx-index answers)"""
import json, os, sys, time
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))
import bdxindex

here = os.path.dirname(os.path.abspath(__file__))
ix = bdxindex.open_folder(sys.argv[1], open(os.path.join(here, "../index/dict/1.bin"), "rb").read())
bad, n, ms, slow = 0, 0, [], []
for line in open(sys.argv[2], encoding="utf-8"):
    q, more, rounds, reads, hits = json.loads(line)
    t = time.perf_counter()
    got, m = ix.find(bdxindex.numbered(q) or q, budget=1 << 30)
    ms.append((time.perf_counter() - t) * 1000)
    slow.append((ms[-1], q, ix.rounds, ix.reads))
    n += 1
    same = [[h["ih"].hex(), h["name"], h["peers"], h["size"], h["time"], [[f["no"], f["path"], f["size"]] for f in h["files"]]] for h in got] == hits and m == more
    if not same or (ix.rounds, ix.reads) != (rounds, reads):
        bad += not same
        if bad < 6: print("DIFFERS" if not same else "other reads", repr(q), len(got), len(hits), m, more, (ix.rounds, ix.reads), (rounds, reads))
ms.sort()
print(f"queries {n} different {bad}; ms p50 {ms[n // 2]:.1f} p95 {ms[n * 95 // 100]:.1f} max {ms[-1]:.0f}", sorted(slow)[-2:])
print("FAIL" if bad else "PASS")
sys.exit(bad > 0)
