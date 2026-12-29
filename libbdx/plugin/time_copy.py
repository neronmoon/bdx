"""Times queries against a copy as the plugin does them, a new process for each: time_copy.py QUERIES N"""
import os, subprocess, sys, time
here = os.path.dirname(os.path.abspath(__file__))
ms, rows, bad = [], 0, 0
for q in open(sys.argv[1], encoding="utf-8").read().splitlines()[:int(sys.argv[2])]:
    t = time.perf_counter()
    r = subprocess.run([sys.executable, "-I", "-c", "import sys; sys.path.insert(0, sys.argv[1]); import bdx; bdx.bdx().search(sys.argv[2])", here, q], capture_output=True, text=True)
    ms.append((time.perf_counter() - t) * 1000)
    rows += r.stdout.count("magnet:")
    if r.stderr or r.returncode: bad += 1; print(repr(q), r.stderr.strip()[-150:]) if bad < 4 else None
    if ms[-1] > 2000: print(f"slow {ms[-1]:.0f} ms {q!r}")
ms.sort()
print(f"{len(ms)} searches, {rows} rows, failed {bad}: ms p50 {ms[len(ms) // 2]:.0f} p90 {ms[len(ms) * 9 // 10]:.0f} p95 {ms[len(ms) * 95 // 100]:.0f} max {ms[-1]:.0f}")
