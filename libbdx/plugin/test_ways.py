"""Other ways to write a query, Python against Rust: test_ways.py SEGMENT ANSWERS (made by bdx-index ways)"""
import json, os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "src"))
import bdxindex as x

here = os.path.dirname(os.path.abspath(__file__))
ix = x.open_folder(sys.argv[1], open(os.path.join(here, "../index/dict/1.bin"), "rb").read())
n = bad = some = 0
for line in open(sys.argv[2], encoding="utf-8"):
    q, one, two = json.loads(line)
    w, s = x.written(q), x.second(q, ix.near(x.doubts(q)))
    # among equally likely corrections the order is of no matter
    f = lambda v: v and [sorted(t) for t in v]
    got = f([w.any(t) for t in w.terms]), f(s and [s.any(t) for t in s.terms])
    n += 1
    some += two is not None
    if got != (f(one), f(two)):
        bad += 1
        if bad < 6: print(repr(q), got, one, two)
print(f"queries {n}, with a second question {some}, different {bad}")
print("FAIL" if bad else "PASS")
sys.exit(bad > 0)
