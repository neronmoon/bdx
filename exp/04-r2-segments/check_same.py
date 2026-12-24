"""Checks that two builds of the same dump return the same results (name, size, score) for the same queries."""
import json, os, random, sys
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from seglib import Segment, search, query_tokens
from bench_seg_lib import load_local, pick_queries

a_dir, b_dir, n = sys.argv[1], sys.argv[2], int(sys.argv[3]) if len(sys.argv) > 3 else 200
A, B = load_local(a_dir), load_local(b_dir)
qs = pick_queries(*A, n, seed=3)
same = 0
for _, q in qs:
    ra = [(h["name"], h["size"], h["score"]) for h in search(A[0], A[2], q, zdict=A[1])]
    rb = [(h["name"], h["size"], h["score"]) for h in search(B[0], B[2], q, zdict=B[1])]
    same += ra == rb
print(f"same results: {same}/{len(qs)}  {'PASS' if same == len(qs) else 'FAIL'}")
