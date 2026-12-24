#!/usr/bin/env python3
"""Metadata funnel from a crawler log (its SUMMARY line): python3 funnel.py LOG [META_JSONL]"""
import json, sys

t = open(sys.argv[1]).read()
d = json.loads(t[t.rindex('{"SUMMARY"'):].splitlines()[0])["SUMMARY"]
p, tr = d["peer"], d.get("trap") or {}
ih = d["unique_ih"]
pct = lambda a, b: f"{100 * a / b:.1f}%" if b else "-"
print(f"secs {d['secs']}  pps {d['pps']}  cpu_s {d['cpu_s']}")
print(f"ih {ih}  lookups {d['lk']}  with peers {d['lk_peers']} ({pct(d['lk_peers'], ih)})")
print(f"jobs started {d['meta_started']}  dropped {d['meta_dropped']}  all-dead {d.get('meta_all_dead', 0)}")
print(f"dials {p['attempts']}  fail {p['conn_fail']}  wait {p['dial_wait']}  skip-dead {p.get('dial_skip_dead', 0)}")
print(f"ok tcp {p['ok_tcp']}  utp {p['ok_utp']}  v6 {p.get('ok_v6', 0)}  mse {p['ok_mse']}")
print(f"announce sent {d.get('ann_sent', 0)}  ok {d.get('ann_ok', 0)}")
if tr:
    print(f"trap in tcp {tr['in_tcp']} utp {tr['in_utp']}  busy {tr['in_busy']}  spam {tr.get('in_spam', 0)}  hs {tr['in_hs']}  ok {tr['in_ok']}")
print(f"META {d['meta_ok']}  = {pct(d['meta_ok'], ih)} of ih, {pct(d['meta_ok'], d['lk_peers'])} of swarms with peers, {d['meta_per_s']}/s")
if len(sys.argv) > 2:
    via = {}
    for l in open(sys.argv[2]):
        v = json.loads(l).get("via", "?"); via[v] = via.get(v, 0) + 1
    print("by source", via)
