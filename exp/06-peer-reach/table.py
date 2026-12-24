#!/usr/bin/python3
"""Summarises ab.sh runs in DIR: mean per config of the crawler SUMMARY funnel. Usage: table.py DIR"""
import glob, json, os, sys
from collections import defaultdict

d = sys.argv[1]
runs = defaultdict(list)
for f in sorted(glob.glob(os.path.join(d, "*-*.json"))):
    try:
        s = json.loads(open(f).read().strip().splitlines()[-1])["SUMMARY"]
    except Exception:
        continue
    runs[os.path.basename(f).rsplit("-", 1)[0]].append(s)

def row(ss):
    m = lambda k: sum(s[k] for s in ss) / len(ss)
    p = lambda k: sum(s["peer"][k] for s in ss) / len(ss)
    lk = max(m("lk"), 1)
    att = max(p("attempts"), 1)
    started = max(m("meta_started"), 1)
    conns = max(p("conn_tcp") + p("conn_utp"), 1)
    return [len(ss), f"{m('ih_per_s')/1000:.1f}k", f"{m('lk'):.0f}", f"{100*m('lk_peers')/lk:.0f}%",
            f"{100*m('lk_near_only')/lk:.1f}%", f"{m('lk_peer_sum')/max(m('lk_peers'),1):.1f}",
            f"{100*(p('conn_tcp')+p('conn_utp'))/att:.0f}%", f"{100*p('conn_utp')/conns:.0f}%",
            f"{100*m('meta_ok')/started:.1f}%", f"{p('ok_utp'):.0f}", f"{p('ok_pex'):.0f}",
            f"{p('hp_rdv'):.0f}/{p('hp_connect'):.0f}/{p('hp_ok'):.0f}", f"{p('ok_mse') if 'ok_mse' in ss[0]['peer'] else 0:.0f}", f"{p('ok_wt') if 'ok_wt' in ss[0]['peer'] else 0:.0f}", f"{m('meta_dropped'):.0f}", f"{m('meta_per_s'):.1f}", f"{m('sent')/max(m('secs'),1)/1000:.1f}k",
            f"{100*m('cpu_s')/max(m('secs'),1):.0f}%" if ss[0].get('cpu_s') is not None else "—"]

hdr = ["config", "runs", "ih/s", "lookups", "with peers", "near only", "peers/lookup", "dial ok", "of them uTP",
       "meta/job", "ok uTP", "ok PEX", "hp rdv/conn/ok", "ok MSE", "ok WT", "dropped", "meta/s", "DHT pkt/s", "CPU"]
print("| " + " | ".join(hdr) + " |")
print("|" + "---|" * len(hdr))
for k, ss in runs.items():
    print("| " + " | ".join([k] + [str(x) for x in row(ss)]) + " |")
