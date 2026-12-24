"""Dashboard data files from index_stats output and the server's health.log (exp/11-index-stats).

    python3 make_data.py <dir>   # reads <dir>/index.json, <dir>/health.log; writes <dir>/ds_*.json ({rows, meta})
"""
import json, os, re, sys
from collections import defaultdict
from datetime import datetime, timezone

d = sys.argv[1]
ix = json.load(open(os.path.join(d, "index.json")))
now = datetime.now(timezone.utc).isoformat(timespec="seconds")
src = lambda what: [{"label": "Made by", "value": "exp/11-index-stats/run.sh"}, {"label": "Input", "value": what}]

def out(name, rows, what):
    json.dump({"rows": rows, "meta": src(what)}, open(os.path.join(d, f"ds_{name}.json"), "w"), ensure_ascii=False)

T = ix["torrents"]
out("totals", [{
    "torrents": T, "files": ix["files"], "files_1m": ix["files_1m"], "files_50m": ix["files_50m"],
    "glue_torrents": ix["glue_torrents"], "glue_files": ix["glue_files"], "glue_groups": ix["glue_groups"],
    "peer_known_torrents": ix["peer_known_torrents"], "peered_torrents": ix["peered_torrents"],
    "segments": ix["segments"], "rebuilt_segments": sum(1 for s in ix["segments_detail"] if s["id"].startswith("r")),
    "at": datetime.fromtimestamp(ix["at"], timezone.utc).isoformat(timespec="seconds"),
}], "all segments of https://bdx.balc.one/live (tors.bin, peers.bin, size tables)")
order = ["2", "3-5", "6-10", "11-50", "51-255", "256+"]
out("glue_hist", [{"torrents_with_file": k, "groups": ix["glue_hist"][k]} for k in order], "size tables, files >= 50 MiB")
out("glue_top", [{"rank": i + 1, "size_mb": round(x["size"] / 2**20, 1), "torrents": x["torrents"]} for i, x in enumerate(ix["glue_top"])], "size tables, files >= 50 MiB")

hours = defaultdict(lambda: {"meta": [], "ih": [], "rss": [], "restarts": 0})
for l in open(os.path.join(d, "health.log")):
    m = re.match(r"^(\S{13})\S*Z up=\d+s meta/s=([\d.]+) ih/s=(\d+) rss=(\d+)MB", l)
    if m:
        h = hours[m[1]]; h["meta"].append(float(m[2])); h["ih"].append(int(m[3])); h["rss"].append(int(m[4]))
    m = re.match(r"^(\S{13})\S*Z RESTART", l)
    if m: hours[m[1]]["restarts"] += 1
rows = []
for k in sorted(hours):
    h = hours[k]
    if not h["meta"]: continue
    meta, ih = sum(h["meta"]) / len(h["meta"]), sum(h["ih"]) / len(h["ih"])
    rows.append({"hour": k + ":00:00Z", "meta_per_s": round(meta, 1), "ih_per_s": round(ih), "meta_pct": round(100 * meta / ih, 1) if ih else None,
                 "rss_mb_max": max(h["rss"]), "restarts": h["restarts"]})
out("crawler_hourly", rows, "health.log on the crawler server (one line a minute, hourly means)")

base = sum(s["ntorrents"] for s in ix["segments_detail"] if not s["t1"])
growth = defaultdict(int)
for s in ix["segments_detail"]:
    if s["t1"]: growth[datetime.fromtimestamp(s["t1"], timezone.utc).strftime("%Y-%m-%dT%H:00:00Z")] += s["ntorrents"]
acc, g = base, []
for k in sorted(growth):
    acc += growth[k]; g.append({"hour": k, "torrents": acc, "added": growth[k]})
out("growth", g, "manifest segments: rebuilt base + live segments by publish hour")
print(len(rows), "hours,", len(g), "growth points")
