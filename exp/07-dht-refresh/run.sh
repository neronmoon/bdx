#!/usr/bin/env bash
# DHT refresh experiment on the crawler server (outgoing UDP only, paced, read-only queries).
# Usage: exp/07-dht-refresh/run.sh start [N] [AT_MIN] [PPS] | status | fetch
#   start  - copy script, hashes (last N sampled from data/crawl/local-1/ih.tsv) and nodes; run as systemd unit bdx-exp07
#   status - unit state and the last log lines
#   fetch  - copy log.jsonl to exp/07-dht-refresh/out/ and print the table
set -euo pipefail
cd "$(dirname "$0")/../.."
HOST=root@141.98.149.30; R=/opt/bdx/exp07
case "${1:-status}" in
  start)
    N="${2:-12000}"; AT="${3:-10,30,60,180}"; PPS="${4:-1500}"
    awk '$2=="s"{print $1}' data/crawl/local-1/ih.tsv | tail -n "$N" > /tmp/exp07-ih.txt
    ssh "$HOST" "mkdir -p $R/out"
    scp -q exp/07-dht-refresh/dht_refresh.py /tmp/exp07-ih.txt data/crawl/nodes.txt "$HOST:$R/"
    ssh "$HOST" "systemctl reset-failed bdx-exp07 2>/dev/null; rm -f $R/out/log.jsonl; systemd-run --unit bdx-exp07 --collect -p MemoryMax=800M \
      python3 -I $R/dht_refresh.py --hashes $R/exp07-ih.txt --nodes $R/nodes.txt --out $R/out --n $N --at $AT --pps $PPS"
    ;;
  status) ssh "$HOST" "systemctl is-active bdx-exp07; tail -n 3 $R/out/log.jsonl 2>/dev/null; ping -c1 -W2 1.1.1.1 | tail -1" ;;
  fetch)
    mkdir -p exp/07-dht-refresh/out
    scp -q "$HOST:$R/out/log.jsonl" exp/07-dht-refresh/out/log.jsonl
    python3 - <<'EOF'
import json
rows = [json.loads(l) for l in open("exp/07-dht-refresh/out/log.jsonl")]
for r in rows:
    if r["event"] in ("bootstrap", "initial", "done", "watchdog_stop"): print(r)
print(f"{'min':>5} {'alive%':>7} {'nodes ans%':>10} {'pk/refresh':>10} {'init peers still%':>17} {'hit when full has peers%':>24} {'recall of full%':>15} {'pk/full':>7}")
for r in rows:
    if r["event"] == "refresh":
        print(f"{r['at_min']:>5} {r['pct_alive_by_refresh']:>7} {r['pct_nodes_answered']:>10} {r['pk_per_refresh']:>10} {r['pct_initial_peers_still_listed']:>17} {r['pct_refresh_hit_when_full_has_peers']:>24} {r['refresh_recall_of_full_peers']:>15} {r['pk_per_full_lookup']:>7}")
EOF
    ;;
esac
