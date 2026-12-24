#!/usr/bin/env bash
# Metadata under a connection budget (the server's --dial-rate): record jobs (infohash + peers ordered by
# how many DHT nodes listed them) with a short crawl, then replay the same jobs under each dial strategy.
# Usage: exp/08-dial-budget/run.sh [N_JOBS] [DIAL_RATE] [CONC] [JOBS_FILE]
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
N="${1:-1500}"; RATE="${2:-300}"; CONC="${3:-750}"; JOBS="${4:-}"
cargo build --release --quiet --manifest-path crawler/Cargo.toml
BIN="$ROOT/crawler/target/release/bdx-crawler"
OUT="data/crawl/exp08/$(date +%Y%m%d-%H%M%S)"
mkdir -p "$OUT"
if [ -z "$JOBS" ]; then
  (cd "$OUT" && $BIN --duration 60 --pps 2000 --meta-conc 50 --out rec.tsv --nodes "$ROOT/data/crawl/nodes.txt" --jobs-out jobs.all >/dev/null 2>&1)
  JOBS="$OUT/jobs.all"
fi
shuf -n "$N" --random-source=<(yes) "$JOBS" > "$OUT/jobs"
echo "jobs: $(wc -l < "$OUT/jobs") of $(wc -l < "$JOBS"), dial-rate $RATE, conc $CONC" >&2
CONFIGS=(
  "race:--utp 1"
  "seq:--utp 3"
  "seq-1s:--utp 3 --dial-ms 1000"
  "seq-1s-cap12:--utp 3 --dial-ms 1000 --job-peers 12"
  "race2:--utp 1"
)
for c in "${CONFIGS[@]}"; do
  name="${c%%:*}"; flags="${c#*:}"
  # shellcheck disable=SC2086
  $BIN replay --jobs "$OUT/jobs" --conc "$CONC" --mse 1 --dial-rate "$RATE" $flags 2>/dev/null | grep REPLAY > "$OUT/$name.json"
  echo "$name: $(cut -c1-120 "$OUT/$name.json")" >&2
done
/usr/bin/python3 - "$OUT" <<'EOF'
import json, os, sys
d = sys.argv[1]
print("| config | ok | ok % | connections | conn ok % | dial waits | time s |")
print("|---|---|---|---|---|---|---|")
for n in ["race", "seq", "seq-1s", "seq-1s-cap12", "race2"]:
    try: r = json.loads(open(os.path.join(d, n + ".json")).read())["REPLAY"]
    except Exception: continue
    p = r["peer"]; conns = p["conn_tcp"] + p["conn_utp"]
    print(f"| {n} | {r['ok']} | {100*r['ok']/max(r['jobs'],1):.1f}% | {conns} | {100*conns/max(conns+p['conn_fail'],1):.0f}% | {p['dial_wait']} | {r['secs']:.0f} |")
EOF
