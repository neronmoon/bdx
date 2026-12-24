#!/usr/bin/env bash
# Protocol reach on identical work: record metadata jobs (infohash + DHT peers) with a short crawl,
# then replay the same sample under each configuration, below router saturation.
# Usage: exp/06-peer-reach/replay.sh [N_JOBS] [CONC] [JOBS_FILE]
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
N="${1:-3000}"; CONC="${2:-300}"; JOBS="${3:-}"
cargo build --release --quiet --manifest-path crawler/Cargo.toml
BIN=crawler/target/release/bdx-crawler
OUT="data/crawl/exp06/replay-$(date +%Y%m%d-%H%M%S)"
mkdir -p "$OUT"
if [ -z "$JOBS" ]; then
  # record with the base config, so jobs are not biased toward any feature
  $BIN --duration 40 --pps 10000 --gp-share 0.7 --meta-conc 2000 --near 0 --utp 0 --pex 0 --mse 0 \
    --out "$OUT/rec.tsv" --jobs-out "$OUT/jobs.all" >/dev/null 2>&1
  JOBS="$OUT/jobs.all"
fi
shuf -n "$N" --random-source=<(yes) "$JOBS" > "$OUT/jobs"
echo "jobs: $(wc -l < "$OUT/jobs") of $(wc -l < "$JOBS")" >&2
CONFIGS=(
  "base:--utp 0 --pex 0 --mse 0"
  "mse:--utp 0 --pex 0 --mse 1"
  "utp:--utp 1 --pex 0 --mse 0"
  "pex:--utp 0 --pex 1 --mse 0"
  "hp:--utp 1 --pex 0 --mse 0 --hp 1"
  "all:--utp 1 --pex 1 --mse 1 --hp 1"
  "base2:--utp 0 --pex 0 --mse 0"
)
for c in "${CONFIGS[@]}"; do
  name="${c%%:*}"; flags="${c#*:}"
  # shellcheck disable=SC2086
  $BIN replay --jobs "$OUT/jobs" --conc "$CONC" $flags 2>/dev/null | grep REPLAY > "$OUT/$name.json"
  echo "$name: $(cut -c1-160 "$OUT/$name.json")" >&2
done
/usr/bin/python3 - "$OUT" <<'EOF'
import json, os, sys
d = sys.argv[1]
print("| config | ok | ok % | dial ok | uTP conns | ok uTP | ok MSE | ok PEX | hp rdv/conn/ok | CPU s | time s |")
print("|---|---|---|---|---|---|---|---|---|---|---|")
for n in ["base", "mse", "utp", "pex", "hp", "all", "base2"]:
    try:
        r = json.loads(open(os.path.join(d, n + ".json")).read())["REPLAY"]
    except Exception:
        continue
    p = r["peer"]
    print(f"| {n} | {r['ok']} | {100*r['ok']/max(r['jobs'],1):.1f}% | {100*(p['conn_tcp']+p['conn_utp'])/max(p['attempts'],1):.0f}% | "
          f"{p['conn_utp']} | {p['ok_utp']} | {p['ok_mse']} | {p['ok_pex']} | {p['hp_rdv']}/{p['hp_connect']}/{p['hp_ok']} | {r['cpu_s']:.0f} | {r['secs']:.0f} |")
EOF
