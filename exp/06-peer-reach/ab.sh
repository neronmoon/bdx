#!/usr/bin/env bash
# A/B of crawler peer-reach features in the live DHT. Configs run interleaved (A B C A B C ...),
# each from the same snapshot of known nodes, so they see similar network conditions.
# Usage: exp/06-peer-reach/ab.sh [SECONDS] [PPS] [ROUNDS] [CONFIG ...]
#   CONFIG = name:flags, e.g. "base:--near 0 --utp 0 --pex 0". Default: the set below.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
SECS="${1:-60}"; PPS="${2:-10000}"; ROUNDS="${3:-2}"; shift $(( $# < 3 ? $# : 3 ))
CONFIGS=("$@")
if [ ${#CONFIGS[@]} -eq 0 ]; then
  CONFIGS=(
    "base:--near 0 --utp 0 --pex 0"
    "near:--near 8 --utp 0 --pex 0"
    "utp:--near 0 --utp 1 --pex 0"
    "pex:--near 0 --utp 0 --pex 1"
    "all:--near 8 --utp 1 --pex 1 --hp 0.05"
  )
fi
COMMON="--gp-share 0.7 --meta-conc 10000 --fetch-secs 6"
cargo build --release --quiet --manifest-path crawler/Cargo.toml
OUT="data/crawl/exp06/$(date +%Y%m%d-%H%M%S)"
mkdir -p "$OUT"
# one warm node snapshot for every run
[ -s data/crawl/nodes.txt ] || crawler/target/release/bdx-crawler --duration 30 --pps "$PPS" --out "$OUT/warm.tsv" >/dev/null 2>&1
cp data/crawl/nodes.txt "$OUT/nodes.snapshot"
for r in $(seq "$ROUNDS"); do
  for c in "${CONFIGS[@]}"; do
    name="${c%%:*}"; flags="${c#*:}"
    cp "$OUT/nodes.snapshot" "$OUT/nodes-$name-$r.txt"
    echo "== round $r: $name ($flags)" >&2
    # shellcheck disable=SC2086
    crawler/target/release/bdx-crawler --duration "$SECS" --pps "$PPS" $COMMON $flags \
      --nodes "$OUT/nodes-$name-$r.txt" --out "$OUT/$name-$r.tsv" 2> "$OUT/$name-$r.log" | grep SUMMARY > "$OUT/$name-$r.json" || true
    tail -1 "$OUT/$name-$r.log" >&2
  done
done
/usr/bin/python3 "$(dirname "$0")/table.py" "$OUT"
