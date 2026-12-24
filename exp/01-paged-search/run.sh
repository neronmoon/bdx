#!/usr/bin/env bash
# One command: build indexes (if missing) for several page sizes and benchmark them.
# Usage: exp/01-paged-search/run.sh [N_QUERIES]
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
PY="$ROOT/.venv/bin/python"
CSV="$ROOT/data/raw/torrents.csv"
IDX="$ROOT/data/idx"
N="${1:-300}"
mkdir -p "$IDX"
for PS in 1024 4096 65536; do
  DB="$IDX/tcsv-fts5-p$PS.db"
  [ -f "$DB" ] || "$PY" "$ROOT/exp/01-paged-search/build.py" --csv "$CSV" --out "$DB" --page-size "$PS"
done
printf "%-8s %-7s %6s %6s %7s %8s %9s %9s %6s %6s %5s\n" page mode rt_p50 rt_p95 kb_p50 http_p95 torr_p50 torr_p95 warm recall pass
for PS in 1024 4096 65536; do
  for MODE in rank norank; do
    "$PY" "$ROOT/exp/01-paged-search/bench.py" --db "$IDX/tcsv-fts5-p$PS.db" --n "$N" --mode "$MODE" --row
  done
done
# custom inverted index (parallel ranged reads)
[ -f "$IDX/tcsv-inv/root.json" ] || "$PY" "$ROOT/exp/01-paged-search/build_inv.py" --csv "$CSV" --out "$IDX/tcsv-inv"
for C in 16384 65536; do
  "$PY" "$ROOT/exp/01-paged-search/bench_inv.py" --idx "$IDX/tcsv-inv" --n "$N" --chunk "$C" --label inv
done
du -sh "$IDX"/*
