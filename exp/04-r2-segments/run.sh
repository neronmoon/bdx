#!/usr/bin/env bash
# Synthetic dump -> segmented index -> search (latency model locally, or real HTTP if BASE_URL is set).
# Usage: exp/04-r2-segments/run.sh [N_QUERIES]          model
#        BASE_URL=https://bdx.balc.one/test-260k exp/04-r2-segments/run.sh [N_QUERIES]
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
PY=.venv/bin/python
[ -f data/dump/test-260k.jsonl.gz ] || $PY exp/04-r2-segments/gen_dump.py --csv data/raw/torrents.csv --out data/dump/test-260k.jsonl.gz --n 260000
[ -f data/seg/test-260k/manifest.json ] || $PY exp/04-r2-segments/build_segments.py --dump data/dump/test-260k.jsonl.gz --out data/seg/test-260k
$PY exp/04-r2-segments/bench_seg.py --base data/seg/test-260k --n "${1:-100}" | tail -1
# x10 in format v2: exp/04-r2-segments/build_segments.py --fmt 2 (see RESULTS.md for the plan); index is in R2 at
# https://bdx.balc.one/test-2600k-v2
if [ -n "${BASE_URL:-}" ]; then
  $PY exp/04-r2-segments/bench_seg.py --base "$BASE_URL" --local data/seg/test-260k --n "${1:-100}" | tail -1
fi
