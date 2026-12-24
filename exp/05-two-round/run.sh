#!/usr/bin/env bash
# Two-round index (static files only): build x1 if missing, bench by the latency model with a full-scan oracle;
# with BASE_URL set also bench over HTTP Range (e.g. BASE_URL=https://bdx.balc.one/two-test-2600k IDX=data/two/test-2600k).
# Usage: exp/05-two-round/run.sh [N]
set -euo pipefail
cd "$(dirname "$0")/../.."
PY=.venv/bin/python; N="${1:-100}"; IDX="${IDX:-data/two/test-260k}"
[ -f data/dump/test-260k.jsonl.gz ] || $PY exp/04-r2-segments/gen_dump.py --csv data/raw/torrents.csv --out data/dump/test-260k.jsonl.gz --n 260000
[ -f data/two/test-260k/root.json ] || $PY exp/05-two-round/build.py --dump data/dump/test-260k.jsonl.gz --out data/two/test-260k --tmp data/tmp5
$PY exp/05-two-round/bench.py --idx "$IDX" --n "$N" --oracle
if [ -n "${BASE_URL:-}" ]; then
  $PY exp/05-two-round/bench.py --idx "$IDX" --base "$BASE_URL" --n "$N"
fi
