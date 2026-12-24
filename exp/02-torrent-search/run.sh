#!/usr/bin/env bash
# Search over a real torrent through a simulated WAN link (libtorrent client vs own peer-wire client).
# Usage: exp/02-torrent-search/run.sh [N] [RTT_SECONDS]
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
N="${1:-30}"; RTT="${2:-0.3}"
cd "$ROOT"
PY=/usr/bin/python3  # system python: libtorrent is not in .venv
"$PY" -W ignore exp/02-torrent-search/bench_torrent.py --idx data/idx/tcsv-inv --piece 16384 --n "$N" --rtt "$RTT" --tick 50 --keepalive --tmp data/tmp | tail -1
"$PY" -W ignore exp/02-torrent-search/bench_wire.py --idx data/idx/tcsv-inv --piece 16384 --n "$N" --rtt "$RTT" 2>&1 | grep -v -E 'Task was destroyed|^task:' | tail -1
rm -rf data/tmp
