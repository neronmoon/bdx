#!/usr/bin/env bash
# Parity check: Rust bdx-search vs the Python client on the same queries, back to back.
# Usage: client-rs/search/parity.sh [queries file] [k]     (RELEASE=1 for a release build, for timings)
# Prints PASS/FAIL per query (PASS~ = same results, only equally ranked hits in another order) and timings.
set -euo pipefail
D=$(cd "$(dirname "$0")" && pwd); ROOT=$(cd "$D/../.." && pwd)
Q=${1:-$D/queries.txt}; K=${2:-50}
OUT=${OUT:-$D/.parity}; mkdir -p "$OUT"
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$ROOT/client-rs/target}
if [ "${RELEASE:-0}" = 1 ]; then PROF=release; FLAG=--release; else PROF=debug; FLAG=; fi
(cd "$D" && cargo build -q $FLAG --example parity)
"$CARGO_TARGET_DIR/$PROF/examples/parity" -k "$K" "$Q" > "$OUT/rs.txt" 2> "$OUT/rs.err"
"$ROOT/.venv/bin/python" "$D/parity.py" -k "$K" "$Q" > "$OUT/py.txt" 2> "$OUT/py.err"
"$ROOT/.venv/bin/python" "$D/compare.py" "$OUT"
