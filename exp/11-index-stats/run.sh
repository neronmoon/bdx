#!/usr/bin/env bash
# Index and crawler statistics for the dashboard https://claude.ai/artifact/FR4jQU43NedNarDVgwThXW
#   exp/11-index-stats/run.sh     -> data/stats/index.json, health.log, ds_*.json (~15 s, reads ~300 MB from R2)
# The dashboard's data files are then re-uploaded by Claude (artifact assets), the shell has no tool for that.
set -euo pipefail
cd "$(dirname "$0")"
D=../../data/stats
mkdir -p $D
(cd ../../client-rs && cargo build -q --release --example index_stats -p bdx-search && target/release/examples/index_stats ../data/stats/index.json)
scp -q -o ConnectTimeout=20 root@141.98.149.30:/opt/bdx/live/data/health.log $D/health.log || echo "server unreachable: keeping the old health.log"
python3 -I make_data.py $D
