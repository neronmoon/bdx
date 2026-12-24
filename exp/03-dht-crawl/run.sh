#!/usr/bin/env bash
# DHT discovery + BEP 9 metadata speed (crawler/, Rust). Usage: exp/03-dht-crawl/run.sh [SECONDS] [PPS]
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT"
cargo build --release --quiet --manifest-path crawler/Cargo.toml
# peer-reach features of exp/06 off: this experiment measures the original pipeline
crawler/target/release/bdx-crawler --duration "${1:-60}" --pps "${2:-10000}" --gp-share 0.7 --meta-conc 10000 --near 0 --utp 0 --pex 0 --mse 0 --out "data/crawl/run-$(date +%s).tsv"
