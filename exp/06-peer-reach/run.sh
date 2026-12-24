#!/usr/bin/env bash
# Peer reach of the crawler: protocol self-test against real clients, replay of identical jobs per
# configuration, then live A/B in the DHT.
# Usage: exp/06-peer-reach/run.sh [SECONDS] [PPS] [ROUNDS]   (A/B defaults: 60 10000 2)
set -euo pipefail
cd "$(dirname "$0")"
./selftest.sh
./replay.sh 3000 300
./ab.sh "${1:-60}" "${2:-10000}" "${3:-2}" \
  "base:--near 0 --utp 0 --pex 0 --mse 0" \
  "mse:--near 0 --utp 0 --pex 0 --mse 1" \
  "utp:--near 0 --utp 1 --pex 0 --mse 0" \
  "all:--near 8 --utp 1 --pex 1 --mse 1 --hp 0.05 --wt wss://tracker.openwebtorrent.com/announce --wt-sample 0.002"
