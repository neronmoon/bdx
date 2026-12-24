#!/usr/bin/env bash
# Peer reach on weak swarms: runs examples/diag on every "<infohash> <file index> [label]" line of a list, all at once,
# for SECS seconds, and prints one summary row each plus totals. Compare builds by the totals.
#   client-rs/bt/reach_check.sh [list] [SECS]       (default list: reach_list.txt next to this script)
set -u
D=$(cd "$(dirname "$0")" && pwd)
L=${1:-$D/reach_list.txt}; SECS=${2:-40}
BIN=$D/../target/release/examples/diag
(cd $D/.. && cargo build -q --release --examples -p bdx-bt) || exit 1
OUT=$(mktemp -d)
while read -r ih fi label; do
  [ -z "$ih" ] || [ "${ih:0:1}" = "#" ] && continue
  QUIET=1 timeout $((SECS + 80)) $BIN $ih $fi $SECS > $OUT/$ih.txt 2>&1 &
done < "$L"
wait
grep -h SUMMARY $OUT/*.txt | sort -k2 | awk '{
  printf "%-9s", $2; for (i = 3; i <= NF; i++) { split($i, kv, "="); printf " %s=%s", kv[1], kv[2]; s[kv[1]] += kv[2] } printf "\n"; n++
} END { printf "TOTAL %d torrents:", n; for (k in s) printf " %s=%.1f", k, s[k]; printf "\n" }'
rm -rf $OUT
