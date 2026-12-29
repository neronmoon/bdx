#!/bin/sh
# The name filter is kept in three crates; all of them must refuse the same names.
cd "$(dirname "$0")/.." || exit 1
n=$(for f in client-rs/search/src/banned.rs crawler/src/banned.rs libbdx/index/src/banned.rs; do
    grep -v '^use crate::.*h64;$' "$f" | cksum
done | sort -u | wc -l)
[ "$n" -eq 1 ] || { echo "the copies of banned.rs differ"; exit 1; }
echo "the copies of banned.rs are the same"
