#!/usr/bin/env bash
# build_up.sh <data dir>: builds parts/pNNN.jsonl into segments r<ts>-NNN and uploads each to R2 (bucket bdx, live/<id>/), then deletes it locally.
# ids of uploaded segments (with torrent counts) go to done_segs.txt; a rerun skips them.
set -o pipefail
B=$(cd "$(dirname "$0")/../../crawler" && pwd)/target/release/bdx-crawler
cd "$1"
[ -d dicts ] || { mkdir -p dicts; scp -q 'root@141.98.149.30:/opt/bdx/live/dicts/*' dicts/; }
TS=${TS:-$(date +%s)}
mkdir -p seg
touch done_segs.txt
for p in parts/p*.jsonl; do
  n=$(basename $p .jsonl | tr -d p)
  id="r$TS-$n"
  grep -q "^r[0-9]*-$n " done_segs.txt && continue
  rm -rf seg/$id
  $B build-seg --dump $p --out seg/$id --dicts dicts --dict-ref /live/dicts/d1 || { echo "BUILD FAIL $id"; exit 1; }
  nt=$(python3 -c "import json;print(json.load(open('seg/$id/root.json'))['ntorrents'])")
  for f in seg/$id/*; do
    b=$(basename $f)
    [ "$b" = root.json ] && continue
    [[ "$b" == *dict*.bin || "$b" == zdict.bin ]] && continue
    for try in 1 2 3 4; do
      WRANGLER_HIDE_BANNER=true npx --yes wrangler r2 object put "bdx/live/$id/$b" --file $f --remote --cache-control "public, max-age=31536000, immutable" >/dev/null 2>&1 && break
      sleep 5; [ $try = 4 ] && { echo "UPLOAD FAIL $id/$b"; exit 1; }
    done
  done
  WRANGLER_HIDE_BANNER=true npx --yes wrangler r2 object put "bdx/live/$id/root.json" --file seg/$id/root.json --remote --content-type application/json --cache-control "public, max-age=31536000, immutable" >/dev/null 2>&1 || { echo "UPLOAD FAIL root $id"; exit 1; }
  echo "$id $nt" >> done_segs.txt
  echo "done $id $nt $(date +%T)"
  rm -rf seg/$id
done
echo ALL DONE
