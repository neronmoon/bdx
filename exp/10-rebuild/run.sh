#!/usr/bin/env bash
# Rebuilds the published index into big segments (~250k torrents) on this machine and switches production to them.
# The server (2 GB RAM) only merges up to 20k torrents, so its segments pile up (hundreds a day); this folds them.
#
#   exp/10-rebuild/run.sh            incremental: everything published since the last cut (data/rebuild/cut.txt)
#   exp/10-rebuild/run.sh full       everything (raw archives, log tail, legacy segment)
#   STEP=fetch|build|switch ...      one step only (they are restartable)
#
# Sources: raw/<id>.jsonl.gz in R2 (log ranges the publisher archived before freeing them) and the log tail on the
# server; they are unioned by infohash (collect.py), built with bdx-crawler build-seg, uploaded with wrangler and put
# in front of the server's segments (switch.py, with the crawler stopped; state.json is backed up first).
set -euo pipefail
cd "$(dirname "$0")"
H=root@141.98.149.30
D=../../data/rebuild
mkdir -p $D/raw
MODE=${1:-inc}
CUT=$( [ "$MODE" = full ] && echo 0 || cat $D/cut.txt 2>/dev/null || echo 0)
step() { [ -z "${STEP:-}" ] || [ "$STEP" = "$1" ]; }
if step fetch; then
  ssh $H "python3 -c \"
import json;s=json.load(open('/opt/bdx/live/data/pub/state.json'))
print(s['punched'], s['offset'])
for x in s['segments']:
  if x.get('raw') and x.get('b') is not None and x['b'] > $CUT: print(x['id'])
\"" > $D/plan.txt
  read P O < <(head -1 $D/plan.txt)
  echo "cut $CUT, punched $P, offset $O, archives $(($(wc -l < $D/plan.txt) - 1))"
  rm -f $D/tail.jsonl.gz $D/raw/*
  for id in $(tail -n +2 $D/plan.txt); do curl -sf -o $D/raw/$id.jsonl.gz "https://bdx.balc.one/raw/$id.jsonl.gz" || echo "MISSING $id"; done
  S=$(( P > CUT ? P : CUT ))
  ssh $H "tail -c +$((S+1)) /opt/bdx/live/data/meta.jsonl | head -c $((O-S)) | gzip -1" > $D/tail.jsonl.gz
  echo $O > $D/next_cut.txt
  [ "$MODE" = full ] || rm -f $D/legacy.jsonl.gz
fi
if step build; then
  python3 -I collect.py $D 250000
  rm -f $D/done_segs.txt
  TS=$(date +%s) bash build_up.sh $D
fi
if step switch; then
  : > $D/segs.txt
  while read id n; do echo "$id $n $(curl -sf https://bdx.balc.one/live/$id/root.json | python3 -c 'import json,sys; print(json.load(sys.stdin)["ndocs"])')" >> $D/segs.txt; done < $D/done_segs.txt
  scp -q switch.py $D/segs.txt $H:/opt/bdx/live/
  ssh $H "systemctl stop bdx-crawl && python3 /opt/bdx/live/switch.py $(cat $D/next_cut.txt) /opt/bdx/live/segs.txt $([ "$MODE" = full ] && echo all); systemctl start bdx-crawl; systemctl is-active bdx-crawl"
  cp $D/next_cut.txt $D/cut.txt
fi
