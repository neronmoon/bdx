#!/usr/bin/env bash
# Drives bdx-music (or bdx-video with VIDEO=1) in a detached tmux session with muted audio, no video window and a fresh cache.
#   client-rs/music/tui_check.sh "query" [keys | sleep:N ...]
set -u
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; S=bdxmusic-rs-check
CACHE=$(mktemp -d "${TMPDIR:-/tmp}/bdx-music-check-XXXX")
FLAG=""; [ "${VIDEO:-0}" = 1 ] && FLAG="--video"
tmux kill-session -t $S 2>/dev/null
tmux new-session -d -s $S -x 160 -y 40 "BDX_CACHE=$CACHE BDX_MPV_ARGS='--ao=null --vo=null --force-window=no' $ROOT/target/release/bdx-music $FLAG $1; sleep 30"
shift
sleep ${WAIT0:-6}; echo "=== start"; tmux capture-pane -p -t $S
for k in "$@"; do
  case "$k" in sleep:*) sleep "${k#sleep:}"; echo "=== after ${k}"; tmux capture-pane -p -t $S; continue;; esac
  tmux send-keys -t $S "$k"; sleep 1; echo "=== after $k"; tmux capture-pane -p -t $S
done
tmux send-keys -t $S x; sleep 1; tmux kill-session -t $S 2>/dev/null; rm -rf "$CACHE"
