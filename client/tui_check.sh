#!/usr/bin/env bash
# Drives bdx-music in a detached tmux session with muted audio and prints screens; for checking the TUI without a terminal.
#   client/tui_check.sh "query" [keys...]      keys are tmux send-keys arguments, each followed by a screen dump
set -u
ROOT="$(cd "$(dirname "$0")/.." && pwd)"; S=bdxmusic-check
tmux kill-session -t $S 2>/dev/null
tmux new-session -d -s $S -x 150 -y 40 "BDX_MPV_ARGS=--ao=null $ROOT/.venv/bin/python $ROOT/client/music.py $1; sleep 30"
shift
sleep ${WAIT0:-8}; echo "=== start"; tmux capture-pane -p -t $S
for k in "$@"; do
  case "$k" in sleep:*) sleep "${k#sleep:}"; echo "=== after ${k}"; tmux capture-pane -p -t $S; continue;; esac
  tmux send-keys -t $S "$k"; sleep 1.5; echo "=== after $k"; tmux capture-pane -p -t $S
done
tmux send-keys -t $S x; sleep 1; tmux kill-session -t $S 2>/dev/null
