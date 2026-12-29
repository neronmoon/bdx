#!/usr/bin/env bash
# Runs the real window on an invisible screen (headless sway) with its own list and cache, and drives it by a script:
#   ./check.sh OUTDIR < commands        e.g.  type ubuntu 24.04 / key enter / wait 4000 / screenshot $OUT/a.png
# Commands are those of gpui-kit's driver; $OUT in them is OUTDIR. LIGHT/dark: "appearance dark". Needs sway, grim, socat.
set -eo pipefail
cd "$(dirname "$0")"
out=$(realpath -m "${1:?output folder}"); mkdir -p "$out/data"
cargo build --features driver 2>&1 | tail -1
run=$(mktemp -d); trap 'kill $sway 2>/dev/null; rm -rf "$run"' EXIT
printf 'output HEADLESS-1 resolution %s\ndefault_border none\nxwayland disable\n' "${SIZE:-1200x720}" > "$run/sway.conf"
chmod 700 "$run"
env -u WAYLAND_DISPLAY -u DISPLAY -u SWAYSOCK XDG_RUNTIME_DIR="$run" WLR_BACKENDS=headless WLR_LIBINPUT_NO_DEVICES=1 sway -c "$run/sway.conf" > "$out/sway.log" 2>&1 &
sway=$!
for _ in $(seq 50); do s=$(ls "$run" | grep -E '^wayland-[0-9]+$' || true); [ -n "$s" ] && break; sleep 0.1; done
export XDG_RUNTIME_DIR="$run" WAYLAND_DISPLAY="$s"
env -u DISPLAY BDX_DESKTOP_DIR="$out/data" BDX_DOWNLOADS="${BDX_DOWNLOADS:-$out/files}" GPUI_KIT_DRIVER="socket:$run/ui" "${CARGO_TARGET_DIR:-target}/debug/bdx-desktop" 2> "$out/app.log" &
app=$!
trap 'kill $app $sway 2>/dev/null; rm -rf "$run"' EXIT
for _ in $(seq 100); do [ -S "$run/ui" ] && break; sleep 0.1; done
bad=0
while IFS= read -r l; do
  case "$l" in ''|'#'*) continue ;; esac
  l=${l//\$OUT/$out}
  if [[ $l == screenshot\ * ]]; then sleep 0.2; grim "${l#screenshot }"; continue; fi   # GPUI cannot read its own frames back on Linux
  if [[ $l == wait\ * ]]; then sleep "$(awk "BEGIN{print ${l#wait }/1000}")"; continue; fi
  r=$(printf '%s\n' "$l" | socat -t 60 - "UNIX-CONNECT:$run/ui" 2>&1) || true
  case "$r" in *'"ok":true'*) case "$l" in find*) echo "$l -> $r" ;; esac ;; *) echo "FAIL $l -> $r"; bad=1 ;; esac
  kill -0 $app 2>/dev/null || { echo "FAIL the app ended after: $l"; tail -20 "$out/app.log"; exit 1; }
done
[ $bad = 0 ] && echo PASS || { echo FAIL; exit 1; }
