#!/usr/bin/env bash
# Builds one thing and packs it for a release: pack.sh libbdx|clients|desktop|crawler|plugin OUTDIR
# The same script runs in release.yml and by hand.
set -euo pipefail
cd "$(dirname "$0")/.."
what=$1; mkdir -p "$2"; out=$(cd "$2" && pwd); root=$PWD
case "$(uname -s)" in Linux) os=linux;; Darwin) os=macos;; *) os=windows;; esac
case "$(uname -m)" in x86_64|AMD64) arch=x86_64;; aarch64|arm64) arch=arm64;; *) echo "unknown machine $(uname -m)"; exit 1;; esac
exe=; [ $os = windows ] && exe=.exe
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT

# pack NAME FILE...: an archive with one folder in it
pack() {
  local name=$1-$os-$arch; shift
  mkdir "$tmp/$name"
  cp "$@" "$root/LICENSE-MIT" "$root/LICENSE-APACHE" "$tmp/$name/"
  if [ $os = windows ]; then (cd "$tmp" && 7z a -bso0 "$out/$name.zip" "$name"); else tar -C "$tmp" -czf "$out/$name.tar.gz" "$name"; fi
  echo "$name"
}

case $what in
  libbdx)
    cd libbdx
    cargo build --release --locked -p bdx-node -p bdx-net -p bdx-api -p bdx-index -p bdx-cdn
    r=target/release
    pack bdx-node $r/bdx-node$exe $r/bdx-cdn$exe $r/bdx-index$exe README.md
    pack bdx-probe $r/bdx-probe$exe
    case $os in linux) lib="$r/libbdx.so $r/libbdx.a";; macos) lib="$r/libbdx.dylib $r/libbdx.a";; windows) lib="$r/bdx.dll $r/bdx.dll.lib";; esac
    pack libbdx $lib api/bdx.h api/bdx.py README.md;;
  clients)
    cd client-rs
    cargo build --release --locked -p bdx
    pack bdx target/release/bdx$exe;;
  desktop)
    cd client-rs/desktop
    cargo build --release --locked
    pack bdx-desktop target/release/bdx-desktop$exe bdx-desktop.svg bdx-desktop.desktop README.md;;
  crawler)
    cd crawler
    cargo build --release --locked
    pack bdx-crawler target/release/bdx-crawler;;
  plugin)
    python3 libbdx/plugin/make.py
    cp libbdx/plugin/bdx.py "$out/bdx.py";;
  *) echo "unknown: $what"; exit 1;;
esac
