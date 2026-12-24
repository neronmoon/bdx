#!/usr/bin/env bash
# Builds the clients and installs them into ~/.local/bin: bdx (search everything), bdx-music and bdx-video.
# Playing needs mpv.
set -e
cd "$(dirname "$0")"
cargo build --release -p bdx -p bdx-music
mkdir -p ~/.local/bin
install -m 755 target/release/bdx ~/.local/bin/bdx
install -m 755 target/release/bdx-music ~/.local/bin/bdx-music
ln -sf bdx-music ~/.local/bin/bdx-video   # the same program; the name picks video mode
echo "installed: ~/.local/bin/bdx, ~/.local/bin/bdx-music, ~/.local/bin/bdx-video"
