#!/usr/bin/env bash
# Builds bdx-music (Rust) and installs it into ~/.local/bin as bdx-music and bdx-video. Needs mpv at run time.
set -e
cd "$(dirname "$0")"
cargo build --release -p bdx-music
mkdir -p ~/.local/bin
install -m 755 target/release/bdx-music ~/.local/bin/bdx-music
ln -sf bdx-music ~/.local/bin/bdx-video   # the same program; the name picks video mode
echo "installed: ~/.local/bin/bdx-music, ~/.local/bin/bdx-video"
