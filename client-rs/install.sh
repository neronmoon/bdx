#!/usr/bin/env bash
# Builds the terminal client and installs it into ~/.local/bin/bdx. Playing needs mpv.
set -e
cd "$(dirname "$0")"
cargo build --release -p bdx
mkdir -p ~/.local/bin
install -m 755 target/release/bdx ~/.local/bin/bdx
echo "installed: ~/.local/bin/bdx"
