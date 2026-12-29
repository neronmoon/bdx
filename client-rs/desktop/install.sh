#!/usr/bin/env bash
# Builds the desktop client and puts it into ~/.local/bin and the application menu. Playing needs mpv.
set -e
cd "$(dirname "$0")"
cargo build --release
share=${XDG_DATA_HOME:-$HOME/.local/share}
install -Dm755 "${CARGO_TARGET_DIR:-target}/release/bdx-desktop" ~/.local/bin/bdx-desktop
install -Dm644 bdx-desktop.svg "$share/icons/hicolor/scalable/apps/bdx-desktop.svg"
install -Dm644 bdx-desktop.desktop "$share/applications/bdx-desktop.desktop"
echo "installed: ~/.local/bin/bdx-desktop"
