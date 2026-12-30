# bdx-desktop

Search every file in public torrents, play it while it downloads, or keep it. Built on GPUI. Linux, Wayland and X11;
it also builds for Windows, but nobody has tried it there or on macOS yet.

```sh
sudo apt install build-essential cmake pkg-config libxcb1-dev libxkbcommon-dev libxkbcommon-x11-dev mpv    # Debian, Ubuntu
./install.sh        # into ~/.local/bin and the application menu
```

- **Search** as you type, by type, size and peers; numbers of peers are counted live.
- **Play** opens mpv at once; other copies of the same file help. Subtitles are looked for in other torrents of the film.
- **Download** a file from all swarms that have it; pause, order, limits of speed.
- What was downloaded for playing is kept in `~/.cache/bdx/desktop`, as much as you allow in the settings.

It uploads only while it downloads, up to 1 MB/s unless changed.

**Checks.** `./check.sh OUTDIR < commands` drives the real window on an invisible screen and takes screenshots; it needs sway, grim
and socat.
