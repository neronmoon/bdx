# bdx for qBittorrent

Searches all files of public torrents, not only titles, from the Search tab of qBittorrent.

**Install.** qBittorrent needs Python 3 for any search plugin.

1. Take `bdx.py` from the [latest release](https://github.com/neronmoon/bdx/releases), or put it together with `python3 make.py`: one file, nothing but the standard library.
2. In qBittorrent: View → Search Engine, then the Search tab → Search plugins… → Install a new one → Local file → `bdx.py`.

**What it can do**

- Words are looked for in the name of the torrent and in the paths of its files. `"in quotes"` means side by side, `-word` means without it.
- When little is found, it also tries another keyboard layout, transliteration and corrected typos.
- The categories of qBittorrent work by the types of files.
- If a libbdx node with its HTTP interface on runs on this computer, the plugin asks it; otherwise it reads the index from a CDN.

A search reads 0.5–1.5 MB. The operator of the CDN sees your address and which parts of the index you read.

**Your own copy.** `python3 make.py https://example.com/bdx …` builds in other addresses.

**Changing it.** Edit `src/`, never `bdx.py`: `python3 make.py` puts it together. `test_same.py` compares the answers with those of the Rust code, see
[the library](../README.md).
