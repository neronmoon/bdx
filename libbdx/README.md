# libbdx

A library for the distributed bdx index: search over the files of public torrents without a central server.
Work in progress; nothing here is stable yet.

- `index/` — the file format: building a segment, searching it from a disk, `bdx-index` tools.
- `plugin/bdxindex.py` — the same search in plain Python, for the qBittorrent plugin.

```
cargo test --release
bdx-index build SEGMENT dump.jsonl.zst        # {"ih", "name", "files": [[path, size]], "plen", "np"} per line
bdx-index find SEGMENT big buck bunny
bdx-index queries 1000 dump.jsonl.zst > q.txt
bdx-index check SEGMENT q.txt dump.jsonl.zst  # answers against a full scan: PASS or FAIL
bdx-index answers SEGMENT q.txt > a.jsonl && python3 plugin/test_same.py SEGMENT a.jsonl
```

Licensed under MIT or Apache-2.0, at your option.
