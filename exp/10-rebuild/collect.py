"""Union of every source of metadata lines, deduplicated by infohash, split into parts for the segment builder.
sources: raw/*.jsonl.gz (archives of published ranges), tail.jsonl.gz (log not yet freed), legacy.jsonl.gz (the
pre-streaming segment). Reports infohashes of done.txt (punched log lines) that no source has."""
import gzip, json, glob, sys, os
os.chdir(sys.argv[1])
per = int(sys.argv[2]) if len(sys.argv) > 2 else 250000
seen = {}
srcs = sorted(glob.glob("raw/*.jsonl.gz")) + [s for s in ("legacy.jsonl.gz", "tail.jsonl.gz") if os.path.exists(s)]
bad = 0
for s in srcs:
    n = 0
    with gzip.open(s, "rt", errors="replace") as f:
        for l in f:
            l = l.strip("\x00\n ")
            if not l.startswith("{"): continue
            try: d = json.loads(l)
            except Exception: bad += 1; continue
            ih = d.get("ih")
            if not ih or not d.get("files"): continue
            if ih not in seen or ("pa" in d and "pa" not in json.loads(seen[ih])): seen[ih] = l
            n += 1
    print(s, n, file=sys.stderr)
done = set(x.strip() for x in open("done.txt") if x.strip()) if os.path.exists("done.txt") and os.path.exists("legacy.jsonl.gz") else set()
miss = [x for x in done if x not in seen]
print(f"torrents {len(seen)}, bad lines {bad}, done {len(done)}, done missing {len(miss)}", file=sys.stderr)
open("missing.txt", "w").write("\n".join(miss))
os.makedirs("parts", exist_ok=True)
for f in glob.glob("parts/*"): os.remove(f)
keys = list(seen)
for i in range(0, len(keys), per):
    with open(f"parts/p{i // per:03d}.jsonl", "w") as o:
        for k in keys[i:i + per]: o.write(seen[k] + "\n")
print("parts", (len(keys) + per - 1) // per, file=sys.stderr)
