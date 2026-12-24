"""Synthetic torrent dump with file lists, shaped like real DHT metadata.

Vocabulary and popularity come from real torrent names (torrents.csv), so term frequencies are
realistic. Each torrent gets a file list: series episodes, album tracks or mixed files, plus junk
(nfo/jpg/txt). Some torrents are repacks of earlier ones (same files under another name), so the
same file appears in several torrents, as in the real network.

Output: JSON lines (gzip): {"ih", "name", "seeders", "files": [[path, size], ...]}
"""
import argparse, csv, gzip, hashlib, json, math, random, re, sys

TOK = re.compile(r"[^\W_]+")
p = argparse.ArgumentParser()
p.add_argument("--csv", required=True)
p.add_argument("--out", required=True)
p.add_argument("--n", type=int, default=260000)
p.add_argument("--seed", type=int, default=1)
a = p.parse_args()
rnd = random.Random(a.seed)
csv.field_size_limit(10**8)

rows = []
with open(a.csv, newline="", encoding="utf-8", errors="replace") as f:
    r = csv.reader(f)
    next(r)
    for row in r:
        if len(row) >= 5 and row[1]:
            try:
                rows.append((row[1], int(row[4] or 0)))
            except ValueError:
                pass
words = [w for name, _ in rnd.sample(rows, min(200000, len(rows))) for w in TOK.findall(name) if len(w) >= 3 and not w.isdigit()]

VIDEO = re.compile(r"(?i)\b(s\d\d|1080p|720p|2160p|x264|x265|hevc|web-?dl|bluray|webrip|hdtv)\b")
MUSIC = re.compile(r"(?i)\b(flac|mp3|discography|album|320|kbps|lossless)\b")

def logn(mu, sigma, lo, hi):
    return int(min(hi, max(lo, math.exp(rnd.gauss(mu, sigma)))))

def files_for(name):
    base = re.sub(r"\s+", ".", name.strip())[:120]
    if VIDEO.search(name):
        if rnd.random() < 0.45:
            n = logn(2.2, 0.6, 2, 60)
            s = rnd.randint(1, 9)
            fl = [(f"{base}/{base}.S{s:02}E{e:02}.mkv", logn(20.5, 0.6, 50 << 20, 8 << 30)) for e in range(1, n + 1)]
        else:
            fl = [(f"{base}/{base}.mkv", logn(21.5, 0.7, 300 << 20, 60 << 30))]
            if rnd.random() < 0.3:
                fl.append((f"{base}/Sample/{base}.sample.mkv", logn(17, 0.5, 5 << 20, 200 << 20)))
    elif MUSIC.search(name):
        n = logn(2.5, 0.5, 3, 40)
        ext = rnd.choice([".flac", ".mp3", ".mp3", ".m4a"])
        lo, mu = (15 << 20, 17.3) if ext == ".flac" else (2 << 20, 15.9)
        fl = []
        for t in range(1, n + 1):
            title = " ".join(rnd.choice(words) for _ in range(rnd.randint(1, 4)))
            fl.append((f"{base}/{t:02}. {title}{ext}", logn(mu, 0.4, lo, 300 << 20)))
    elif rnd.random() < 0.5:
        fl = [(base + rnd.choice([".iso", ".zip", ".rar", ".pdf", ".epub", ".exe", ".7z"]), logn(18, 2.0, 100 << 10, 50 << 30))]
    else:
        n = logn(2.0, 1.3, 1, 5000)
        exts = [".jpg", ".png", ".pdf", ".txt", ".mp4", ".avi", ".zip", ".dll", ".dat", ".epub"]
        fl = [(f"{base}/{' '.join(rnd.choice(words) for _ in range(rnd.randint(1, 3)))}{rnd.choice(exts)}",
               logn(14, 2.5, 1 << 10, 4 << 30)) for _ in range(n)]
    junk = []
    if rnd.random() < 0.4:
        junk.append((f"{base}/{rnd.choice(words)}.nfo", rnd.randint(500, 20000)))
    if rnd.random() < 0.3:
        junk.append((f"{base}/cover.jpg", rnd.randint(20000, 900000)))
    return fl + junk

made = []
with gzip.open(a.out, "wt", encoding="utf-8", compresslevel=3) as out:
    nfiles = 0
    for i in range(a.n):
        if made and rnd.random() < 0.15:
            # repack: same files, other name/folder, a few files dropped
            src = made[rnd.randrange(len(made))]
            name = src[0] + rnd.choice([" [repack]", " PROPER", " (2)", " -RARBG", " [rutracker]"])
            newbase = re.sub(r"\s+", ".", name)[:120]
            files = [(newbase + "/" + p.split("/")[-1], s) for p, s in src[1] if rnd.random() < 0.9] or src[1][:1]
            seeders = max(0, int(src[2] * rnd.random()))
        else:
            name, seeders = rnd.choice(rows)
            files = files_for(name)
        ih = hashlib.sha1(f"{a.seed}:{i}".encode()).hexdigest()
        if len(made) < 50000:
            made.append((name, files, seeders))
        elif rnd.random() < 0.05:
            made[rnd.randrange(len(made))] = (name, files, seeders)
        nfiles += len(files)
        out.write(json.dumps({"ih": ih, "name": name, "seeders": seeders, "files": files}, ensure_ascii=False) + "\n")
print(f"torrents={a.n} files={nfiles} avg={nfiles / a.n:.1f}", file=sys.stderr)
