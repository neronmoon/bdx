"""Stream check: starts streamd, plays a file through it and prints timings with PASS/FAIL.

  .venv/bin/python client/stream_check.py <infohash> <file index>      one file
  .venv/bin/python client/stream_check.py "dire straits sultans"        best version of the first song found
Measures: metadata, first byte, first 1 MB, a seek to the middle, and mpv decoding 5 s of audio.
"""
import json, os, subprocess, sys, time, urllib.request
here = os.path.dirname(os.path.abspath(__file__)); sys.path.insert(0, here)

def start_streamd():
    """streamd with an empty cache dir (a fresh download every run)."""
    import tempfile
    d = tempfile.mkdtemp(prefix="bdx-stream-check-", dir=os.environ.get("TMPDIR"))
    p = subprocess.Popen(["/usr/bin/python3", os.path.join(here, "streamd.py"), "--listen", "0.0.0.0:6892", "--dir", d],
                         stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
    port = int(p.stdout.readline().split()[1]); p.cache_dir = d
    return p, f"http://127.0.0.1:{port}"

def target(args):
    if len(args) == 2 and len(args[0]) == 40:
        return args[0], int(args[1]), args[0]
    from index import Index
    from quality import annotate, songs
    idx = Index(); res, _ = idx.search(" ".join(args), 200)
    s = songs(annotate(res), 0)[0]["best"]
    ih, fi = s["torrents"][0]
    return ih, fi, f"{s['name']} [{s['label']}] peers~{s['peers']}"

def timed_get(url, rng, n):
    t = time.time(); rq = urllib.request.Request(url, headers={"Range": rng})
    with urllib.request.urlopen(rq, timeout=180) as r:
        first = r.read(1); t1 = time.time(); rest = r.read(n - 1)
    return t1 - t, time.time() - t, r.status, len(first) + len(rest)

def main():
    global ih, fi
    ih, fi, what = target(sys.argv[1:])
    print("file:", what)
    p, base = start_streamd(); ok = True
    T0 = time.time()
    def watch():
        while p.poll() is None:
            try:
                s = json.load(urllib.request.urlopen(f"{base}/status/{ih}/{fi}", timeout=5))
                print(f"   [{time.time() - T0:5.1f}s] peers {s.get('peers')} seeds {s.get('seeds')} "
                      f"{s.get('rate', 0) / 2**20:.2f} MB/s have {s.get('have', 0) / 2**20:.1f} MB plen {s.get('plen')}", flush=True)
            except Exception:
                pass
            time.sleep(float(os.environ.get("WATCH", 3)))
    import threading; threading.Thread(target=watch, daemon=True).start()
    try:
        t = time.time()
        files = json.load(urllib.request.urlopen(f"{base}/files/{ih}", timeout=90)); tm = time.time() - t
        size = files[fi][1]; print(f"metadata {tm:.1f}s  {files[fi][0]}  {size / 2**20:.1f} MB")
        url = f"{base}/stream/{ih}/{fi}"
        ttfb, t1m, st, n = timed_get(url, "bytes=0-", 1 << 20); print(f"first byte {ttfb:.1f}s, first 1 MB {t1m:.1f}s (HTTP {st})")
        ok &= st == 206 and n == 1 << 20
        mid = size // 2
        ttfb2, t2, st2, n2 = timed_get(url, f"bytes={mid}-", 256 << 10); print(f"seek to middle: first byte {ttfb2:.1f}s, 256 KB {t2:.1f}s")
        ok &= st2 == 206 and n2 == 256 << 10
        t = time.time()
        r = subprocess.run(["mpv", "--no-config", "--no-video", "--ao=null", "--length=5", "--msg-level=all=error", url],
                           capture_output=True, text=True, timeout=180)
        print(f"mpv 5 s: exit {r.returncode} in {time.time() - t:.1f}s {r.stderr.strip()[:300]}")
        ok &= r.returncode == 0
        print("status:", json.load(urllib.request.urlopen(f"{base}/status/{ih}/{fi}")))
    finally:
        p.stdin.close(); p.wait(5); __import__("shutil").rmtree(p.cache_dir, ignore_errors=True)
    print("PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)

if __name__ == "__main__":
    main()
