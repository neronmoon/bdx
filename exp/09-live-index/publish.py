"""Live index publisher: crawler chunks -> two-round index segments in R2, plus a manifest that lists them.

The crawler (--rotate-secs) leaves finished chunks next to its logs: meta.jsonl.<unix> and live.tsv.<unix>.
One run of this script takes every finished chunk, and:
  1. joins metadata with the newest peer count from the live log (popularity = seeders for ranking),
  2. writes the batch as a dump (jsonl.gz) and uploads it to raw/<id>.jsonl.gz (the archive; any index can be rebuilt from it),
  3. builds a two-round index segment from it (exp/05 build.py) and uploads it to <prefix>/<id>/ (immutable files, root.json last),
  4. adds the segment to <prefix>/manifest.json (short cache) and uploads that last,
  5. marks the chunk's infohashes as published (meta.jsonl.done, read by the crawler's dedup) and deletes the local chunk.
A failure leaves the chunks in place; the next run retries them.

Upload: --uploader s3 (R2 S3 API; env R2_ACCOUNT, R2_KEY, R2_SECRET) or --uploader wrangler (local wrangler login).
"""
import argparse, datetime, gzip, hashlib, hmac, json, os, re, shutil, subprocess, sys, time, urllib.request

here = os.path.dirname(os.path.abspath(__file__))
p = argparse.ArgumentParser()
p.add_argument("--dir", required=True, help="crawler data dir with meta.jsonl.<unix> / live.tsv.<unix>")
p.add_argument("--work", required=True, help="scratch dir for dumps and segment builds")
p.add_argument("--bucket", default="bdx-test"); p.add_argument("--prefix", default="live")
p.add_argument("--uploader", choices=("s3", "worker", "wrangler", "none"), default="s3",
               help="worker: PUT to the bdx-upload Worker (env UPLOAD_URL, UPLOAD_SECRET); none: build only (dry run)")
p.add_argument("--build", default=os.path.join(here, "..", "05-two-round", "build.py"))
p.add_argument("--zlevel", type=int, default=6); p.add_argument("--sort-mem", default="300M")
p.add_argument("--max-files", type=int, default=50, help="files indexed per torrent (the largest); the full list stays in raw/")
p.add_argument("--shard-mb", type=int, default=90, help="index file size cap (a Worker upload takes at most 100 MB)")
p.add_argument("--keep", action="store_true", help="keep chunks and builds (testing)")
a = p.parse_args()
T0 = time.time()
def log(*x): print(f"[{time.time() - T0:5.0f}s]", *x, flush=True)

# ---- upload ----
def s3_put(key, body, ctype, cache):
    acc, ak, sk = os.environ["R2_ACCOUNT"], os.environ["R2_KEY"], os.environ["R2_SECRET"]
    host = f"{acc}.r2.cloudflarestorage.com"; path = f"/{a.bucket}/{urllib.request.quote(key)}"
    now = datetime.datetime.now(datetime.timezone.utc); amz = now.strftime("%Y%m%dT%H%M%SZ"); day = amz[:8]
    ph = hashlib.sha256(body).hexdigest()
    hd = {"cache-control": cache, "content-type": ctype, "host": host, "x-amz-content-sha256": ph, "x-amz-date": amz}
    names = ";".join(sorted(hd))
    creq = "\n".join(["PUT", path, "", "".join(f"{k}:{hd[k]}\n" for k in sorted(hd)), names, ph])
    scope = f"{day}/auto/s3/aws4_request"
    sts = "\n".join(["AWS4-HMAC-SHA256", amz, scope, hashlib.sha256(creq.encode()).hexdigest()])
    k = ("AWS4" + sk).encode()
    for part in (day, "auto", "s3", "aws4_request"):
        k = hmac.new(k, part.encode(), hashlib.sha256).digest()
    sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
    hd["authorization"] = f"AWS4-HMAC-SHA256 Credential={ak}/{scope}, SignedHeaders={names}, Signature={sig}"
    del hd["host"]
    for i in range(5):
        try:
            with urllib.request.urlopen(urllib.request.Request(f"https://{host}{path}", data=body, method="PUT", headers=hd), timeout=300) as r:
                if r.status == 200:
                    return
        except Exception as e:
            err = e
        time.sleep(2 ** i)
    raise RuntimeError(f"upload {key}: {err}")

def wr_put(key, body, ctype, cache):
    f = os.path.join(a.work, "upload.tmp")
    with open(f, "wb") as o:
        o.write(body)
    subprocess.run(["npx", "--yes", "wrangler", "r2", "object", "put", f"{a.bucket}/{key}", "--file", f, "--remote",
                    "--content-type", ctype, "--cache-control", cache], check=True, stdout=subprocess.DEVNULL,
                   env={**os.environ, "WRANGLER_HIDE_BANNER": "true"})

def worker_put(key, body, ctype, cache):
    url = os.environ["UPLOAD_URL"].rstrip("/") + "/" + urllib.request.quote(key)
    hd = {"x-bdx-secret": os.environ["UPLOAD_SECRET"], "content-type": ctype, "x-cache-control": cache}
    for i in range(5):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, data=body, method="PUT", headers=hd), timeout=600) as r:
                if r.status == 200:
                    return
        except Exception as e:
            err = e
        time.sleep(2 ** i)
    raise RuntimeError(f"upload {key}: {err}")

put = {"s3": s3_put, "worker": worker_put, "wrangler": wr_put, "none": lambda *x: None}[a.uploader]
IMM = "public, max-age=31536000, immutable"

# ---- pick finished chunks ----
os.makedirs(a.work, exist_ok=True)
rx = re.compile(r"^(meta\.jsonl|live\.tsv)\.(\d+)$")
metas, lives = [], []
for n in os.listdir(a.dir):
    m = rx.match(n)
    if m:
        (metas if m.group(1) == "meta.jsonl" else lives).append((int(m.group(2)), os.path.join(a.dir, n)))
metas.sort(); lives.sort()
if not metas:
    log("no finished chunks"); sys.exit(0)
t1 = metas[-1][0]; sid = f"s{t1}"
log(f"chunks: meta {len(metas)} live {len(lives)} -> segment {sid}")

# popularity: newest peer count per infohash from the live logs (lookups finish right before metadata)
np_ = {}
for _, f in lives:
    with open(f, encoding="utf-8", errors="replace") as fh:
        for line in fh:
            x = line.split("\t")
            if len(x) >= 3 and x[2].isdigit():
                np_[x[0]] = int(x[2])

dump = os.path.join(a.work, f"{sid}.jsonl.gz"); ihs = []; ntor = 0
with gzip.open(dump, "wt", encoding="utf-8", compresslevel=6) as out:
    for _, f in metas:
        with open(f, encoding="utf-8", errors="replace") as fh:
            for line in fh:
                try:
                    t = json.loads(line)
                except ValueError:
                    continue  # a torn last line
                t["seeders"] = np_.get(t["ih"], 0); ihs.append(t["ih"]); ntor += 1
                out.write(json.dumps(t, ensure_ascii=False) + "\n")
log(f"dump {ntor} torrents, {os.path.getsize(dump) >> 20} MB gz")

# ---- build ----
seg = os.path.join(a.work, sid); tmpd = os.path.join(a.work, "tmp")
shutil.rmtree(seg, ignore_errors=True); shutil.rmtree(tmpd, ignore_errors=True)
subprocess.run([sys.executable, a.build, "--dump", dump, "--out", seg, "--tmp", tmpd, "--zlevel", str(a.zlevel),
                "--sort-mem", a.sort_mem, "--shard-mb", str(a.shard_mb), "--max-files", str(a.max_files)], check=True, stdout=subprocess.DEVNULL)
root = json.load(open(os.path.join(seg, "root.json")))
log(f"built {sid}: {root['ndocs']} file groups, {root['ntorrents']} torrents")

# ---- upload: raw, segment files, root.json, manifest ----
put(f"raw/{sid}.jsonl.gz", open(dump, "rb").read(), "application/gzip", IMM)
size = 0
for n in sorted(os.listdir(seg)):
    if not n.endswith(".bin") or n.startswith("docs."):
        continue
    b = open(os.path.join(seg, n), "rb").read(); size += len(b)
    put(f"{a.prefix}/{sid}/{n}", b, "application/octet-stream", IMM)
put(f"{a.prefix}/{sid}/root.json", open(os.path.join(seg, "root.json"), "rb").read(), "application/json", IMM)
mf_path = os.path.join(a.work, "manifest.json")
mf = json.load(open(mf_path)) if os.path.exists(mf_path) else {"segments": []}
mf["segments"].append({"id": sid, "t0": metas[0][0], "t1": t1, "ndocs": root["ndocs"], "ntorrents": root["ntorrents"], "bytes": size})
mf["updated"] = int(time.time())
mf["ntorrents"] = sum(s["ntorrents"] for s in mf["segments"]); mf["ndocs"] = sum(s["ndocs"] for s in mf["segments"])
body = json.dumps(mf, indent=1).encode()
put(f"{a.prefix}/manifest.json", body, "application/json", "public, max-age=15")
with open(mf_path + ".tmp", "wb") as o:
    o.write(body)
os.replace(mf_path + ".tmp", mf_path)
log(f"published {sid}: {size >> 20} MB index; manifest: {len(mf['segments'])} segments, {mf['ntorrents']} torrents")

# ---- mark published, clean up ----
if a.uploader == "none":
    log("dry run: nothing uploaded, chunks kept"); sys.exit(0)
with open(os.path.join(a.dir, "meta.jsonl.done"), "a") as o:
    o.write("".join(ih + "\n" for ih in ihs))
if not a.keep:
    for _, f in metas + lives:
        os.remove(f)
    shutil.rmtree(seg, ignore_errors=True); shutil.rmtree(tmpd, ignore_errors=True); os.remove(dump)
log("done")
