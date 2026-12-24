"""Build a custom inverted index designed for parallel ranged reads.

Files (in --out dir):
  docs.dat   doc records grouped in pages of DOC_PAGE docs (docid = rank by seeders desc)
  post.dat   per-term posting lists: varint deltas of docids (ascending = most popular first)
  terms.dat  term dictionary in blocks of TERM_BLOCK terms: term, df, post offset, post length
  root.json  what the client keeps cached: first term of each block + block offsets, doc page offsets
"""
import argparse, bisect, csv, json, os, re, struct, time

DOC_PAGE = 64
TERM_BLOCK = 64
TOK = re.compile(r"[^\W_]+")

def varint(n, out):
    while n >= 0x80:
        out.append((n & 0x7F) | 0x80)
        n >>= 7
    out.append(n)

def tokens(name):
    return {w for w in TOK.findall(name.lower()) if len(w) >= 2}

p = argparse.ArgumentParser()
p.add_argument("--csv", required=True)
p.add_argument("--out", required=True)
a = p.parse_args()
t0 = time.time()
os.makedirs(a.out, exist_ok=True)

csv.field_size_limit(10**8)
docs = []
with open(a.csv, newline="", encoding="utf-8", errors="replace") as fh:
    r = csv.reader(fh); next(r)
    for rec in r:
        if len(rec) < 5: continue
        try:
            docs.append((rec[0], rec[1], int(rec[2] or 0), int(rec[4] or 0)))
        except ValueError:
            continue
docs.sort(key=lambda d: -d[3])

page_offs = []
postings = {}
with open(os.path.join(a.out, "docs.dat"), "wb") as f:
    buf = bytearray()
    for docid, (ih, name, size, seeders) in enumerate(docs):
        if docid % DOC_PAGE == 0:
            if buf:
                f.write(buf); buf = bytearray()
            page_offs.append(f.tell())
        nb = name.encode("utf-8")[:65535]
        try:
            ihb = bytes.fromhex(ih)[:20].ljust(20, b"\0")
        except ValueError:
            ihb = b"\0" * 20
        buf += ihb + struct.pack("<QIH", size, seeders, len(nb)) + nb
        for t in tokens(name):
            postings.setdefault(t, []).append(docid)
    f.write(buf)
    page_offs.append(f.tell())

terms = sorted(postings)
first_terms, block_offs = [], []
with open(os.path.join(a.out, "post.dat"), "wb") as pf, open(os.path.join(a.out, "terms.dat"), "wb") as tf:
    blk = bytearray()
    for i, t in enumerate(terms):
        if i % TERM_BLOCK == 0:
            if blk:
                tf.write(blk); blk = bytearray()
            first_terms.append(t); block_offs.append(tf.tell())
        pl = bytearray(); prev = -1
        for d in postings[t]:
            varint(d - prev - 1, pl); prev = d
        off = pf.tell(); pf.write(pl)
        tb = t.encode("utf-8")
        varint(len(tb), blk); blk += tb
        varint(len(postings[t]), blk); varint(off, blk); varint(len(pl), blk)
    tf.write(blk)
    block_offs.append(tf.tell())

root = dict(ndocs=len(docs), doc_page=DOC_PAGE, page_offs=page_offs, first_terms=first_terms, block_offs=block_offs)
with open(os.path.join(a.out, "root.json"), "w") as f:
    json.dump(root, f, separators=(",", ":"))
sz = {n: os.path.getsize(os.path.join(a.out, n)) / 1e6 for n in ("docs.dat", "post.dat", "terms.dat", "root.json")}
print(f"built {a.out}: docs={len(docs)} terms={len(terms)} sizes(MB)={ {k: round(v,1) for k,v in sz.items()} } in {time.time()-t0:.1f}s")
