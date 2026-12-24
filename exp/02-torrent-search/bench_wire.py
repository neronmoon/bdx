"""Same search, but the reader is a minimal own BitTorrent peer-wire client (asyncio).

It stays 'interested' for the whole session (so the seeder never chokes it between rounds) and
sends requests for every block of a round at once. Seeder = stock libtorrent behind the NetSim link.
Pieces are verified against the SHA-1 hashes from the .torrent.
"""
import argparse, asyncio, hashlib, os, random, struct, sys, time
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "01-paged-search"))
sys.path.insert(0, HERE)
import libtorrent as lt
from invlib import Index, FileRemote, make_queries
from netsim import NetSim

p = argparse.ArgumentParser()
p.add_argument("--idx", required=True)
p.add_argument("--piece", type=int, default=16384)
p.add_argument("--rtt", type=float, default=0.3)
p.add_argument("--bw", type=float, default=5e6)
p.add_argument("--n", type=int, default=30)
p.add_argument("--seed", type=int, default=1)
p.add_argument("--chunk", type=int, default=65536)
p.add_argument("--direct", action="store_true", help="connect straight to the seeder, no NetSim (measures client+seeder overhead)")
p.add_argument("-v", action="store_true")
a = p.parse_args()

idx_dir = os.path.abspath(a.idx)
tpath = f"{idx_dir}-p{a.piece}.torrent"
assert os.path.exists(tpath), "run bench_torrent.py once to create the .torrent"
ti = lt.torrent_info(tpath)
fs = ti.files()
offsets = {os.path.basename(fs.file_path(i)): fs.file_offset(i) for i in range(fs.num_files())}
PS, NP, TOTAL = ti.piece_length(), ti.num_pieces(), ti.total_size()
INFOHASH = ti.info_hashes().v1.to_bytes()
HASHES = [ti.hash_for_piece(i) for i in range(NP)]
BLOCK = 16384

base = random.Random().randint(20000, 40000)
SEED_PORT, PROXY_PORT = base, base + 1
seeder = lt.session({"listen_interfaces": f"127.0.0.1:{SEED_PORT}", "enable_dht": False, "enable_lsd": False,
                     "enable_upnp": False, "enable_natpmp": False, "enable_outgoing_utp": False,
                     "enable_incoming_utp": False, "unchoke_slots_limit": -1})
sp = lt.add_torrent_params(); sp.ti = ti; sp.save_path = os.path.dirname(idx_dir); sp.flags |= lt.torrent_flags.seed_mode
seeder.add_torrent(sp)
if a.direct:
    PROXY_PORT = SEED_PORT
else:
    NetSim(PROXY_PORT, SEED_PORT, rtt=a.rtt, down_bps=a.bw)

def piece_len(i):
    return PS if i < NP - 1 else TOTAL - PS * (NP - 1)

class Peer:
    async def connect(self):
        self.r, self.w = await asyncio.open_connection("127.0.0.1", PROXY_PORT)
        self.w.write(bytes([19]) + b"BitTorrent protocol" + bytes(8) + INFOHASH + os.urandom(20))
        hs = await self.r.readexactly(68)
        assert hs[28:48] == INFOHASH
        self.waiting = {}; self.unchoked = asyncio.Event()
        asyncio.ensure_future(self.reader())
        self.w.write(struct.pack(">IB", 1, 2))  # interested, and we never say not-interested
        await self.w.drain()
        await asyncio.wait_for(self.unchoked.wait(), 10)

    async def reader(self):
        while True:
            ln = struct.unpack(">I", await self.r.readexactly(4))[0]
            if ln == 0:
                continue
            msg = await self.r.readexactly(ln)
            mid = msg[0]
            if mid == 1:
                self.unchoked.set()
            elif mid == 0:
                self.unchoked.clear()
            elif mid == 7:
                idx, begin = struct.unpack(">II", msg[1:9])
                fut = self.waiting.pop((idx, begin), None)
                if fut and not fut.done():
                    fut.set_result(msg[9:])

    async def fetch_pieces(self, pieces):
        futs = {}
        for pc in pieces:
            pl = piece_len(pc)
            for b in range(0, pl, BLOCK):
                f = asyncio.get_event_loop().create_future()
                self.waiting[(pc, b)] = f; futs[(pc, b)] = f
                self.w.write(struct.pack(">IBIII", 13, 6, pc, b, min(BLOCK, pl - b)))
        await self.w.drain()
        try:
            await asyncio.wait_for(asyncio.shield(asyncio.gather(*futs.values())), 30)
        except asyncio.TimeoutError:
            left = [k for k, f in futs.items() if not f.done()]
            raise TimeoutError(f"{len(left)}/{len(futs)} blocks missing, e.g. {left[:3]}, unchoked={self.unchoked.is_set()}")
        out = {}
        for pc in pieces:
            data = b"".join(futs[(pc, b)].result() for b in range(0, piece_len(pc), BLOCK))
            assert hashlib.sha1(data).digest() == HASHES[pc], f"hash mismatch piece {pc}"
            out[pc] = data
        return out

class WireRemote:
    def __init__(self, peer, loop):
        self.peer, self.loop = peer, loop; self.cache = {}; self.rounds = 0; self.pieces = 0; self.log = []
    def round(self, reqs):
        t0 = time.time(); self.rounds += 1
        spans, need = [], set()
        for name, off, ln in reqs:
            g = offsets[name] + off
            if ln > 0:
                need.update(range(g // PS, (g + ln - 1) // PS + 1))
            spans.append((g, ln))
        missing = sorted(need - self.cache.keys())
        if missing:
            self.cache.update(asyncio.run_coroutine_threadsafe(self.peer.fetch_pieces(missing), self.loop).result())
        self.pieces += len(missing); self.log.append((len(missing), round(time.time() - t0, 2)))
        out = []
        for g, ln in spans:
            b = bytearray(); pos = g
            while pos < g + ln:
                pc = pos // PS; po = pos - pc * PS; take = min(PS - po, g + ln - pos)
                b += self.cache[pc][po:po + take]; pos += take
            out.append(bytes(b))
        return out

import threading
loop = asyncio.new_event_loop()
threading.Thread(target=loop.run_forever, daemon=True).start()
peer = Peer()
time.sleep(0.5)
asyncio.run_coroutine_threadsafe(peer.connect(), loop).result(20)

idx = Index(os.path.join(idx_dir, "root.json"))
qs = make_queries(idx, FileRemote(idx_dir), a.n, a.seed)
rows = []
for i, (ih, q) in enumerate(qs):
    fr = FileRemote(idx_dir); ids = idx.search(fr, q, chunk=a.chunk)
    if ids: idx.read_docs(fr, ids)
    model = fr.rounds * a.rtt + fr.bytes / a.bw
    rem = WireRemote(peer, loop)  # fresh cache per query: cold data, warm connection
    t0 = time.time()
    ids = idx.search(rem, q, chunk=a.chunk)
    docs = idx.read_docs(rem, ids) if ids else {}
    dt = time.time() - t0
    rows.append(dict(t=dt, model=model, pieces=rem.pieces, hit=any(v[0] == ih for v in docs.values())))
    if a.v:
        print(f"q{i:<3} {' '.join(q)[:30]:30} real={dt:5.2f}s model={model:5.2f}s rounds={rem.rounds} pieces={rem.pieces} {rem.log}", flush=True)

def pct(xs, q):
    xs = sorted(xs); return xs[min(len(xs) - 1, int(q * len(xs)))]
T = [r["t"] for r in rows]; M = [r["model"] for r in rows]; P = [r["pieces"] for r in rows]
print(f"own-wire piece={PS//1024}K rtt={a.rtt*1000:.0f}ms bw={a.bw/1e6:.0f}MB/s n={len(rows)}  "
      f"real p50={pct(T,.5):.2f}s p95={pct(T,.95):.2f}s max={max(T):.2f}s  model p50={pct(M,.5):.2f}s p95={pct(M,.95):.2f}s  "
      f"pieces p50={pct(P,.5)} ({pct(P,.5)*PS/1024:.0f}KB)  recall20={sum(r['hit'] for r in rows)/len(rows):.2f}  {'PASS' if pct(T,.95) <= 3 else 'FAIL'}")
