"""Search the bdx index through a real BitTorrent swarm (libtorrent) over a simulated WAN link.

seeder (libtorrent, has the index) <-- NetSim proxy (delay + bandwidth) <-- leecher (libtorrent, empty)

For every query a fresh leecher torrent is added (cold data, but the peer connection is set up
before the timer starts). Each 'round' of index reads becomes set_piece_deadline() on the pieces
it needs; the round ends when all those pieces arrived.
"""
import argparse, os, random, shutil, sys, time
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
p.add_argument("--tmp", required=True)
p.add_argument("-v", action="store_true")
p.add_argument("--tick", type=int, default=500, help="libtorrent tick_interval ms")
p.add_argument("--keepalive", action="store_true", help="low-priority background prefetch of terms.dat keeps the peer interested/unchoked")
a = p.parse_args()

idx_dir = os.path.abspath(a.idx)
tpath = f"{idx_dir}-p{a.piece}.torrent"
if not os.path.exists(tpath):
    fs = lt.file_storage(); lt.add_files(fs, idx_dir)
    ct = lt.create_torrent(fs, a.piece, flags=lt.create_torrent.v1_only)
    lt.set_piece_hashes(ct, os.path.dirname(idx_dir))
    open(tpath, "wb").write(lt.bencode(ct.generate()))
ti = lt.torrent_info(tpath)
files = ti.files()
offsets = {os.path.basename(files.file_path(i)): files.file_offset(i) for i in range(files.num_files())}
PS, NP = ti.piece_length(), ti.num_pieces()

base = random.Random().randint(20000, 40000)
SEED_PORT, PROXY_PORT, LEECH_PORT = base, base + 1, base + 2
def session(port):
    return lt.session({
        "listen_interfaces": f"127.0.0.1:{port}", "enable_dht": False, "enable_lsd": False,
        "enable_upnp": False, "enable_natpmp": False, "enable_outgoing_utp": False,
        "enable_incoming_utp": False, "allow_multiple_connections_per_ip": True,
        "alert_mask": lt.alert.category_t.all_categories, "unchoke_slots_limit": -1,
        "close_redundant_connections": False, "tick_interval": a.tick,
    })
seeder = session(SEED_PORT)
sp = lt.add_torrent_params(); sp.ti = ti; sp.save_path = os.path.dirname(idx_dir)
sp.flags |= lt.torrent_flags.seed_mode
seeder.add_torrent(sp)
NetSim(PROXY_PORT, SEED_PORT, rtt=a.rtt, down_bps=a.bw)
leecher = session(LEECH_PORT)

class TorrentRemote:
    def __init__(self, h):
        self.h = h; self.cache = {}; self.rounds = 0; self.pieces = 0; self.log = []
    def round(self, reqs):
        self.rounds += 1
        _t0 = time.time()
        spans = []
        need = set()
        for name, off, ln in reqs:
            g = offsets[name] + off
            ps = range(g // PS, (g + ln - 1) // PS + 1) if ln > 0 else range(0)
            need.update(ps); spans.append((g, ln))
        missing = need - self.cache.keys()
        for pc in sorted(missing):
            self.h.set_piece_deadline(pc, 0, lt.deadline_flags_t.alert_when_available)
        self.pieces += len(missing)
        t_end = time.time() + 20
        while not need <= self.cache.keys():
            if time.time() > t_end:
                miss = sorted(need - self.cache.keys())
                st = self.h.status()
                info = [(m, self.h.have_piece(m), self.h.piece_priority(m)) for m in miss[:5]]
                pi = [(x.flags, x.downloading_piece_index, x.num_pieces) for x in self.h.get_peer_info()]
                raise TimeoutError(f"pieces not arriving: {info} state={st.state} peers={st.num_peers} peerinfo={pi}")
            leecher.wait_for_alert(50)
            for al in leecher.pop_alerts():
                if isinstance(al, lt.read_piece_alert) and not al.error.value():
                    self.cache[al.piece] = bytes(al.buffer)
            seeder.pop_alerts()
        self.log.append((len(missing), round(time.time() - _t0, 2)))
        out = []
        for g, ln in spans:
            b = bytearray()
            pos = g
            while pos < g + ln:
                pc = pos // PS; po = pos - pc * PS; take = min(PS - po, g + ln - pos)
                b += self.cache[pc][po:po + take]; pos += take
            out.append(bytes(b))
        return out

idx = Index(os.path.join(idx_dir, "root.json"))
qs = make_queries(idx, FileRemote(idx_dir), a.n, a.seed)
os.makedirs(a.tmp, exist_ok=True)
rows = []
for i, (ih, q) in enumerate(qs):
    # model estimate for the same query
    fr = FileRemote(idx_dir); ids = idx.search(fr, q, chunk=a.chunk)
    if ids: idx.read_docs(fr, ids)
    model = fr.rounds * a.rtt + fr.bytes / a.bw
    # real torrent
    lp = lt.add_torrent_params(); lp.ti = ti; lp.save_path = os.path.join(a.tmp, f"q{i}")
    prio = [0] * NP
    if a.keepalive:
        g0 = offsets["terms.dat"]; g1 = g0 + files.file_size([i for i in range(files.num_files()) if os.path.basename(files.file_path(i)) == "terms.dat"][0])
        for pc in range(g0 // PS, (g1 - 1) // PS + 1):
            prio[pc] = 1
    lp.piece_priorities = prio
    h = leecher.add_torrent(lp)
    h.connect_peer(("127.0.0.1", PROXY_PORT))
    t_end = time.time() + 15
    while h.status().num_peers < 1 and time.time() < t_end:
        time.sleep(0.02); leecher.pop_alerts()
    time.sleep(2 * a.rtt); leecher.pop_alerts()
    rem = TorrentRemote(h)
    t0 = time.time()
    ids = idx.search(rem, q, chunk=a.chunk)
    docs = idx.read_docs(rem, ids) if ids else {}
    dt = time.time() - t0
    hit = any(v[0] == ih for v in docs.values())
    rows.append(dict(t=dt, model=model, rounds=rem.rounds, pieces=rem.pieces, hit=hit))
    if a.v:
        print(f"q{i:<3} {' '.join(q)[:30]:30} real={dt:5.2f}s model={model:5.2f}s rounds={rem.rounds} pieces={rem.pieces} ({rem.pieces*PS/1024:.0f}KB) rounds(pieces,s)={rem.log}", flush=True)
    leecher.remove_torrent(h, lt.session.delete_files)
    shutil.rmtree(lp.save_path, ignore_errors=True)

def pct(xs, q):
    xs = sorted(xs); return xs[min(len(xs) - 1, int(q * len(xs)))]
T = [r["t"] for r in rows]; M = [r["model"] for r in rows]; P = [r["pieces"] for r in rows]
ok = pct(T, .95) <= 3
print(f"{'keepalive ' if a.keepalive else ''}tick={a.tick}ms piece={PS//1024}K rtt={a.rtt*1000:.0f}ms bw={a.bw/1e6:.0f}MB/s n={len(rows)}  "
      f"real p50={pct(T,.5):.2f}s p95={pct(T,.95):.2f}s max={max(T):.2f}s  model p50={pct(M,.5):.2f}s p95={pct(M,.95):.2f}s  "
      f"pieces p50={pct(P,.5)} ({pct(P,.5)*PS/1024:.0f}KB)  recall20={sum(r['hit'] for r in rows)/len(rows):.2f}  {'PASS' if ok else 'FAIL'}")
