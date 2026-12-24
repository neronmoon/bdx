"""How cheaply can we keep 'who has what' fresh in the Mainline DHT?

1. Full lookup (iterative get_peers) for every input infohash: peers, holders (nodes that returned
   peers) and the 8 closest responding nodes (where announces are stored).
2. Cohort = hashes that had peers. At each --at minute mark, refresh = one round of get_peers to the
   stored holders + closest nodes only (no lookup). Measure how many still answer with peers.
3. Control at each mark: a fresh full lookup for a random subset; recall of the cheap refresh vs it.

Traffic: outgoing UDP only, paced by --pps, every query marked read-only (BEP 43) so other nodes don't
put us in their routing tables. No TCP, no announce_peer. A watchdog stops the run if the host loses
outside connectivity (a provider null route shows up exactly like that).
Usage: python3 dht_refresh.py --hashes ih.txt --nodes nodes.txt --out DIR [--n 12000] [--at 10,30,60,180] [--pps 1500]
"""
import argparse, asyncio, bisect, json, os, random, socket, struct, subprocess, sys, time

# --- bencode -------------------------------------------------------------------------------
def benc(x):
    if isinstance(x, int): return b"i%de" % x
    if isinstance(x, (bytes, bytearray)): return b"%d:%s" % (len(x), x)
    if isinstance(x, str): return benc(x.encode())
    if isinstance(x, list): return b"l" + b"".join(benc(i) for i in x) + b"e"
    if isinstance(x, dict): return b"d" + b"".join(benc(k) + benc(x[k]) for k in sorted(x)) + b"e"
    raise TypeError(type(x))

def bdec(b, i=0):
    c = b[i:i + 1]
    if c == b"i": j = b.index(b"e", i); return int(b[i + 1:j]), j + 1
    if c == b"l":
        i += 1; out = []
        while b[i:i + 1] != b"e": v, i = bdec(b, i); out.append(v)
        return out, i + 1
    if c == b"d":
        i += 1; out = {}
        while b[i:i + 1] != b"e": k, i = bdec(b, i); v, i = bdec(b, i); out[k] = v
        return out, i + 1
    j = b.index(b":", i); n = int(b[i:j]); return b[j + 1:j + 1 + n], j + 1 + n

def xor(a, b): return int.from_bytes(a, "big") ^ int.from_bytes(b, "big")

def public(ip):
    o = [int(x) for x in ip.split(".")]
    return not (o[0] in (0, 10, 127) or o[0] >= 224 or (o[0] == 172 and 16 <= o[1] < 32) or (o[0] == 192 and o[1] == 168)
                or (o[0] == 169 and o[1] == 254) or (o[0] == 100 and 64 <= o[1] < 128))

def parse_nodes(s):
    out = []
    for k in range(0, len(s) - 25, 26):
        ip = socket.inet_ntoa(s[k + 20:k + 24]); port = struct.unpack(">H", s[k + 24:k + 26])[0]
        if port and public(ip): out.append((s[k:k + 20], (ip, port)))
    return out

def parse_values(vs):
    out = set()
    for v in vs if isinstance(vs, list) else []:
        if isinstance(v, bytes) and len(v) == 6:
            ip = socket.inet_ntoa(v[:4]); port = struct.unpack(">H", v[4:])[0]
            if port and public(ip): out.add(f"{ip}:{port}")
    return out

# --- DHT client ----------------------------------------------------------------------------
class Dht(asyncio.DatagramProtocol):
    def __init__(self, pps):
        self.pps = pps; self.next = 0.0; self.tid = 0; self.pend = {}
        self.sent = self.recv = 0; self.id = os.urandom(20)
        self.ids = []; self.addr = {}  # sorted node ids, id -> addr

    def connection_made(self, tr): self.tr = tr

    def datagram_received(self, data, a):
        try: m, _ = bdec(data)
        except Exception: return
        if not isinstance(m, dict): return
        f = self.pend.get(m.get(b"t"))
        if f and not f.done(): self.recv += 1; f.set_result(m)

    def add(self, nid, a):
        if nid not in self.addr:
            self.addr[nid] = a; bisect.insort(self.ids, nid)
        else:
            self.addr[nid] = a

    def nearest(self, t, k):
        i = bisect.bisect(self.ids, t)
        win = self.ids[max(0, i - 48):i + 48]
        return [(n, self.addr[n]) for n in sorted(win, key=lambda n: xor(n, t))[:k]]

    async def query(self, a, q, args, timeout=1.5):
        now = time.monotonic(); t = max(now, self.next); self.next = t + 1.0 / self.pps
        if t > now: await asyncio.sleep(t - now)
        self.tid = (self.tid + 1) & 0xFFFFFFFF; tid = struct.pack(">I", self.tid)
        f = asyncio.get_running_loop().create_future(); self.pend[tid] = f
        args = dict(args, id=self.id)
        try:
            self.tr.sendto(benc({"t": tid, "y": "q", "q": q, "a": args, "ro": 1}), a); self.sent += 1
            m = await asyncio.wait_for(f, timeout)
            r = m.get(b"r")
            if isinstance(r, dict) and isinstance(r.get(b"id"), bytes) and len(r[b"id"]) == 20: self.add(r[b"id"], a)
            return r if isinstance(r, dict) else None
        except (asyncio.TimeoutError, OSError):
            return None
        finally:
            self.pend.pop(tid, None)

async def lookup(d, ih, budget=80, alpha=6):
    """Iterative get_peers until the 8 closest known nodes have all been asked."""
    cand = {a: n for n, a in d.nearest(ih, 16)}
    asked = set(); resp = {}; peers = set(); holders = set(); pk = 0
    while pk < budget:
        order = sorted(cand.items(), key=lambda x: xor(x[1], ih))
        if not order or all(a in asked for a, _ in order[:8]): break
        batch = [(a, n) for a, n in order[:16] if a not in asked][:alpha]
        if not batch: break
        asked.update(a for a, _ in batch); pk += len(batch)
        rs = await asyncio.gather(*(d.query(a, "get_peers", {"info_hash": ih}) for a, _ in batch))
        for (a, n), r in zip(batch, rs):
            if r is None: cand.pop(a, None); continue
            resp[a] = n
            v = parse_values(r.get(b"values"))
            if v: holders.add(a); peers |= v
            for nid, na in parse_nodes(r.get(b"nodes") or b""):
                d.add(nid, na)
                if na not in asked and na not in cand: cand[na] = nid
    closest = [a for a, n in sorted(resp.items(), key=lambda x: xor(x[1], ih))[:8]]
    return {"peers": peers, "holders": holders, "closest": closest, "pk": pk, "resp": len(resp)}

async def refresh(d, ih, nodes):
    rs = await asyncio.gather(*(d.query(a, "get_peers", {"info_hash": ih}, timeout=2.0) for a in nodes))
    peers = set(); ans = withv = 0
    for r in rs:
        if r is None: continue
        ans += 1; v = parse_values(r.get(b"values"))
        if v: withv += 1; peers |= v
    return {"peers": peers, "ans": ans, "withv": withv, "pk": len(nodes)}

async def pool(coros, conc):
    sem = asyncio.Semaphore(conc)
    async def one(c):
        async with sem: return await c
    return await asyncio.gather(*(one(c) for c in coros))

async def watchdog(log):
    fails = 0
    while True:
        await asyncio.sleep(30)
        p = await asyncio.create_subprocess_exec("ping", "-c1", "-W3", "1.1.1.1", stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        fails = 0 if await p.wait() == 0 else fails + 1
        if fails >= 3:
            log({"event": "watchdog_stop", "why": "no outside connectivity for 90 s"}); os._exit(3)

async def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hashes", required=True); ap.add_argument("--nodes", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--n", type=int, default=12000); ap.add_argument("--at", default="10,30,60,180")
    ap.add_argument("--pps", type=int, default=1500); ap.add_argument("--control", type=int, default=300)
    ap.add_argument("--conc", type=int, default=150)
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    lf = open(os.path.join(a.out, "log.jsonl"), "a")
    T0 = time.time()
    def log(x):
        x = dict(x, t=round(time.time() - T0, 1)); lf.write(json.dumps(x) + "\n"); lf.flush(); print(json.dumps(x), flush=True)

    loop = asyncio.get_running_loop()
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8 << 20); s.bind(("0.0.0.0", 0))
    _, d = await loop.create_datagram_endpoint(lambda: Dht(a.pps), sock=s)
    asyncio.create_task(watchdog(log))

    # bootstrap: saved nodes + routers, then find_node toward random targets until the table is large
    seeds = []
    for l in open(a.nodes):
        h, _, p = l.strip().rpartition(":")
        if h and p.isdigit() and "." in h: seeds.append((h, int(p)))
    for h in ("router.bittorrent.com", "dht.transmissionbt.com", "router.utorrent.com"):
        try: seeds.append((socket.gethostbyname(h), 6881))
        except OSError: pass
    random.shuffle(seeds)
    await pool([d.query(x, "find_node", {"target": os.urandom(20)}) for x in seeds[:1500]], a.conc)
    while len(d.ids) < 30000:
        before = len(d.ids)
        tg = [os.urandom(20) for _ in range(300)]
        await pool([d.query(na, "find_node", {"target": t}) for t in tg for _, na in d.nearest(t, 3)], a.conc)
        if len(d.ids) - before < 500: break
    log({"event": "bootstrap", "nodes": len(d.ids), "sent": d.sent, "recv": d.recv})

    hs = []
    for l in open(a.hashes):
        try: hs.append(bytes.fromhex(l.split()[0]))
        except (ValueError, IndexError): pass
    hs = hs[-a.n:]
    s0 = d.sent; t0 = time.time()
    res = await pool([lookup(d, ih) for ih in hs], a.conc)
    cohort = {ih: r for ih, r in zip(hs, res) if r["peers"]}
    log({"event": "initial", "hashes": len(hs), "with_peers": len(cohort), "pct_with_peers": round(100 * len(cohort) / max(1, len(hs)), 1),
         "pk_per_lookup": round((d.sent - s0) / max(1, len(hs)), 1), "secs": round(time.time() - t0), "nodes": len(d.ids),
         "peers_mean": round(sum(len(r["peers"]) for r in cohort.values()) / max(1, len(cohort)), 1),
         "holders_mean": round(sum(len(r["holders"]) for r in cohort.values()) / max(1, len(cohort)), 1)})
    tstart = time.time()
    for at in [float(x) for x in a.at.split(",")]:
        wait = tstart + at * 60 - time.time()
        if wait > 0: await asyncio.sleep(wait)
        keys = list(cohort)
        s0 = d.sent; t0 = time.time()
        rr = await pool([refresh(d, ih, list(dict.fromkeys(list(cohort[ih]["holders"]) + cohort[ih]["closest"]))[:12]) for ih in keys], a.conc)
        ref = dict(zip(keys, rr))
        pk_ref = (d.sent - s0) / max(1, len(keys)); secs_ref = time.time() - t0
        alive = sum(1 for r in rr if r["peers"]); ans = sum(r["ans"] for r in rr); asked = sum(r["pk"] for r in rr)
        still = [len(ref[ih]["peers"] & cohort[ih]["peers"]) / len(cohort[ih]["peers"]) for ih in keys if ref[ih]["peers"]]
        # control: full lookup now on a random subset
        ctl = random.sample(keys, min(a.control, len(keys)))
        s1 = d.sent
        full = await pool([lookup(d, ih) for ih in ctl], a.conc)
        pk_full = (d.sent - s1) / max(1, len(ctl))
        live = [(ih, f) for ih, f in zip(ctl, full) if f["peers"]]
        hit = sum(1 for ih, f in live if ref[ih]["peers"]) / max(1, len(live))
        recall = sum(len(ref[ih]["peers"] & f["peers"]) / len(f["peers"]) for ih, f in live) / max(1, len(live))
        log({"event": "refresh", "at_min": at, "cohort": len(keys), "pct_alive_by_refresh": round(100 * alive / max(1, len(keys)), 1),
             "pct_nodes_answered": round(100 * ans / max(1, asked), 1), "pk_per_refresh": round(pk_ref, 1), "refresh_secs": round(secs_ref),
             "pct_initial_peers_still_listed": round(100 * sum(still) / max(1, len(still)), 1),
             "control_n": len(ctl), "pct_control_with_peers": round(100 * len(live) / max(1, len(ctl)), 1),
             "pct_refresh_hit_when_full_has_peers": round(100 * hit, 1), "refresh_recall_of_full_peers": round(100 * recall, 1),
             "pk_per_full_lookup": round(pk_full, 1), "sent": d.sent, "recv": d.recv})
    log({"event": "done", "sent": d.sent, "recv": d.recv, "secs": round(time.time() - T0)})

if __name__ == "__main__":
    asyncio.run(main())
