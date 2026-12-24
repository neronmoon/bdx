"""Level 4 check: the index without its HTTP server.
1. the newest snapshot pointer from the DHT (bdx-crawler dht-get --pubkey K),
2. the snapshot torrent fetched by web seed only (no peers, no DHT): the manifest it holds,
3. one segment torrent fetched from a peer only by magnet (metadata + data over BitTorrent): a local seeder
   that seeds it from a mirror directory stands in for any peer.
Usage: /usr/bin/python3 dist/p2p_check.py BIN PUBKEY MIRROR_URL MIRROR_DIR   (needs libtorrent)"""
import json, os, subprocess, sys, tempfile, time, urllib.request
import libtorrent as lt

def fetch(url):
    return urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "bdx-p2p-check"})).read()


BIN, PK, URL, MDIR = sys.argv[1:5]
t0 = time.time()
ptr = json.loads(subprocess.check_output([BIN, "dht-get", "--pubkey", PK, "--secs", "15"]))
print(f"1. DHT pointer: seq {ptr['seq']} -> snapshot {ptr['ih']} ({time.time() - t0:.1f} s)")

def session(port):
    return lt.session({"listen_interfaces": f"127.0.0.1:{port}", "enable_dht": False, "enable_lsd": False, "enable_upnp": False,
                       "enable_natpmp": False, "alert_mask": 0, "allow_multiple_connections_per_ip": True})

def wait(h, secs=120):
    end = time.time() + secs
    while time.time() < end:
        s = h.status()
        if s.is_seeding or s.state == lt.torrent_status.seeding:
            return True
        time.sleep(0.2)
    return False

tmp = tempfile.mkdtemp(prefix="bdx-p2p-")
# 2. snapshot by web seed only
t1 = time.time()
tb = fetch(f"{URL}/snap/{ptr['ih']}.torrent")
ti = lt.torrent_info(lt.bdecode(tb))
assert str(ti.info_hashes().v1) == ptr["ih"], "torrent does not match the pointer"
s1 = session(0)
h = s1.add_torrent({"ti": ti, "save_path": f"{tmp}/web"})
ok = wait(h)
mf = json.load(open(f"{tmp}/web/{ti.name()}"))
signed = json.loads(mf["signed"])
print(f"2. snapshot by web seed: {'OK' if ok else 'FAIL'}, {ti.total_size()} B, {len(signed['segments'])} segments, key {signed['pubkey'][:16]}… ({time.time() - t1:.1f} s)")
# 3. a segment by magnet from a peer only
seg = next(s for s in signed["segments"] if s.get("btih") and os.path.isdir(f"{MDIR}/{s['id']}"))
t2 = time.time()
st = fetch(f"{URL}/t/{seg['btih']}.torrent")
seeder = session(0)
sh = seeder.add_torrent({"ti": lt.torrent_info(lt.bdecode(st)), "save_path": MDIR, "flags": lt.torrent_flags.seed_mode})
time.sleep(1)
port = seeder.listen_port()
leech = session(0)
p = lt.parse_magnet_uri(f"magnet:?xt=urn:btih:{seg['btih']}")
p.save_path = f"{tmp}/peer"
lh = leech.add_torrent(p)
lh.connect_peer(("127.0.0.1", port))
ok = wait(lh)
ws = lh.torrent_file().web_seeds() if lh.torrent_file() else []
print(f"3. segment {seg['id']} by magnet from a peer: {'OK' if ok else 'FAIL'}, {lh.status().total_wanted} B, web seeds in metadata: {len(ws)} ({time.time() - t2:.1f} s)")
sys.exit(0 if ok else 1)
