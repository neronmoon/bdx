#!/usr/bin/python3
"""Local libtorrent swarm for protocol tests: seed A and a slow downloader B connected to it.

Prints one JSON line {"ih", "a", "b"} once both are connected, then runs until killed.
A also listens on [::1] (same port). Commands on stdin: "connect a|e PORT" makes that seed dial
127.0.0.1:PORT (trap tests: A over plain TCP, E over uTP with forced MSE).
Usage: /usr/bin/python3 local_swarm.py DIR [--files 400]
E is a second seed that requires MSE encryption.
B downloads at 2 KB/s so it stays an incomplete peer (seed-to-seed links get dropped), which keeps it in
A's PEX and lets A relay BEP 55 holepunch messages to it.
"""
import json, os, sys, time
import libtorrent as lt

d = sys.argv[1]
nfiles = int(sys.argv[sys.argv.index("--files") + 1]) if "--files" in sys.argv else 400
src = os.path.join(d, "src")
os.makedirs(src, exist_ok=True)
# many files with long names: metadata spans several 16 KiB pieces, which exercises uTP reassembly
for i in range(nfiles):
    p = os.path.join(src, f"file-{i:05d}-" + "x" * 40 + ".bin")
    if not os.path.exists(p):
        with open(p, "wb") as f:
            f.write(os.urandom(64 * 1024))
fs = lt.file_storage()
lt.add_files(fs, src)
ct = lt.create_torrent(fs, 0)
lt.set_piece_hashes(ct, d)
ti = lt.torrent_info(ct.generate())


def free_port():
    import socket
    with socket.socket() as so:
        so.bind(("127.0.0.1", 0))
        return so.getsockname()[1]


def session(port, extra=None):
    s = {"listen_interfaces": f"127.0.0.1:{port}", "enable_dht": False, "enable_lsd": False,
         "enable_upnp": False, "enable_natpmp": False, "allow_multiple_connections_per_ip": True,
         "alert_mask": 0}
    s.update(extra or {})
    return lt.session(s)


pa = free_port()
# A: dual-stack listener; dials out over plain TCP only (trap test: plaintext over TCP)
a = session(0, {"listen_interfaces": f"127.0.0.1:{pa},[::1]:{pa}", "out_enc_policy": 2, "enable_outgoing_utp": False})
b = session(0, {"download_rate_limit": 2000})
# local peers are exempt from rate limits by default: put everyone in the global (limited) class
flt = lt.ip_filter()
flt.add_rule("0.0.0.0", "255.255.255.255", 1 << lt.session.global_peer_class_id)
b.set_peer_class_filter(flt)
ha = a.add_torrent({"ti": ti, "save_path": d})
# E: a seed that requires encryption (MSE/PE, RC4 only) and drops plaintext handshakes
e = session(0, {"in_enc_policy": 0, "out_enc_policy": 0, "allowed_enc_level": 2, "enable_outgoing_tcp": False})
he = e.add_torrent({"ti": lt.torrent_info(ti), "save_path": d})
hb = b.add_torrent({"ti": lt.torrent_info(ti), "save_path": os.path.join(d, "b")})
ha.force_recheck()
he.force_recheck()
while not (ha.status().is_seeding and he.status().is_seeding):
    time.sleep(0.1)
ap, bp = a.listen_port(), b.listen_port()
hb.connect_peer(("127.0.0.1", ap))
for _ in range(100):
    if ha.status().num_peers > 0 and hb.status().num_peers > 0:
        break
    time.sleep(0.1)
print(json.dumps({"ih": str(ti.info_hashes().v1), "a": ap, "b": bp, "e": e.listen_port(), "metadata_size": ti.metadata_size(),
                  "a_peers": ha.status().num_peers}), flush=True)
for line in sys.stdin:
    w = line.split()
    if len(w) == 3 and w[0] == "connect":
        {"a": ha, "e": he}[w[1]].connect_peer(("127.0.0.1", int(w[2])))
while True:
    time.sleep(1)
