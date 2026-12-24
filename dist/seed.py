"""Seeds a mirror directory (made by `bdx-crawler mirror`) over BitTorrent: segments, dictionaries and the newest
manifest snapshot, so clients can search the index when no HTTP mirror answers. New torrents of a refreshed mirror are
picked up every minute.
Usage: python3 dist/seed.py MIRROR_DIR [PORT]   (needs libtorrent; open the port for incoming connections)"""
import glob, json, os, sys, time
import libtorrent as lt

root, port = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 6881
ses = lt.session({"listen_interfaces": f"0.0.0.0:{port}", "active_seeds": -1, "active_limit": -1, "active_dht_limit": -1,
                  "active_tracker_limit": -1, "unchoke_slots_limit": -1, "alert_mask": 0})
seen = {}
while True:
    try:
        listed = {s["id"] for s in json.load(open(f"{root}/manifest.json"))["segments"]}
    except (OSError, ValueError, KeyError):
        listed = set()
    for sub in ("t", "snap"):
        for path in glob.glob(f"{root}/{sub}/*.torrent"):
            if path in seen:
                continue
            ti = lt.torrent_info(path)
            # where the files are: snapshots in snap/, segments in the root, dictionaries in dicts/
            base = f"{root}/snap" if sub == "snap" else root if ti.name() in listed else f"{root}/dicts"
            if not os.path.exists(f"{base}/{ti.name()}"):
                continue
            seen[path] = ses.add_torrent({"ti": ti, "save_path": base})
    st = [h.status() for h in seen.values()]
    print(f"{time.strftime('%H:%M:%S')} {sum(s.is_seeding for s in st)}/{len(st)} torrents seeded, port {ses.listen_port()}, "
          f"{sum(s.num_peers for s in st)} peers, {sum(s.all_time_upload for s in st) / 1e6:.1f} MB sent", flush=True)
    time.sleep(60 if all(s.is_seeding for s in st) else 2)
