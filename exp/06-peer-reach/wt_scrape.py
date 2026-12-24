#!/usr/bin/python3
"""How many crawled torrents have a WebTorrent (WebRTC) swarm: scrape WSS trackers.

Usage: /usr/bin/python3 wt_scrape.py GLOB [N]   ("positive" lists infohashes with WebTorrent peers)
Takes N random infohashes from crawler *.meta.jsonl files (got metadata) or *.tsv files
(discovered, minus those with metadata), asks each WebSocket tracker for
seeders/leechers (scrape, batches of 50), prints per-tracker and combined shares as JSON.
"""
import asyncio, glob, json, random, sys
import aiohttp

TRACKERS = ["wss://tracker.openwebtorrent.com/announce", "wss://tracker.webtorrent.dev",
            "wss://tracker.btorrent.xyz", "wss://tracker.files.fm:7073/announce", "wss://tracker.ghostchu-services.top"]


def load(pattern, n):
    """*.meta.jsonl: torrents we got metadata for; *.tsv: every discovered infohash minus those."""
    ih, got = set(), set()
    for f in glob.glob(pattern):
        if f.endswith(".tsv"):
            ih.update(line.split("	", 1)[0] for line in open(f, errors="replace"))
            m = f[:-4] + ".meta.jsonl"
            if glob.os.path.exists(m):
                for l in open(m, errors="replace"):
                    try:
                        got.add(json.loads(l)["ih"])
                    except Exception:  # a line still being written by a running crawl
                        pass
            continue
        for line in open(f, errors="replace"):
            try:
                ih.add(json.loads(line)["ih"])
            except Exception:
                pass
    ih = sorted(h for h in ih - got if len(h) == 40)
    random.seed(1)
    return random.sample(ih, min(n, len(ih)))


async def scrape(url, hashes):
    res = {}
    try:
        async with aiohttp.ClientSession() as s, s.ws_connect(url, timeout=aiohttp.ClientWSTimeout(ws_close=10), heartbeat=20) as ws:
            for i in range(0, len(hashes), 50):
                batch = hashes[i:i + 50]
                await ws.send_str(json.dumps({"action": "scrape",
                                              "info_hash": [bytes.fromhex(h).decode("latin1") for h in batch]}))
                try:
                    while True:
                        m = await asyncio.wait_for(ws.receive(), 15)
                        if m.type != aiohttp.WSMsgType.TEXT:
                            return {"error": f"ws {m.type}"} | res
                        d = json.loads(m.data)
                        if d.get("action") == "scrape":
                            for k, v in (d.get("files") or {}).items():
                                res[k.encode("latin1").hex()] = (v.get("complete", 0), v.get("incomplete", 0))
                            break
                except asyncio.TimeoutError:
                    return {"error": "timeout", "answered": len(res)} | res
    except Exception as e:
        return {"error": repr(e)[:200]} | res
    return res


async def main():
    hashes = load(sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 2000)
    out = await asyncio.gather(*(scrape(u, hashes) for u in TRACKERS))
    report = {"hashes": len(hashes), "trackers": {}}
    any_peers = set()
    for u, r in zip(TRACKERS, out):
        err = r.pop("error", None)
        r.pop("answered", None)
        live = {h for h, (c, i) in r.items() if c + i > 0}
        any_peers |= live
        report["trackers"][u] = {"answered": len(r), "with_peers": len(live), "error": err,
                                 "peers_total": sum(c + i for c, i in r.values())}
    report["with_peers_any"] = len(any_peers)
    report["positive"] = sorted(any_peers)
    report["share"] = round(len(any_peers) / max(len(hashes), 1), 4)
    print(json.dumps(report, indent=1))


asyncio.run(main())
