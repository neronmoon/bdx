# Decentralized bdx

## Components

1. **Collection.** A crawler started with `--push <url>/push` writes every fetched info dictionary to `<meta>.push`
   and sends new lines every minute (gzipped, up to 12 MB of lines per request) to the ingest Worker (`dist/ingest`). The Worker
   only rate-limits (per IP), size-limits and stores the batch in R2 under `incoming/<prefix>/`; the sender's IP is kept
   as a salted hash in the object name. The collector (`bdx-crawler collect`) reads the batches, **computes each
   infohash as sha1 of the info dictionary**, parses it, drops duplicates and appends new torrents to its metadata log,
   which the publisher turns into segments. A crawler that publishes can do the same itself with `--ingest <incoming prefix>`:
   one process crawls, takes other crawlers' batches and publishes. Infohashes cannot be forged this way, but torrents can be made up, so the
   collector also **samples every batch for live peers in the DHT** (12 torrents while a sender is new, 3 later; a node
   that names peers for a decoy infohash too is not believed). A batch with too few live torrents is refused; a sender
   with over 20% malformed records or under 50% live samples is banned for 24 h (`<meta>.senders.json`). If the DHT does
   not answer, batches wait. `--check-alive 0` turns the sampling off. Every `--filter-secs` it publishes `<prefix>/filter.bin`, a Bloom filter
   of known infohashes (~10 bits each); a crawler started with `--filter <url>` skips them.
2. **Signed manifests and mirrors.** With `--sign-key` the manifest carries `signed` (its own JSON as a string) and
   `sig` (ed25519); the plain fields stay at the top level for older clients. With `--content-ids 1` a segment id is
   `c` + sha256(files.json)[..24], where `files.json` lists every file of the segment with size and sha256. The client
   checks the signature, files.json against the id, root.json and dictionaries against their hashes, and moves to the
   next mirror on errors. `bdx-crawler mirror --from <url> --out <dir> --pubkey <key>` copies an index (only new
   files, hash-checked); serve the directory with any HTTP server that supports Range requests.
   Byte ranges read inside data files are not hashed: a bad mirror can break results but cannot change what the index lists.
3. **Several publishers** (first format; clients up to 2026-12-29). The client reads feeds from `$BDX_FEEDS` (JSON or a path) or `~/.config/bdx/feeds.json`:
   `[{"name": "...", "mirrors": ["https://host/prefix"], "pubkey": "<64 hex>"}]`. It searches the segments of all feeds
   at once, reads a segment shared by two feeds once, and leaves out a feed with a bad signature. Without the file it
   uses the default index, whose key is built into the client.
4. **Peer-to-peer.** With `--torrents 1` every segment is also a torrent (`<prefix>/t/<btih>.torrent`, web seeds = the
   mirrors, btih listed in the manifest). With `--snap-secs N` a manifest snapshot (`snap/<seq>.json`) is published as a
   torrent every N seconds and the publisher's key stores `{"ih": <snapshot infohash>}` as a BEP 44/46 mutable item in
   the DHT. `bdx-crawler dht-get --pubkey <key>` finds it without any server. The dictionaries are a torrent too
   (`dicts_btih` in the manifest). `bdx-crawler backfill-torrents` adds torrents to segments published without them.
   Clients of that time read the index over BitTorrent themselves when every mirror of a feed with a key fails, or when the feed
   has no mirrors: DHT pointer → snapshot → only the pieces of the segments a search touches, each checked by SHA-1,
   cached in `~/.cache/bdx/index`. Feed options: `"p2p": false` turns it off, `"peers": ["ip:port"]` adds known seeders.
   `dist/seed.py` seeds a mirror directory; `bdx-crawler magnets` prints magnet links with the mirrors as web seeds
   (`ws=`) for any BitTorrent client.

## Usage

```sh
bdx-crawler keygen --out publisher.key                       # prints the public key
bdx-crawler collect --meta-out data/collect/meta.jsonl --pub-bucket <bucket> --pub-prefix <prefix> \
  --pub-dicts <dicts dir> --pub-dict-key /<prefix>/dicts/d1 --sign-key publisher.key \
  --mirrors https://<host>/<prefix> --content-ids 1 --torrents 1 --snap-secs 1800    # R2_* in the environment
bdx-crawler --push https://<ingest>/push --filter https://<host>/<prefix>/filter.bin ...
bdx-crawler mirror --from https://<host>/<prefix> --out mirror/ --pubkey <key>
python3 dist/serve.py mirror/ 8080                            # over HTTP
python3 dist/seed.py mirror/ 6881                             # over BitTorrent, needs libtorrent
bdx-crawler magnets --from https://<host>/<prefix> --pubkey <key>
python3 dist/p2p_check.py bdx-crawler <pubkey> https://<host>/<prefix> mirror/   # needs libtorrent
```

Ingest Worker: `cd dist/ingest && npx wrangler deploy`, then `npx wrangler secret put SALT`; set `INCOMING` in
`wrangler.toml` to the collector's `--incoming` (or the crawler's `--ingest`) prefix. All publisher options are off by default.

## Verified (2026-12-24)

| Check | Result |
|---|---|
| Crawler → ingest → collector → segments | 2.7k torrents, 0 bad records, ~20 s from batch to index |
| Upload size | ~60 KB per torrent (info dictionary with piece hashes) |
| Signature: right key / wrong key | searches / rejected |
| Mirror copy, then a dead first mirror | 33 files, 15.7 MB; rerun fetches 0; search served by the copy |
| One byte changed in a mirror's root.json | rejected by hash |
| Two publishers with different keys | both verified, results merged |
| DHT put / get on the live network | stored on 7–8 nodes, found by another process in 15 s |
| DHT pointer → snapshot by web seed only → segment by magnet from a peer only | OK / OK (1.4 s) / OK (1.8 s) |
| Liveness check: 60 crawled torrents / 30 random infohashes | 60 alive / 0 alive |
| 13 batches: honest, made-up, malformed, mixed, a trusted sender turning bad | all 278 honest torrents published, no made-up one; 3 senders banned |
| Search with no HTTP mirror (DHT pointer, then a local seeder) | same results as over HTTP; open 3 s, search 10–290 ms |
| Search with a dead mirror | falls back to BitTorrent, open 6.5 s |

This is the publisher of the first index format. The default index (https://bdx.balc.one/net) has the second format
(`docs/`): its crawler runs with `--pub-raw 1`, which writes archives of new torrents instead of segments, a timer makes
layers of the index from them, and batches from other crawlers are taken by the crawler itself. To contribute:

```sh
bdx-crawler --duration 86400 --pps 600 --dial-rate 80 --meta-conc 150 --out ih.bin --meta-out meta.jsonl \
  --push https://bdx-ingest.krasnoperov-vital.workers.dev/push --filter https://bdx.balc.one/net/filter.bin
```

## Limits

- Sampling is statistical: a trusted sender can slip in a small share of made-up torrents.
- A sender is an IP address: bans do not stop someone with many addresses.
- Byte ranges read over HTTP inside data files are not hashed (over BitTorrent they are).
- Not tested yet: finding an index seeder through the DHT alone. In the checks the seeder's address was given in the feed
  (`"peers"`), because it ran behind the same home NAT as the client. Seeders need a port reachable from outside.
- The client uploads only while it downloads; the index needs seeders (`dist/seed.py` or any BitTorrent client).
