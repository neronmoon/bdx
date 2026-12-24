# Decentralized bdx

## Components

1. **Collection.** A crawler started with `--push <url>/push` writes every fetched info dictionary to `<meta>.push`
   and sends new lines every minute (gzipped, up to 4 MB per request) to the ingest Worker (`dist/ingest`). The Worker
   only rate-limits (per IP), size-limits and stores the batch in R2 under `incoming/<prefix>/`; the sender's IP is kept
   as a salted hash in the object name. The collector (`bdx-crawler collect`) reads the batches, **computes each
   infohash as sha1 of the info dictionary**, parses it, drops duplicates and appends new torrents to its metadata log,
   which the publisher turns into segments. Every `--filter-secs` it publishes `<prefix>/filter.bin`, a Bloom filter
   of known infohashes (~10 bits each); a crawler started with `--filter <url>` skips them.
2. **Signed manifests and mirrors.** With `--sign-key` the manifest carries `signed` (its own JSON as a string) and
   `sig` (ed25519); the plain fields stay at the top level for older clients. With `--content-ids 1` a segment id is
   `c` + sha256(files.json)[..24], where `files.json` lists every file of the segment with size and sha256. The client
   checks the signature, files.json against the id, root.json and dictionaries against their hashes, and moves to the
   next mirror on errors. `bdx-crawler mirror --from <url> --out <dir> --pubkey <key>` copies an index (only new
   files, hash-checked); serve the directory with any HTTP server that supports Range requests.
   Byte ranges read inside data files are not hashed: a bad mirror can break results but cannot change what the index lists.
3. **Several publishers.** The client reads feeds from `$BDX_FEEDS` (JSON or a path) or `~/.config/bdx/feeds.json`:
   `[{"name": "...", "mirrors": ["https://host/prefix"], "pubkey": "<64 hex>"}]`. It searches the segments of all feeds
   at once, reads a segment shared by two feeds once, and leaves out a feed with a bad signature. Without the file it
   uses the default index, unchecked.
4. **Peer-to-peer.** With `--torrents 1` every segment is also a torrent (`<prefix>/t/<btih>.torrent`, web seeds = the
   mirrors, btih listed in the manifest). With `--snap-secs N` a manifest snapshot (`snap/<seq>.json`) is published as a
   torrent every N seconds and the publisher's key stores `{"ih": <snapshot infohash>}` as a BEP 44/46 mutable item in
   the DHT. `bdx-crawler dht-get --pubkey <key>` finds it without any server.

## Usage

```sh
bdx-crawler keygen --out publisher.key                       # prints the public key
bdx-crawler collect --meta-out data/collect/meta.jsonl --pub-bucket <bucket> --pub-prefix <prefix> \
  --pub-dicts <dicts dir> --pub-dict-key /<prefix>/dicts/d1 --sign-key publisher.key \
  --mirrors https://<host>/<prefix> --content-ids 1 --torrents 1 --snap-secs 1800    # R2_* in the environment
bdx-crawler --push https://<ingest>/push --filter https://<host>/<prefix>/filter.bin ...
bdx-crawler mirror --from https://<host>/<prefix> --out mirror/ --pubkey <key>
python3 dist/serve.py mirror/ 8080
BDX_FEEDS=feeds.json client-rs/target/release/examples/feeds "query"
python3 dist/p2p_check.py bdx-crawler <pubkey> https://<host>/<prefix> mirror/   # needs libtorrent
```

Ingest Worker: `cd dist/ingest && npx wrangler deploy`, then `npx wrangler secret put SALT`; set `INCOMING` in
`wrangler.toml` to the collector's `--incoming` prefix. All publisher options are off by default.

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

## Not done yet

- Spam: made-up torrents with valid hashes pass; needs sampling of live peers and per-sender bad-record counts.
- The client does not fetch the index over BitTorrent itself; magnet links do not carry web seeds (`ws=`).
