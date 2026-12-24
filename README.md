# bdx — Bit inDeX

Search every file shared in public BitTorrent swarms, and stream it right away.

bdx crawls the BitTorrent DHT for torrent metadata, publishes a full-text index of every file name as **static files**
(any CDN or HTTP server with Range support), and answers a search in **at most two rounds of parallel range reads**,
with typo tolerance and prefix search. The client then streams the chosen file from several swarms at once.

## How it works

```
DHT (BEP 5/51) ──► crawler ──► metadata (BEP 9) ──► publisher ──► index segments on R2/CDN ──► search client ──► stream
                                                                     ▲
                       other crawlers ──► ingest ──► collector ──────┘   (signed manifest, mirrors, DHT pointer)
```

- **Crawler** (`crawler/`, Rust): samples infohashes from the DHT (BEP 51 and passive listening), finds peers with
  iterative `get_peers`, fetches metadata over TCP, uTP, MSE and WebTorrent, and keeps swarm liveness fresh.
  Every infohash is deduplicated; queues live on disk and survive restarts.
- **Publisher** (`crawler/src/pubr.rs`): streams new metadata into immutable index segments every minute and merges
  them size-tiered. A search hit is visible 1–2 minutes after its metadata arrives.
- **Index format** (`crawler/src/segidx.rs`): word buckets with ready result records, a SymSpell-style deletion index
  for typos and a prefix index, zstd with trained dictionaries. Segments also carry a file-size table (copies of the
  same file across torrents) and known peers per torrent.
- **Search client** (`client-rs/search`, Rust library): searches all segments in parallel, exact words first, typo pass
  only when needed; typical latency 0.1 s for exact queries, ~1 s with typos.
- **Client** (`client-rs/bdx`, `bdx`): search files of every type, play them, download them with hash checks, browse a
  torrent's files, or take the magnet link. Terminal UI, plain or JSON output.
- **Player** (`client-rs/music`, `bdx-music` / `bdx-video`): terminal UI for music and video built on its own
  BitTorrent library (`client-rs/bt`): DHT, UDP trackers, PEX, holepunch, uTP, streaming reads, and one file
  downloaded from several swarms at once with byte-level proof that the copies match.

## Decentralization

The index does not depend on one server (`dist/`, see [dist/README.md](dist/README.md)):

1. **Anyone can crawl**: `bdx-crawler --push <ingest URL>` sends raw info dictionaries; a collector recomputes each
   infohash itself, so nobody can attach a name or files to someone else's torrent. A published Bloom filter keeps
   crawlers from fetching what the index already has.
2. **Mirrors**: manifests are signed (ed25519) and segments are content-addressed; `bdx-crawler mirror` copies an
   index to any directory served over HTTP, and the client fails over between mirrors and verifies what it reads.
3. **Federation**: the client searches several publishers (feeds) at once, each pinned by its public key.
4. **Peer-to-peer**: every segment is also a torrent with web seeds, and the newest manifest snapshot is announced as a
   signed mutable item in the DHT (BEP 44/46), so the index can be found with nothing but the publisher's key.

## Build

```sh
# crawler, publisher, collector and tools
cd crawler && cargo build --release            # target/release/bdx-crawler

# clients (playing needs mpv); installs bdx, bdx-music and bdx-video into ~/.local/bin
client-rs/install.sh
```

## Run

```sh
bdx "ubuntu 26.04"                   # search everything: terminal UI
bdx -p --type books "linux bible"    # print results; --json, --sort size|peers, -k N
bdx --get 1 --type books "linux bible"   # download the first result into ~/Downloads
bdx-music "linkin park numb"         # search and play
bdx-video "some movie 2019"          # films and series, mpv opens a window

# crawl and publish to an S3-compatible bucket (R2_ACCOUNT, R2_KEY, R2_SECRET in the environment)
bdx-crawler --duration 0 --pps 3000 --out data/ih.tsv --pub-bucket <bucket> --pub-prefix live --pub-dicts <dicts dir>

# contribute to someone else's index
bdx-crawler --push https://<ingest>/push --filter https://<index>/filter.bin
```

The crawler has no `--help`: see the header of `crawler/src/main.rs` for every flag.
Be careful with crawl rates on hosted servers: providers treat many outgoing connections to different addresses as
scanning. `--dial-rate` caps new connections per second.

## Layout

| Path | What |
|---|---|
| `crawler/` | DHT crawler, metadata fetcher, index builder and publisher, collector, mirror and DHT tools |
| `client-rs/search` | search client library |
| `client-rs/bt` | BitTorrent streaming library |
| `client-rs/bdx` | `bdx`, search client for all file types |
| `client-rs/music` | `bdx-music` / `bdx-video` terminal player |
| `dist/ingest` | Cloudflare Worker that accepts metadata from crawlers |
| `dist/serve.py`, `dist/seed.py`, `dist/p2p_check.py` | Range-capable static server and BitTorrent seeder for mirrors; end-to-end check of the peer-to-peer path |
