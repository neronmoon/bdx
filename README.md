# bdx — Bit inDeX

Search every file in public torrents, not only their titles, and play or download what you find.

bdx finds torrents in the BitTorrent DHT and by asking public trackers, reads their lists of files from the swarms and makes them
searchable: about 12 million torrents with 780 million files at the end of 2026. There is nothing to register for and no site
to visit: the index is a set of static files that programs read directly, and it is being turned into a network that needs no
server at all.

## Use it

| | What it is | Works on |
|---|---|---|
| [qBittorrent plugin](libbdx/plugin) | search inside qBittorrent; one Python file | where qBittorrent does |
| [`bdx-desktop`](client-rs/desktop) | an application: search, play while downloading, download | Linux; Windows and macOS experimental |
| `bdx` | the same in a terminal, also for scripts | Linux; Windows and macOS experimental |
| `bdx-music`, `bdx-video` | terminal players that pick the best version of a song or film | Linux; Windows and macOS experimental |

![bdx-desktop: a search for Big Buck Bunny](docs/bdx-desktop.png)

Trial builds for Linux, Windows and macOS are on the [releases page](https://github.com/neronmoon/bdx/releases). Playing needs
[mpv](https://mpv.io). To build them yourself you need [Rust](https://rustup.rs) and a C compiler:

```sh
git clone https://github.com/neronmoon/bdx && cd bdx
client-rs/desktop/install.sh        # bdx-desktop, into ~/.local/bin and the application menu
client-rs/install.sh                # bdx, bdx-music and bdx-video, into ~/.local/bin
```

The plugin needs no building: take [`bdx.py`](libbdx/plugin/bdx.py) and install it in qBittorrent, Search tab → Search plugins….
The libraries that `bdx-desktop` needs are in [its README](client-rs/desktop/README.md).

```sh
bdx "ubuntu 26.04"                      # terminal interface
bdx -p --type books linux bible         # print results; --json, --sort size|peers, -k N
bdx --get 1 --type books linux bible    # download the first one into ~/Downloads
bdx-music big buck bunny
```

A file that is in several torrents is downloaded from all of their swarms at once, and the copies are compared byte by byte.

**What others see.** Who runs the index server, or the nodes you ask, sees your address and the text of your search. Peers in a
swarm see your address, as with any BitTorrent client. bdx itself collects nothing.

## What is ready

| Part | State |
|---|---|
| Crawler, index on a CDN, terminal clients | in use |
| `bdx-desktop` | in use |
| qBittorrent plugin | works with qBittorrent 5; in the trial release |
| [libbdx](libbdx): the network of nodes, releases, chats, subscriptions | an experiment. Passes its tests with up to 1000 nodes on one machine; has not run on a live network |

The clients still read the first index format (`/live` on the server), the plugin and libbdx the second one (`/net`), described in
`docs/`. The first will go when the clients have moved.

## How it works

```
BitTorrent DHT, trackers ──► crawler ──► lists of files from peers ──► index: static files ──► CDN ──► clients
                                                                                                  │
                                        libbdx: nodes keep parts of the index and answer ◄───────┘
```

- **A torrent cannot be forged**: the infohash is the hash of its list of files, and everyone checks it.
- **A search is a few parallel reads** of small ranges, so any web server that supports `Range` will do as a host.
- **Anyone can host a copy.** The list of files is signed by whoever publishes it.
- **In the network** each node keeps a stretch of the index and compares it with others who keep the same.

Read more: [the protocol](docs/protocol.md), [the index format](docs/index-format.md), [fields of releases](docs/release-fields.md), [search from a program](docs/search-api.md),
[running a crawler and mirrors](dist/README.md).

## What is where

| Path | |
|---|---|
| `libbdx/` | the library: index format, reading from a CDN, network, node; C, Python and HTTP interfaces; the plugin |
| `client-rs/bt` | a BitTorrent library made for streaming: DHT, trackers, PEX, hole punching, uTP, v2 torrents, one file from several swarms |
| `client-rs/search` | search over the first index format |
| `client-rs/bdx`, `music`, `desktop` | the clients |
| `crawler/` | the crawler and the publisher of the first format |
| `dist/` | taking in what other crawlers find, mirrors, seeding |

## Running a crawler

```sh
cd crawler && cargo build --release
target/release/bdx-crawler --duration 3600 --pps 600 --dial-rate 80 --out ih.bin --meta-out meta.jsonl
```

There is no `--help`: all flags are in the header of `crawler/src/main.rs`. **Be careful with the rates.** Hosting providers take
many connections to different addresses for scanning and cut servers off; home routers run out of memory for connections.
`--dial-rate` limits new connections per second.

## Content

bdx stores names and sizes of files, not files. It lists what is publicly shared, whatever it is; what you may download depends on
where you live. Names with signs of sexualised material involving children are refused by every part of bdx.

## License

[MIT](LICENSE-MIT) or [Apache 2.0](LICENSE-APACHE), at your option. To take part, see [CONTRIBUTING.md](CONTRIBUTING.md).
