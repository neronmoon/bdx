# libbdx

A library for the distributed bdx index: search over the files of public torrents without a central server, releases that can be
updated, chats and subscriptions.

**An experiment.** It passes its tests with up to 1000 nodes on one machine with emulated delays, losses and routers, but has not
run on a live network. The interface and the protocol will change before 1.0.

| Folder | |
|---|---|
| `index/` | the file format: building, searching from a disk; `bdx-index` |
| `cdn/` | searching a copy over HTTP/2; `bdx-cdn` |
| `net/` | QUIC between nodes, routers, entry through the DHT; `bdx-probe` shows whether computers can connect through their routers |
| `node/` | a node: storage, keeping in step, search, releases, chats |
| `api/` | one set of methods with JSON, from C, Python and local HTTP; `bdx-node` |
| `examples/` | a search from C++, TypeScript and Kotlin |
| `plugin/` | the [qBittorrent plugin](plugin), plain Python |

The design is in [`docs/protocol.md`](../docs/protocol.md) and [`docs/index-format.md`](../docs/index-format.md).

## Try it

```sh
cargo build --release
target/release/bdx-cdn https://bdx.balc.one/net big buck bunny                  # search the copy on the CDN
target/release/bdx-node data --limit 500 --mirror https://bdx.balc.one/net      # a node; type a query and press Enter
```

A node joins the public BitTorrent DHT, opens a port on the router and collects torrents. `--no-dht` and `--no-router` turn these
off; `--limit 0` keeps nothing on the disk; `--http PORT` opens the methods, RSS and Torznab on 127.0.0.1.

## From other programs

**Only a search?** The package `cdn/` is enough: no node, no open port, nothing in the background. [`cdn/examples/search.rs`](cdn/examples/search.rs)
is a whole program, and the question and the answer are described in [`docs/search-api.md`](../docs/search-api.md).

Everything is a method with parameters and an answer in JSON: `search`, `torrent`, `subscribe`, `release_put`, `messages`, `status`…
The list is in `api/src/lib.rs`.

```python
import bdx                                   # api/bdx.py, needs only the standard library
node = bdx.Node("target/release/libbdx.so", dir="data", mirrors=["https://bdx.balc.one/net"])   # only searches
for hit in node.call("search", text="big buck bunny", limit=20)["hits"]:
    print(hit["peers"], hit["name"], hit["magnet"])
```

**Taking part.** Until the application says otherwise it only searches: nothing is kept, the DHT is not walked, no index is served.
`node.call("configure", role="node", disk=1 << 30, upload=100_000)` turns taking part on while it works, `role="client"` turns it off.
Ask the person once before that, and name the space and the traffic: a node answers strangers, and they see its address.

**VPN and proxy.** `address="10.8.0.2"` (our own address) or `interface="tun0"` (Linux) hold every socket of the library to that way: what cannot
leave there does not leave at all, and if the address is gone the node does not start. An address holds the packets to a VPN only if the system
routes them so; an interface always does. With `proxy="socks5h://127.0.0.1:1080"` (or `http://`) only copies are asked, names of hosts included:
the network of nodes needs UDP and is off. Without a proxy names are looked up by the system. `Cdn::open_by` takes the same settings.

**A client that has a DHT already** gives its nodes: `dht_nodes=["203.0.113.5:6881", …]` (`dht_live_nodes` in libtorrent, `with_routing_tables` in
librqbit), and the library begins with them instead of the public routers. It keeps a UDP port of its own: QUIC needs one anyway, and the
lookups of the library (samples, questions to one node) are more than librqbit offers to others.

**Memory.** About 80 MB for searches over a copy, of them `memory` bytes (32 MB) for what was read lately; a node that fills its space takes
up to 450 MB for a while. What is not needed goes back to the system every half a minute.

The library has no address of a copy in it: the application gives them. The C interface is `api/bdx.h`, five functions. The method
`http` opens the same methods, RSS and Torznab on 127.0.0.1, with a token.

## An index of your own

```sh
bdx-index build SEGMENT dump.jsonl.zst        # a line of the dump: {"ih", "name", "files": [[path, size]], "plen", "np": peers}
bdx-index find SEGMENT big buck bunny
bdx-index queries 1000 dump.jsonl.zst > q.txt
bdx-index check SEGMENT q.txt dump.jsonl.zst  # compares the answers with a full scan: PASS or FAIL
bdx-index circle KEY circle.bin https://example.com/bdx SEGMENT    # signs the list of files of a copy
```

## Tests

```sh
cargo test --release
cargo build --release -p bdx-api --examples && python3 api/tests/faces.py    # the same from Rust, C, Python and HTTP
```

They use only this computer, no outside network.
