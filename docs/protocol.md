# The bdx protocol, version 1

How nodes of the distributed bdx index find each other, keep the index together, search it and add to it.
The reference implementation is [`libbdx/`](../libbdx); where this text and the code disagree, the code is right and the
text has a mistake: please report it.

**Status: draft.** The library works and passes its tests on up to 1000 nodes on one machine with emulated delays, losses and
routers. It has not run on a large live network yet. Until version 1.0 anything here may change.

See also: [index-format.md](index-format.md) (the files), [release-fields.md](release-fields.md) (what a release may say).

## 1. Overview

bdx is a list of public torrents with all their files, kept by those who use it. There is no central server and no master key.

| Word | Meaning |
|---|---|
| **torrent** | identified by its infohash `ih`, 20 bytes; for v2 torrents the first 20 bytes of the SHA-256 |
| **record** | the name of a torrent and the list of its files with sizes |
| **part** | one of 65,536 shares of the index: `part = u16_be(ih[0..2])` |
| **circle** | all parts; after the last one comes the first |
| **segment** | parts in a row that one node keeps: `[first part, length]`, may go over the end of the circle |
| **holder** | a node whose segment has the part in question |
| **copy** | the whole index as static files over HTTP, see [index-format.md](index-format.md) |

Every node runs the same program. A node may keep nothing at all and still search and help.

## 2. Encoding

Messages, signed documents and `circle.bin` are **bencode** (BEP 3): integers, byte strings, lists, dictionaries with sorted
keys. The same data always gives the same bytes, which is what signatures need. There are no fractions.

- Unknown keys are ignored. New versions only add keys and requests; they never change the meaning of old ones.
- An **address** is 6 bytes (IPv4 and port) or 18 bytes (IPv6 and port), big-endian. Lists of addresses are cut to 8.
- A **segment** is a list of two integers, `[from, length]`; the length is 0 to 65536.

**Signatures** are Ed25519 over `"bdx1/" + kind + 0x00 + bencode(document without "sig")`. The kind (`release`, `msg`, `del`,
`hide`, `mirror`) is part of what is signed, so a document of one kind cannot be passed off as another. `circle.bin` is the
exception: its signature covers the bare bencode.

## 3. Connections

Nodes speak **QUIC** over one UDP port, which also carries their BitTorrent DHT traffic. ALPN is `bdx1`.

TLS 1.3 with raw public keys (RFC 7250) on both sides: a node *is* its Ed25519 key, there are no certificates. Session
resumption is off, so each side always proves its key.

**A request** opens a bidirectional stream and sends `u32 length (little-endian) | bencode`; the answer comes back in the same
stream in the same form. The dictionary of a request has the name of the request under `q`. A `hello` is at most 1 MB, other
messages at most 16 MB.

**A refusal** is `{ e: code, m: text }`:

| `e` | Meaning |
|---|---|
| `busy` | overloaded, or a trouble of its own: ask another node |
| `limit` | too often; `after` says in how many seconds to ask again |
| `not-mine` | this node does not keep that part |
| `bad` | the request makes no sense |
| `version` | no common version |

### 3.1. Cards and hello

A **card** says who a node is and where to find it: `{ v: 1, id: key, addr: [address], seg: segment }`. It is not signed: the
connection itself proves the key. `seg` is a hint, not a promise.

| Request | Answer |
|---|---|
| `hello { card, versions: [1], you }` | the same three keys. `you` is the address at which the other side is seen |
| `peers { part?, n? }` | `{ cards: [card] }`, up to 50 nodes it is connected to now, of those that keep `part` if one is given |

`hello` must come first; it is sent again when the segment has changed. A node learns its outside address and the kind of its
router from what others say in `you`.

### 3.2. Entry through the BitTorrent DHT

Nodes announce themselves (BEP 5 `announce_peer`) as peers of made-up infohashes:

| Infohash | Who |
|---|---|
| `sha1("bdx1/area/" + m)` | holders; `m` is the area as a decimal number, 0 to 255: the first byte of the infohashes they keep. No more than eight areas |
| `sha1("bdx1/all")` | everyone who knows fewer than 500 nodes |
| `sha1("bdx1/mirrors")` | those who publish a copy |

The `1` changes only with an incompatible protocol. A newcomer connects to whoever is announced and asks for `peers`. The DHT
is needed only for the entry; nodes remember cards between runs.

### 3.3. Routers

Ways to connect, tried in this order, each starting a little after the one before: IPv6; the address from the card; through a
common acquaintance; guessing the port. Nobody ever relays data for others.

```
A → C   meet { id: B, mark: 8 bytes, nat, addr: [address of A] }
C → B   met  { id: A, mark, nat, addr }            C puts the address at which it sees A first
B → C → A   { addr: [address of B], nat }          the same for B
```

`nat` is `?`, `open`, `cone` or `sym`. Both sides then send probes to each other's addresses and A dials. A **probe** is a UDP
packet `00 "bdxp" | u8 is it an answer | mark`; probes with a mark that `met` has not named are ignored.

If one router gives a new port to every address (`sym`) and the other does not, the first side opens 256 ports and the second
tries about 1024, ports next to the known one first. Two such routers cannot be connected; the client asks another holder.

## 4. Who keeps what

**How much.** The user sets only the upper limit. Within it a node keeps the larger of: enough for 10 copies of every part, and
1/200 of the circle, so that a search never needs more than about 200 nodes. It judges by the number of copies it sees around:
below 10 on average it grows, above 20 it shrinks, by at most a quarter a day. With fewer than 3 copies of some part it grows
at once.

**Where.** Let `net` be 7 bytes: `4, a, b, c, 0, 0, 0` for an IPv4 /24, or `6` and the first 6 bytes for an IPv6 /48, and
`H(r) = sha256("bdx1 place" + net + r)`, `r` being one byte.

- If the lowest bit of the first byte of `H(255)` is 0, the node stands **by its address**: its segment begins at the first two
  bytes (big-endian) of `H(key[31] & 7)`. Others can check this, and nobody can gather many nodes on one part.
- Otherwise it stands **where copies are fewest**: where the sum of `8^(-copies)` over the segment is the largest.

Nodes of one `net` count as one copy. A node that has not answered three comparisons in a row does not count.

A node fetches new parts before it drops old ones.

## 5. Records

A record travels as `{ ih, b: body, s: peers, t: unix time when it was first seen }`. The **body** is the same at every node:

```
body  = str name | var piece length | var number of files in the torrent | file…
file  = var number of the file | str path | var size | u8 has a root | 32 bytes "pieces root" (v2) if it has
var   = LEB128, 7 bits to a byte, low bits first;  str = var length, then UTF-8
```

Paths use `/`. Names and paths longer than 1 KB are cut. Padding files are left out, so numbers may have gaps, but they rise.
There is exactly one way to write a body, and any other is refused. The **digest** of a record is `sha256(ih + body)`, the first
8 bytes. Peers and time are not in it: nodes may differ about them.

### 5.1. Keeping in step

Holders compare digests of what they both keep:

| Request | Answer |
|---|---|
| `sync { parts, root }` | `{ parts, count, raw?, sums? }`. `parts`: what both have; `count`: records there; `raw: 1`: this node is still fetching. `sums` comes only if the roots differ: 8 bytes for each part |
| `list { part }` | `{ keys }`: for each record, 20 bytes of the infohash and 8 of the digest, sorted |
| `get { keys }` | `{ docs: [record] }`; up to 1000 infohashes, 20 bytes each. As many as fit; the rest is asked for again |

The digest of a part is `sha256` of its keys as `list` gives them; the root of a range is `sha256` of the full digests of its
parts in order.

Two different records for one infohash mean that one is forged: the node asks a live peer for the metadata and keeps the true one.

### 5.2. A new torrent

Finder: ask a holder whether it is new, then offer it to three holders in different networks.

| Request | Answer |
|---|---|
| `have { ih }` | `{ have }`: a byte 0 or 1 for each infohash; `ih` has up to 5000, one after another |
| `offer { ih, peers }` | `{ r: "taken" \| "later" \| "refused" }` |
| `record { docs }` | `{}`; up to 100 records, from holder to holder |

- **A holder believes nobody.** It connects to one of the peers itself, fetches the metadata (BEP 9) and compares the hash.
  No live peer, no record.
- A verified record goes to the other holders with `record`. They check about one in twenty with a peer; whoever sent a forged
  one is cut off for a day.
- **Ten new torrents an hour from one address.** The rule holds only while all peers of a torrent have one address (IPv4, or
  IPv6 /64). A node counts its own share: `1680 × length of the segment / 65536` a week, at least one. The rest is `later`.

Nodes find torrents by sampling the BitTorrent DHT (BEP 51) near their own segment, at most 10 packets a second each and about
20,000 a second for the whole network. Trackers that show all they have are read by a few nodes chosen by lot.

### 5.3. Peers and dead torrents

Each week five holders, those whose `sha256` of the key and the week is nearest, count the peers of a torrent through the DHT and
tell the others: `checked { counts }`, 24 bytes each: the infohash and a u32 (little-endian). The median counts.

**Many DHT nodes name peers for any infohash.** Whoever names some is asked at once about the same infohash with a random end; if
it knows peers there too, its word is not used. When nobody answers, the result is "unknown", not "none".

A torrent without a single peer for a month, after at least four checks, is removed. For three months its holders take it back
only if they find a live peer themselves.

A node that keeps nothing can help: `check { n }` gives up to 50 infohashes that seem to be dying, and
`checked { ih, peers }` hands over addresses found for one. The holder goes to that peer itself. That a helper found *nothing* is
of no use: anyone could say so.

### 5.4. The name filter

Every implementation must refuse torrents, releases and messages whose text has signs of sexualised material involving children:
when taking them in, when answering and when showing. The filter is `libbdx/index/src/banned.rs`.

## 6. Search

```
find  { what, parts, k, skip }
found { hits: [hit], more: 0 | 1, parts, seg }
```

The client divides the circle among nodes that together cover it, no more than 1/64 to one, and asks them all at once, and a copy
at the same time. `parts` in the answer is what the node has really looked through; the client asks others for the rest. `k` is
usually 3: rows of 200 nodes would be mostly thrown away. If all of them get into the top, the client asks for more with `skip`.

A node that is silent for one and a half of its usual round trip, but at least 60 ms, is not waited for: the same question goes to
another holder. After a second the client shows what it has and says how much of the index was checked.

**The query**, `what`:

| Key | Value |
|---|---|
| `in` | `torrent` |
| `terms` | a list of lists: of every inner list at least one word must be there |
| `not` | words that must not be there |
| `phrases` | lists of words that must stand side by side |
| `where` | conditions `[field, "is" \| "least" \| "most", value]`, see [release-fields.md](release-fields.md) |

No more than 64 of each, a word up to 200 bytes. How names are cut into words, and the special words `kind:video`, `size:734003200`
and `rocky_4`, is described in [index-format.md](index-format.md). The words may stand partly in the name of the torrent and
partly in the path of a file. Transliteration, the wrong keyboard layout and typos are the client's work: it puts other spellings
into `terms`.

**A hit:** `ih`, `n` name, `z` size, `c` number of files, `p` piece length, `s` peers, `t` when it was found, `m` how many files
answer, `f` up to 8 of them as `[number, path, size, root?]`.

The client orders rows itself, by how well they answer and then by peers, and checks each against the query: a node that sends
rows which do not answer, or not from its parts, is not listened to. About one range in twenty is asked of a second
holder too, to find nodes that hide something.

`near { words }` → `{ near }`: for each word (up to 32) a list of `[word of the index, torrents, letters that differ]`.

## 7. Releases

A torrent cannot change. A **release** is a card, signed by its author, with fields and a list of ordinary torrents; a new episode
is one more line in the list.

```
{ k: key of the author, s: number of the release, v: version, t: unix time,
  fields: {…}, extra: {…}, items: [{ ih, name?, fields? }], sig }
```

- Its address `rid = sha1(k + s as i64, big-endian)` never changes. Holders of the part of `rid` keep it.
- Only the author can change it. A node keeps the card with the larger `v`; of two with the same `v`, the one whose `sha256` is
  smaller, so that all nodes agree.
- `fields` must have `kind` and `title`, and there must be at least one item. A card is at most 256 KB.
- Names in `extra` are up to the author: `[a-z][a-z0-9_]{0,39}`, not a name of a standard field, up to 32 of them. A value is a
  number, a text of up to 500 characters, or a list of up to 20 of these.

`releases { what, parts, k }` → `{ docs, parts }`. `what` has `in: "release"` and any of `terms`, `where`, `author` (key), `key` (rid) and
`item` (infohash of a torrent in it).

### 7.1. The text of one torrent

Whoever creates a torrent can bind a description to it: `info.bdx.d = sha256(text)`. The text itself, up to 64 KB, is kept by the
holders as the document `about { ih, text }`. A holder asks a peer for the metadata before it believes that a text belongs to the torrent.

## 8. Chats

A chat belongs to an address `to`: the infohash of a torrent or the `rid` of a release. Anyone may read. Clients show the chat of
the release for torrents that are in one.

```
msg   { to, via?, k, t, text, pow, sig }      id = sha1(bencode of the whole message)
del   { to, id, k, sig }                      the author of the message takes it back
hide  { to, id, k, on: 0 | 1, v, sig }        the author of the release hides it, or shows it again with a larger v
```

- `text` is 1 to 512 bytes. `pow` is any number with which the `sha256` of the message without `sig` begins with 20 zero bits.
- **Only those who download may write.** A holder looks for the address of the sender among the peers of the torrent. In the chat
  of a release `via` names the torrent of the release that the sender has. The author of the release, writing with the key of the
  release, needs none of this.
- Hidden messages stay readable: a client shows that something was hidden and opens it on demand. A warning cannot be erased in silence.
- A chat has up to 256 messages, 16 from one key, and 512 marks. What nobody has read for 30 days is removed. Clients should use
  a new key for each chat.

| Request | Answer |
|---|---|
| `put { kind, doc, fwd? }` | `{ r: "ok" \| "old" }`. `kind`: `release`, `msg`, `del`, `hide` or `about`. `fwd` marks what comes from another holder |
| `msgs { to, ago? }` | `{ docs: [[kind, document]] }`, those that came in the last `ago` seconds |
| `read { to }` | `{ t }`: how many seconds ago someone read it |
| `dsync { parts, root }` | `{ parts, sums? }`: like `sync`, for releases, chats and texts |
| `dlist { part }` | `{ lines }`, 37 bytes each: u8 kind (0 release, 1 msg, 2 del, 3 hide, 4 about), 20 key, i64 version (big-endian), 8 digest |
| `dget { part, keys }` | `{ docs }`; keys are 21 bytes: kind and key |

## 9. Subscriptions

A subscription is a query that stays.

| Request | Answer |
|---|---|
| `sub { sid, what, parts, ago }` | `{ parts }`; then, for an hour, requests `event` from the other side. First comes what the node got in the last `ago` seconds |
| `unsub { sid }` | `{}` |
| `event { sid, doc: [kind, document] }` | `{}`; the kind is `torrent` (a hit) or one of those of `put` |

`what` is a query for torrents or releases, or `{ in: "message", to }` for a chat. A node takes up to 50 from one neighbour. The
subscriber renews within the hour, rather at another node, and adds a margin to `ago`: clocks are never compared, and news does
not reach all nodes at once. It drops repeats itself.

## 10. Copies

A copy has no special rights; it is a node that keeps the whole circle and puts its files somewhere. Which copies to use is up to
the application: the library has no address in it.

A copy is announced with `mirror { k, t, url, sig }`, signed by the key that signs its `circle.bin`. A card is good for 30 days. The
address must be `https` with an ordinary host name, so that nobody can be sent to a device in someone's home. How to learn of copies:

- `mirrors {}` → `{ mirrors: [mirror] }` from any node;
- `mirrors.bin` next to any copy: a bencoded list of the same;
- without QUIC: a UDP request in the form of a DHT query to those announced under `sha1("bdx1/mirrors")`:

```
{ t, y: "q", q: "bdx_mirrors", a: { id, pad } }   →   { t, y: "r", r: { id, mirrors: [mirror] } }
```

The answer is never longer than the question, or a forged return address would turn nodes into a weapon; pad the question to
1200 bytes.

## 11. What the protocol does not protect from

- **Neighbours see the text of a search and the address it comes from.** So does the operator of a copy.
- Someone with thousands of addresses can surround a part while the network is small. Copies make up for it.
- Peers can be faked: a torrent with real peers and a worthless file looks like any other.
- A stolen author's key cannot be revoked. Old versions of a card stay as they were for those who have them.
