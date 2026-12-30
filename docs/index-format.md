# The index format

A bdx index is a set of static files that answers a query with a few reads, from a disk or over HTTP with `Range`. Nodes and
copies on a CDN use the same format. The code: [`libbdx/index`](../libbdx/index) (Rust) and
[`libbdx/plugin/src/bdxindex.py`](../libbdx/plugin/src/bdxindex.py) (Python, standard library only, about 450 lines).

Measured on 12.4 million torrents with 783 million files: 18.6 GB, about 24 bytes per file.

## Files

All numbers are little-endian. Every file is cut into pieces of 16 MB: `rec.000.bin`, `rec.001.bin`… A CDN fetches a whole
object before it answers the first request for a range of it, so pieces must be small.

| File | Contents | Address |
|---|---|---|
| `terms` | word → its list of groups | page `crc32(word) × pages >> 32`, 2 KB each |
| `post` | the lists | from `terms` |
| `rec` | records: names and files | the number of a group is its address |
| `tor` | the first group of each torrent, u32 | number of the torrent × 4 |
| `live` | peers of each torrent, u8 | number of the torrent |
| `hint` | words for correcting typos | page by the crc32 of a word, or of a word without one letter |
| `addr` | peers of each torrent; only in copies, and may be missing | page by the infohash |

**Torrents are numbered from the most popular one**, and groups follow them. The start of any list is what people want.

**A group** is up to 64 files in a row of one torrent. Lists name groups, not files.

**Compression** is raw deflate. Where "with the dictionary" is said, the dictionary is `libbdx/index/dict/1.bin`; in Python
`zlib.decompressobj(-15, zdict=d)`. `var` is LEB128, `str` is a `var` length and bytes.

**Peers** in a byte: 0 is none, otherwise `2^((b - 1) / 4)`.

### Pages of `terms` and `hint`, 2048 bytes

```
u8 flag | u16 length | deflate(entries) | … | u32 number of the next page, if the flag is 1
```

A chain goes on until the flag is 0. Entries of `terms`, without the dictionary:

```
u16 words, u16 numbers
low bytes of the gaps between the sorted low halves (16 bits) of the hashes, then the high bytes
u8 for each word: how many groups, or 0 if there is a list
the group numbers of all words, in 4 planes: all low bytes first
for each word with a list: u32 count, u40 place in post, u32 length
```

Words themselves are not stored. Two words with one hash give two entries; the records show which was meant.

Entries of `hint`, with the dictionary: `str word | u8 number of groups`, on the scale of peers.

### Pages of `addr`, 4096 bytes

Up to 4 peers that had the torrent when it was found. A client can try them before the DHT and trackers answer: after three days
one of them still answers for a quarter of all torrents. A search does not read this file, and nodes do not keep it.

```
page  = bytes 8–11 of the infohash, big-endian × pages >> 32
entry = bytes 12–17 of the infohash | u8 n | n × (IPv4, u16 port, both big-endian)
```

Entries go one after another up to the end of the page or to one with `n` = 0. What did not fit is left out.

### Lists in `post`

Blocks of 1024 rising numbers. With more than one block the list begins with a table, `u32 last number, u32 end` for each block
(ends count from the end of the table). A block is `deflate(gaps in planes)`: the low bytes of all gaps, then the second bytes, and
so on; planes above the highest one used are left out. The first gap of a block counts from the last number of the block before.

### Sectors of `rec`, 8192 bytes

`group = sector × 256 + place in it`, so one read of a known sector gives a group.

```
sector = u16 length | deflate with the dictionary( u16 groups, u16 offset of each, groups ) | zeros
group  = u8 0 | ih (20) | var torrent | u8 peers | str name | var piece length | var size of the torrent | var time, hours |
         var files in the torrent | var number of the first file here | var files here | file… | str fields (empty for now)
file   = u8 bytes in common with the path before | str the rest of the path | var size |
         var (numbers skipped × 2 + has a root) | 32 bytes root, if it has
```

## Words

Both sides must cut names into words in the same way. The version is stored with an index as `rules`; this is version 2.

1. Lower case; Latin letters lose their diacritics (`é` → `e`, `ß` → `ss`), `ё` becomes `е`.
2. A word is a run of letters and digits (Python's `[^\W_]+`). Words of one character are left out; longer than 40 are cut.
3. Runs of Chinese, Japanese and Korean characters become overlapping pairs.
4. `s01e02` also gives `s01`.
5. A digit that stands alone after a word of two or more characters gives `word_digit`: `Rocky 4` → `rocky_4`. Folders and file
   names are taken apart, so `Rocky/4.mkv` does not. Indexes of version 1 do not have these.
6. `kind:video` (also `audio`, `book`, `app`, `image`, `subs`, `archive`) by the extension of a file, and `size:N` for files of 1 MB
   and more: that finds the same file in other torrents.

A group is found by the words of the torrent's name and those of all its files.

## A search

1. Pages of `terms` for all words.
2. Lists: whole if up to 64 KB, otherwise the first 64 KB with the table.
3. If needed, the blocks of the longer lists where the candidates may be. The rarest word leads.
4. Sectors with the groups that are left. Each is checked against the query itself.

Usually 3–4 rounds, about 60 reads and 0.5 MB. A reader should stop after some number of reads (500 in the library) and say
that there may be more.

## A copy

```
circle.bin                  the list of everything, signed
mirrors.bin                 other copies
ix/<id>/*.bin               an index; a copy has one large index and a few small ones with what is new
ix/<id>.torrent             the same files as a torrent, with the copy as its web seed
parts/<id>/*.bin            the same records by area, for new nodes
```

`circle.bin` and `mirrors.bin` change in place: serve them with a short `max-age`. Everything else has a hash in its path and never
changes. A replaced file should stay for a day, for those who still read by the old list.

```
circle.bin = { v: 1, t: unix time, key, sig, parts: [index], gone?, records? }
index      = { path, files: [[name, size, sha256]], btih?, meta: { v, rules, dict, torrents, groups, files, sectors, term_pages, hint_pages } }
gone       = infohashes, 20 bytes each, that are still in the files but must not be shown
records    = { heads: 256 × sha256, path? }
```

`sig` is Ed25519 by `key` over the bencode of the rest. `dict` is the crc32 of the dictionary. A query goes to all indexes at once; a
torrent found in several is shown once.

**`parts/`** has a file for each area (the first byte of the infohash), cut into pieces like the others and named `NNN.000.bin`. The
file begins with a head of 256 × (`u32` end of the part, 16 bytes of its `sha256`); then come the parts, each a deflate with the
dictionary of a bencoded list of records (see [protocol.md](protocol.md), section 5). `heads` has the `sha256` of each head. Without `path`
an area lies in a folder of its own: `parts/` + two hex digits of the area + the first 10 bytes of the hash of its head in hex.

**What can be trusted.** The signature covers the list and the hashes of whole files. A search reads small ranges, which cannot be
checked this way: a bad copy can hide or garble results.
