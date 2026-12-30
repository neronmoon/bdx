# Search: the question and the answer

Version 1. The same JSON comes from everywhere: a copy of the index on a CDN, a node, C, Python and local HTTP. What is written here
does not change within version 1; new fields may appear, so ignore those you do not know.

| From | Call |
|---|---|
| Rust, no node | `bdx_cdn::Cdn::open(address, key)?.v1(&question)?`, package [`libbdx/cdn`](../libbdx/cdn) |
| a shell | `bdx-cdn https://bdx.balc.one/net --json '{"text": "big buck bunny"}'` |
| C, Python | method `search`, see [libbdx](../libbdx) |
| any language | `POST /call/search` of a running `bdx-node DIR --http PORT` |

Short programs to copy: [Rust](../libbdx/cdn/examples/search.rs), [C++](../libbdx/examples/search.cpp),
[TypeScript](../libbdx/examples/search.ts), [Kotlin](../libbdx/examples/Search.kt).

## The question

```json
{"text": "dune 2021", "where": [["res", "least", "1080p"]], "limit": 50, "adult": false}
```

| Field | Meaning | If left out |
|---|---|---|
| `text` | words; `"a phrase"`, `-without`, `kind:video` | empty: then `where` must say something |
| `where` | conditions `[field, is \| least \| most, value]`; the fields are in [release-fields.md](release-fields.md) | none |
| `limit` | rows, up to 1000 | 100 |
| `adult` | `false` hides what says in its name that it is for adults. Many such torrents do not say so | `true` |

Case, accents and punctuation do not matter. When little is found, the words are also tried in the other keyboard layout,
transliterated and with typos corrected.

## The answer

```json
{
  "v": 1,
  "hits": [
    {
      "ih": "dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c",
      "name": "Big Buck Bunny",
      "size": 276445467,
      "peers": 40,
      "time": 1766000000,
      "files_total": 3,
      "files": [{"no": 1, "path": "Big Buck Bunny.mp4", "size": 276134947}],
      "fields": {"kind": "video"},
      "magnet": "magnet:?xt=urn:btih:dd8255ecdc7ca55fb0bbf81323d87062db1f6d1c&dn=Big%20Buck%20Bunny"
    }
  ],
  "more": false,
  "checked": 1.0,
  "corrected": null
}
```

| Field | Meaning |
|---|---|
| `ih` | infohash; of a v2 torrent, the first 20 bytes |
| `size`, `time` | bytes of all files; when the torrent was found, Unix time |
| `peers` | how many there were when it was last looked at: good for sorting, not a promise |
| `files` | files that answer the question, not all of them; `no` is the number in the torrent, from 0 |
| `files_total` | how many files the torrent has |
| `fields` | what its name says: resolution, codec, season… |
| `more` | there are more than `limit` |
| `checked` | the share of the index that was looked through; below 1 when some nodes did not answer |
| `corrected` | what else was looked for, if a typo or a layout was corrected |

A node also gives `unknown`: with `where`, how many torrents match the text but do not say what was asked for.

## The same file in other torrents

`{"size": 276134947}` to `Cdn::same` or to the method `same`: every torrent with a file of exactly this size, from 1 MB on. The answer
has the same form. An equal size almost always means the same film, but compare the pieces before mixing data.

## Rules

- **Open the index once** and keep it: the first question then does not wait for connections.
- **Nothing is sent but reads of files.** The operator of the copy sees your address and which parts of the index you read.
- **Names of torrents come from strangers.** Show them as text, never as HTML.
