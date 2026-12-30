# Fields of a release

What the card of a release (see [protocol.md](protocol.md), section 7) may say. A node refuses a card with a field that is not
listed here; anything else goes into `extra`.

**Required:** `kind`, `title` and at least one torrent. Everything else may be left out.

**Types.** `code` is a value from a list, stored exactly as written here and shown in the reader's language; an unknown code is
shown as it is. `[x]` is a list. Languages are ISO 639 (`en`), countries ISO 3166 (`GB`). There are no fractions in the encoding:
a number that has one is written as text.

**Search.** All texts are searched by words. A condition is `[field, is | least | most, value]`; `least` and `most` work for numbers and
for codes like `1080p`. A dot goes inside: `ids.imdb`, `audio.lang`.

The library fills in what it can from the author's files and from the name. For torrents without a release, clients compute the
same fields from the name (`libbdx/index/src/fields.rs`); these are guesses and never travel over the network.

## Common

| Field | Type | Notes |
|---|---|---|
| `kind` | code | `movie`, `series`, `music`, `book`, `audiobook`, `course`, `game`, `app`, `other` |
| `title` | text | up to 500 characters |
| `title_orig` | text | in the original language |
| `ids` | {catalogue: id} | see below |
| `year` | number | |
| `genre` | [code] | |
| `country` | [country] | |
| `adult` | 0 or 1 | |
| `cover` | {ih?, file, size} | a picture inside a torrent of this release |
| `links` | [[kind, address]], up to 8 | `trailer`, `site`, `store`, `review`, `other`; `https` only |
| `related` | [[relation, rid]], up to 32 | see below |
| `made_by` | text | release group or whoever put it together |
| `description` | text, up to 8000 characters | paragraphs, lists, bold and `https` links; no pictures, no HTML |

Size, number of files and peers are not written: clients know them.

**`cover`**: `file` is the number of the file in the torrent `ih` (may be left out if there is one torrent), `size` its size in bytes.
Seeds serve it, the index does not carry it. A client does not load it if the size differs from the torrent's, and asks before
loading more than 1 MB.

**`links`**: clients show the whole domain and never fetch anything from there by themselves.

### `ids`

They tell that two releases are the same work, in any language and spelling. Unknown catalogues are allowed.

| For | Catalogues |
|---|---|
| anything | `wikidata` |
| films and series | `imdb`, `tmdb-movie`, `tmdb-tv`, `tvdb`, `tvdb-movie`, `kinopoisk` |
| anime | `mal`, `anidb`, `anilist`, `shikimori` |
| music | `mb-group` (album), `mb-release` (edition), `mb-artist`, `discogs-master`, `isrc`, `barcode` |
| books | `isbn` (ISBN-13), `openlibrary`, `goodreads`, `asin` |
| games | `steam`, `gog`, `igdb` |
| software | `winget`, `flathub`, `android` (package name), `repo` |

Anyone can write any id. A client should show it when the title and the year do not fit the work.

### `related`

| Relation | Meaning |
|---|---|
| `prev`, `next` | the season, volume or part before or after |
| `version` | the same work in another quality or translation |
| `part-of` | is in a collection |
| `extra` | subtitles, a sound track, an add-on for that release |
| `continues` | carries on a release whose author has left |
| `replaces` | instead of my older release; to be believed only if the key is the same |

## `movie` and `series`

| Field | Type | Values |
|---|---|---|
| `season` | number | `series` only |
| `episodes` | [number] | every episode; for a hundred and more only the first and the last |
| `episodes_total` | number | how many there will be |
| `status` | code | `ongoing`, `complete` |
| `director`, `cast` | [text] | |
| `duration` | minutes | |
| `container` | code | `mkv`, `mp4`, `avi`, `m2ts`, `ts`, `webm`, `mov`, `wmv`, `vob`, `iso` |
| `res` | code | `480p`, `576p`, `720p`, `1080p`, `1440p`, `2160p`, `4320p` |
| `source` | code | `bluray`, `web-dl`, `webrip`, `hdtv`, `dvd`, `vhs`, `film`, `cam` |
| `processing` | code | `disc`, `remux`, `encode`, `upscale` |
| `vcodec` | code | `h264`, `hevc`, `av1`, `vp9`, `mpeg2`, `mpeg4`, `vc1` |
| `hdr` | [code] | `hdr10`, `hdr10+`, `dv`, `hlg` |
| `bitdepth`, `fps`, `vbitrate` | number | `vbitrate` in kbit/s |
| `stereo3d` | code | `sbs`, `ou`, `mvc` |
| `cut` | [code] | `theatrical`, `extended`, `directors`, `unrated`, `remastered`, `open-matte`, `imax` |
| `audio` | [track] | `lang`; `type`: `original`, `dub`, `voiceover-multi`, `voiceover-two`, `voiceover-one`, `commentary`, `description`; `studio`; `codec`: `aac`, `ac3`, `eac3`, `dts`, `dts-hd`, `truehd`, `flac`, `opus`, `mp3`, `pcm`; `channels`: `5.1`; `atmos`; `bitrate` |
| `subs` | [subtitles] | `place`: `inside` the video file, a separate `file`, or `burned` into the picture; `lang`; `type`: `full`, `forced`, `sdh`, `signs`; `format`: `srt`, `ass`, `pgs`, `vobsub`, `webvtt`; `title` |

## `music`

| Field | Type | Values |
|---|---|---|
| `artist` | [text] | the album is the `title` |
| `album_type` | code | `album`, `ep`, `single`, `compilation`, `live`, `soundtrack`, `discography`, `bootleg` |
| `label`, `catalog` | text | |
| `tracks` | [{no, title, duration, artist?}] | `duration` in seconds |
| `format` | [code] | `flac`, `alac`, `ape`, `wavpack`, `dsd`, `wav`, `mp3`, `aac`, `opus`, `ogg` |
| `bits`, `khz` | number | 24, 96 |
| `kbps` | number or `vbr` | |
| `source` | code | `cd`, `vinyl`, `web`, `sacd`, `tape`, `radio` |
| `rip` | [code] | `cue`, `log`, `image`, `tracks` |

## `book` and `audiobook`

| Field | Type | Values |
|---|---|---|
| `author` | [text] | |
| `translator`, `publisher` | text | |
| `series`, `series_no` | text, number | |
| `lang` | [language] | |
| `format` | [code] | `epub`, `fb2`, `pdf`, `djvu`, `mobi`, `azw3`, `cbz`, `cbr`, `mp3`, `m4b` |
| `pages` | number | |
| `quality` | code | `digital`, `ocr`, `scan` |
| `narrator`, `duration`, `kbps` | [text], minutes, number | `audiobook` |

## `course`

`author` [text], `school` text, `lang` [language], `lessons` number, `duration` minutes, `topic` [text], `level` code (`beginner`,
`intermediate`, `advanced`), `materials` 0 or 1.

## `game` and `app`

| Field | Type | Values |
|---|---|---|
| `version` | text | |
| `platform` | [code] | `windows`, `macos`, `linux`, `android`, `ios`, `ps1`…`ps5`, `switch`, `xbox`… |
| `arch` | [code] | `x86`, `x64`, `arm64` |
| `developer`, `publisher` | [text] | |
| `package` | code | `installer`, `portable`, `repack`, `image`, `archive` |
| `license` | code | `free`, `open-source`, `paid` |
| `lang`, `voice_lang` | [language] | interface and voices |
| `dlc` | [text] | |
| `requirements` | text | |

## One torrent of a release

`{ ih, name?, fields? }`: `name` is what to call it ("Episode 3"); `fields` has what differs from the release, and `added`, the unix
time when it was added. The rest is inherited.

## `extra`

Fields of the author's own: up to 32. The name is one word, `[a-z][a-z0-9_]{0,39}`, and not a name from the tables above. The value
is a number, a text of up to 500 characters, or a list of up to 20 of these. They can be searched and subscribed to as well.
