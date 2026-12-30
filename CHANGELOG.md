# Changes

## Unreleased

- libbdx, an experiment: a second index format (all files, about 24 bytes each), search over a CDN, a network of nodes that keep
  the index together, releases, chats, subscriptions; interfaces for C, Python and local HTTP.
- bdx-probe, which shows whether people can connect through their routers and prints a report without addresses.
- A search plugin for qBittorrent.
- bdx-desktop and bdx, which read the second index format. bdx-music and bdx-video are gone.
- The crawler. With `--pub-raw 1` it writes archives for the second index format and renews the dictionary beside it;
  without, segments of the first format.
