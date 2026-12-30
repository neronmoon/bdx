# Contributing

Bug reports, measurements on networks and systems we do not have, and code are all welcome. For anything large, open an issue
first: the protocol is still changing.

## Before a pull request

```sh
(cd libbdx && cargo test --release)
(cd client-rs && cargo test --release)
(cd crawler && cargo test --release)
sh .github/same.sh        # the name filter must be the same everywhere
```

- Run the tests of what you changed; a fixed bug gets a test.
- A change of the protocol or the index format changes `docs/` in the same pull request. Old nodes and old indexes must go on working:
  add keys and requests, never change the meaning of the present ones.
- Speed is claimed with numbers: what was measured, on what, before and after.
- Tests must not need the outside network.
- Comments say what the code cannot: why, and what goes wrong otherwise.

## What will not be taken

- Reading of torrent sites. Torrents come from the DHT and from trackers.
- Anything that weakens the name filter against sexualised material involving children (`banned.rs`).
- Sending data about users anywhere.

Contributions are licensed as the project is: MIT or Apache 2.0, at the user's option.
