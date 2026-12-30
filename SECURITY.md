# Security

Please report vulnerabilities privately: on GitHub, **Security → Report a vulnerability**. Say what an attacker can do and how to
reproduce it. Do not open a public issue until there is a fix.

Of most interest:

- code execution, or reading and writing files outside the data folder, through anything that comes from the network: torrents, peers, nodes,
  copies of the index;
- forging a torrent, a release, a message or a signed list;
- using nodes to flood somebody else;
- getting at the local HTTP interface or its token from a web page;
- stopping a node with few packets.

Known limits, not vulnerabilities: nodes and copies see the text of a search and the address it comes from, and the small ranges
read from a copy are not signed. See the last section of [docs/protocol.md](docs/protocol.md).

There are no releases yet, so only the newest `main` gets fixes.
