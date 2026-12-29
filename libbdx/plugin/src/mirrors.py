"""Copies of the index that others keep: from a copy already known, or through the DHT of BitTorrent."""
import hashlib, os, re, select, socket, struct, time

ROUTERS = [("router.bittorrent.com", 6881), ("dht.transmissionbt.com", 6881), ("router.utorrent.com", 6881), ("dht.libtorrent.org", 25401)]
PLACE = hashlib.sha1(b"bdx1/mirrors").digest()
OLD = 30 * 86400
LOCAL = False  # addresses on this computer are good too: only for tests


def _open(url):
    """An address in the open network: a stranger must not send us to the devices at home."""
    if LOCAL and url.startswith("http://127.0.0.1:"): return True
    m = re.fullmatch(r"https://([A-Za-z0-9.-]+\.([A-Za-z]{2,}))(:[0-9]{1,5})?(/[!-~]*)?", url)
    return bool(m) and len(url) <= 300 and m[2].lower() not in ("local", "lan", "home", "internal", "localhost") and not re.search(r'[@?#\\"<>]', url)


def cards(l):
    """(address, key, time, card) of those that are signed and not old."""
    out = []
    for c in l[:50] if isinstance(l, list) else []:
        try:
            if set(c) != {b"k", b"sig", b"t", b"url"} or not _open(c[b"url"].decode("ascii")) or not -86400 < time.time() - c[b"t"] < OLD: continue
            if verify(c[b"k"], b"bdx1/mirror\0" + bencode({k: v for k, v in c.items() if k != b"sig"}), c[b"sig"]): out.append((c[b"url"].decode("ascii"), c[b"k"], c[b"t"], c))
        except (TypeError, ValueError, AttributeError): pass
    return out


def _file(): return os.path.join(os.path.dirname(card()), "mirrors.bin")


def remembered():
    try:
        with open(_file(), "rb") as f: return sorted(cards(bdecode(f.read())[0]), key=lambda c: -c[2])
    except (OSError, ValueError, IndexError): return []


def remember(new):
    best = {}
    for c in remembered() + new:
        if c[1] not in best or best[c[1]][2] < c[2]: best[c[1]] = c
    try:
        os.makedirs(os.path.dirname(_file()), exist_ok=True)
        t = f"{_file()}.{os.getpid()}"
        with open(t, "wb") as f: f.write(bencode([c[3] for c in sorted(best.values(), key=lambda c: -c[2])[:50]]))
        os.replace(t, _file())
    except OSError: pass


def look(http):
    """Once a day: which other copies does this one know."""
    try:
        if time.time() - os.path.getmtime(_file()) < 86400: return
    except OSError: pass
    new = []
    try: new = cards(bdecode(http.get([("mirrors.bin", None, 0)], 3)[0])[0])
    except (OSError, ValueError, IndexError): pass
    remember(new)


def wander(limit=8.0):
    """Goes through the DHT to those who are announced under PLACE and asks them for cards."""
    s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    s.setblocking(False)
    me, end, n = os.urandom(20), time.monotonic() + limit, 0
    near, asked, sent, who, got = {}, set(), {}, set(), []  # near: address -> id, sent: number -> (time, asked for cards)

    def ask(to, q, a):
        nonlocal n
        n += 1
        asked.add((to, q))
        sent[struct.pack(">H", n)] = (time.monotonic(), q)
        try: s.sendto(bencode({b"t": struct.pack(">H", n), b"y": b"q", b"q": q, b"ro": 1, b"a": {b"id": me, **a}}), to)
        except OSError: pass
    try:
        for h, p in ROUTERS:
            try: near[(socket.getaddrinfo(h, p, socket.AF_INET, socket.SOCK_DGRAM)[0][4])] = None
            except OSError: pass
        while time.monotonic() < end:
            now = time.monotonic()
            for k in [k for k, v in sent.items() if now - v[0] > 1.5]: del sent[k]
            # the 24 closest are enough; nobody new among them: the way is over
            close = sorted(near, key=lambda a: (near[a] is not None, bytes(x ^ y for x, y in zip(near[a] or b"", PLACE))))[:24 + len(ROUTERS)]
            for a in close:
                if len(sent) < 24 and (a, b"get_peers") not in asked: ask(a, b"get_peers", {b"info_hash": PLACE})
            for a in list(who)[:16]:
                if (a, b"bdx_mirrors") not in asked: ask(a, b"bdx_mirrors", {b"pad": bytes(1100)})
            if not sent: break
            if not select.select([s], [], [], 0.1)[0]: continue
            while True:
                try: b, src = s.recvfrom(4096)
                except OSError: break
                try:
                    m = bdecode(b)[0]
                    q, r = sent.pop(m[b"t"], (0, None))[1], m.get(b"r")
                    if not q or not isinstance(r, dict): continue
                    if q == b"bdx_mirrors": got += cards(r.get(b"mirrors")); continue
                    x = r.get(b"nodes", b"")
                    for i in range(0, len(x) - 25, 26):
                        a = (socket.inet_ntoa(x[i + 20:i + 24]), int.from_bytes(x[i + 24:i + 26], "big"))
                        if a[1] and len(near) < 2000: near.setdefault(a, x[i:i + 20])
                    for v in r.get(b"values", []):
                        if len(v) == 6 and v[4:] != b"\0\0" and len(who) < 100: who.add((socket.inet_ntoa(v[:4]), int.from_bytes(v[4:], "big")))
                except (ValueError, IndexError, KeyError, TypeError, AttributeError): pass
            # a few cards are enough to search now
            if len({c[1] for c in got}) >= 5: break
    finally: s.close()
    if got: remember(got)
    return sorted({c[1]: c for c in sorted(got, key=lambda c: c[2])}.values(), key=lambda c: -c[2])
