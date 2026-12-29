"""HTTP/2 GET over a few connections, with nothing but the standard library: hundreds of small reads at once."""
import select, socket, ssl, struct, threading, time
from urllib.parse import urlsplit

CONNS, TRIES = 4, 4


def _lit(name, value):
    """A header never put into the table, no Huffman; name: its number in the static table, or bytes."""
    def num(n, bits, first):
        top = (1 << bits) - 1
        if n < top: return bytes([first | n])
        out, n = bytearray([first | top]), n - top
        while n > 127: out.append(n & 127 | 128); n >>= 7
        out.append(n)
        return bytes(out)
    head = num(name, 4, 0) if isinstance(name, int) else b"\0" + num(len(name), 7, 0) + name
    return head + num(len(value), 7, 0) + value


class Conn:
    def __init__(self, host, port, timeout):
        s = socket.create_connection((host, port), timeout)
        s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        ctx = ssl.create_default_context()
        ctx.set_alpn_protocols(["h2"])
        self.s = ctx.wrap_socket(s, server_hostname=host)
        if self.s.selected_alpn_protocol() != "h2": self.s.close(); raise OSError("no HTTP/2")
        self.most, self.wait = 100, []  # answers a server gives at once: more, and it hangs up
        self.host, self.next, self.open, self.lock, self.alive, self.why = host.encode(), 1, {}, threading.Lock(), True, None
        self.s.setblocking(False)
        # one thread does all the reading and writing: OpenSSL does not allow both at once. The pair of sockets wakes it up
        self.wake, self.woken = socket.socketpair()
        self.woken.setblocking(False)
        self.buf = bytearray()
        # no push; 8 MB for each answer and 1 GB for all together
        self.out = bytearray(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n" + self._frame(4, 0, 0, struct.pack(">HIHI", 2, 0, 4, 8 << 20)) + self._frame(8, 0, 0, struct.pack(">I", 1 << 30)))
        threading.Thread(target=self._run, daemon=True).start()

    @staticmethod
    def _frame(kind, flags, stream, body): return struct.pack(">I", len(body))[1:] + bytes([kind, flags]) + struct.pack(">I", stream) + body

    def ask(self, items):
        """items: (path, range or None, function called with (status, body) or None when the connection breaks)"""
        with self.lock:
            if not self.alive: raise OSError("closed")
            self.wait += items
            self._start()
        self.wake.send(b"x")

    def _start(self):
        """Sends as many of the waiting requests as the server takes; the lock is held."""
        now, self.wait = self.wait[:max(self.most - len(self.open), 0)], self.wait[max(self.most - len(self.open), 0):]
        for path, rng, done in now:
            # first "the table is 0 bytes long": a server that makes it smaller wants to hear that before anything else
            h = b"\x20\x82\x87" + _lit(4, path.encode()) + _lit(1, self.host) + _lit(58, b"bdx")
            if rng: h += _lit(50, b"bytes=%d-%d" % (rng[0], rng[0] + rng[1] - 1))
            self.open[self.next] = [0, [], done]
            self.out += self._frame(1, 5, self.next, h)
            self.next += 2

    def _exact(self, n):
        while len(self.buf) < n: self._io()
        b = bytes(self.buf[:n])
        del self.buf[:n]
        return b

    def _io(self):
        """Sends what waits and reads what came; sleeps when there is neither."""
        with self.lock: out, self.out = self.out, bytearray()
        want = 1
        try:
            while out: del out[:self.s.send(memoryview(out)[:1 << 14].tobytes())]
        except ssl.SSLWantWriteError: want |= 4
        except ssl.SSLWantReadError: pass
        if out:
            with self.lock: self.out = out + self.out
        try:
            b = self.s.recv(1 << 18)
            if not b: raise OSError("closed")
            self.buf += b
            return
        except ssl.SSLWantReadError: pass
        except ssl.SSLWantWriteError: want |= 4
        r = select.select([self.s, self.woken], [self.s] if want & 4 else [], [], 60)
        if self.woken in r[0]: self.woken.recv(4096)

    def _run(self):
        try:
            while True:
                head = self._exact(9)
                n, kind, flags, stream = int.from_bytes(head[:3], "big"), head[3], head[4], int.from_bytes(head[5:], "big") & 0x7fffffff
                body = self._exact(n)
                st = self.open.get(stream)
                if kind == 0 and st:
                    if flags & 8: body = body[1:len(body) - body[0]]
                    st[1].append(body)
                elif kind == 1 and st and not st[0]:
                    if flags & 8: body = body[1:len(body) - body[0]]
                    if flags & 32: body = body[5:]
                    # the table may change its size first; the status is always the first header, one byte for the usual ones
                    while body and body[0] & 0xe0 == 0x20: body = body[1:] if body[0] & 31 < 31 else body[2 + next(i for i, x in enumerate(body[1:]) if x < 128):]
                    st[0] = {0x88: 200, 0x89: 204, 0x8a: 206, 0x8b: 304, 0x8c: 400, 0x8d: 404, 0x8e: 500}.get(body[0] if body else 0, 599)
                elif kind == 3 and st: st[0], flags = 0, 1
                elif kind == 4 and not flags & 1:
                    for i in range(0, n - 5, 6):
                        if body[i:i + 2] == b"\0\3": self.most = max(1, min(int.from_bytes(body[i + 2:i + 6], "big"), 100))
                    self._send(self._frame(4, 1, 0, b""))
                elif kind == 6 and not flags & 1: self._send(self._frame(6, 1, 0, body))
                elif kind == 7: raise OSError(f"the server closes: code {int.from_bytes(body[4:8], 'big')} {body[8:80]!r}")
                if kind in (0, 1, 3) and flags & 1 and st:
                    with self.lock: self.open.pop(stream, None); self._start()
                    st[2]((st[0], b"".join(st[1])))
        except Exception as e:
            self.why = e
        with self.lock: self.alive, left, self.open = False, list(self.open.values()) + [[0, [], w[2]] for w in self.wait], {}
        for s in (self.s, self.wake, self.woken):
            try: s.close()
            except OSError: pass
        for st in left: st[2](None)

    def _send(self, b):
        with self.lock: self.out += b


class Http:
    def __init__(self, base, timeout=5):
        u = urlsplit(base)
        self.host, self.port, self.path, self.timeout = u.hostname, u.port or 443, u.path.rstrip("/"), timeout
        self.conns, self.opening = [None] * CONNS, [threading.Lock() for _ in range(CONNS)]
        self.turn, self.usual, self.again = 0, 0.0, 0
        for i in range(CONNS): threading.Thread(target=self._quiet, args=(i,), daemon=True).start()

    def _quiet(self, i):
        try: self._conn(i)
        except OSError: pass

    def _conn(self, i):
        c = self.conns[i]
        if c and c.alive: return c
        with self.opening[i]:
            if not self.conns[i] or not self.conns[i].alive: self.conns[i] = Conn(self.host, self.port, self.timeout)
            return self.conns[i]

    def get(self, what, limit=20):
        """what: (name, offset or None, length); bodies in the same order"""
        n, out, tries, ready = len(what), [None] * len(what), [0] * len(what), threading.Condition()
        failed, left, t0 = [None], [n], time.monotonic()

        def ask(ids):
            # a share for each connection; those that are open first
            order = sorted(range(CONNS), key=lambda i: not (self.conns[i] and self.conns[i].alive))
            up = [i for i in order if self.conns[i] and self.conns[i].alive] or order[:1]
            by = {}
            for k in ids:
                by.setdefault(up[(self.turn + tries[k]) % len(up)], []).append(k)
                self.turn += 1
                tries[k] += 1
            for i, ks in by.items():
                items = []
                for k in ks:
                    name, at, size = what[k]
                    def done(r, k=k, size=size, at=at):
                        with ready:
                            if out[k] is not None: return
                            if r and r[0] == (200 if at is None else 206) and (at is None or len(r[1]) == size): out[k] = r[1]; left[0] -= 1
                            else: failed[0] = r[0] if r else f"connection lost: {[c.why for c in self.conns if c and c.why]}"; broken.append(k)
                            ready.notify()
                    items.append((f"{self.path}/{name}", None if at is None else (at, size), done))
                try: self._conn(i).ask(items)
                except OSError as e:
                    with ready: failed[0] = e; broken.extend(ks); ready.notify()

        broken, asked = [], time.monotonic()
        ask(range(n))
        while True:
            with ready:
                patience = min(max(3 * self.usual, 0.3), 3) + sum(w[2] for w in what) / 2e6
                if left[0] and not broken: ready.wait(0.05)
                if not left[0]:
                    t = time.monotonic() - t0
                    self.usual = t if not self.usual else self.usual * 0.8 + t * 0.2
                    return out
                more = [k for k in broken if out[k] is None]
                broken.clear()
                late = time.monotonic() - asked > patience
                if late: more = [k for k in range(n) if out[k] is None]
            if time.monotonic() - t0 > limit or any(tries[k] >= TRIES for k in more) and time.monotonic() - asked > patience * 3: raise OSError(f"{self.host}: {failed[0] or 'no answer'}")
            more = [k for k in more if tries[k] < TRIES]
            if more:
                self.again += len(more)
                if late: asked = time.monotonic()
                ask(more)
