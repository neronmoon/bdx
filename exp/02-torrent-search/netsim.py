"""Userland TCP proxy that simulates a WAN link: fixed one-way delay each direction + bandwidth cap.

Every chunk read on one side is delivered to the other side after delay seconds, in order.
Downstream (server -> client) is rate-limited with a token bucket.
"""
import asyncio, threading, time

class NetSim:
    def __init__(self, listen_port, target_port, rtt=0.3, down_bps=5e6, host="127.0.0.1"):
        self.listen_port, self.target_port, self.host = listen_port, target_port, host
        self.delay = rtt / 2; self.down_bps = down_bps
        self.loop = asyncio.new_event_loop()
        self.ready = threading.Event()
        threading.Thread(target=self._run, daemon=True).start()
        self.ready.wait(5)

    def _run(self):
        asyncio.set_event_loop(self.loop)
        self.loop.run_until_complete(self._start())
        self.ready.set()
        self.loop.run_forever()

    async def _start(self):
        self.server = await asyncio.start_server(self._client, self.host, self.listen_port)

    async def _client(self, cr, cw):
        try:
            sr, sw = await asyncio.open_connection(self.host, self.target_port)
        except OSError:
            cw.close(); return
        asyncio.ensure_future(self._pipe(cr, sw, limit=None))
        asyncio.ensure_future(self._pipe(sr, cw, limit=self.down_bps))

    async def _pipe(self, r, w, limit):
        q = asyncio.Queue()
        async def writer():
            next_free = time.monotonic()
            while True:
                due, data = await q.get()
                if data is None:
                    w.close(); return
                if limit:
                    # serialize on the link: data leaves when the link is free, arrives after delay
                    start = max(next_free, due - self.delay)
                    next_free = start + len(data) / limit
                    due = next_free + self.delay
                wait = due - time.monotonic()
                if wait > 0:
                    await asyncio.sleep(wait)
                try:
                    w.write(data); await w.drain()
                except (ConnectionError, OSError):
                    return
        asyncio.ensure_future(writer())
        while True:
            try:
                data = await r.read(65536)
            except (ConnectionError, OSError):
                data = b""
            await q.put((time.monotonic() + self.delay, data or None))
            if not data:
                return
