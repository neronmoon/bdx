#!/usr/bin/env python3
"""way.py LIB   What is told to leave one way does not leave another: a node behind a proxy, from an address, through an interface.
A copy of the index is served here, on 127.0.0.1; strace shows where the packets of the process went."""
import json, os, re, shutil, socket, subprocess, sys, tempfile, threading
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, ".."))
LIB = sys.argv[1] if len(sys.argv) > 1 else os.path.join(HERE, "../../target/release/libbdx.so")

if len(sys.argv) > 2:
    import bdx
    n = bdx.Node(LIB, **json.loads(sys.argv[2]))
    try: print(json.dumps(n.call("search", text="big buck bunny", limit=3)))
    finally: n.stop()
    sys.exit()

def proxy():
    "SOCKS5 that writes down who was asked for."
    l, asked = socket.create_server(("127.0.0.1", 0)), []
    def pipe(a, b):
        try:
            while d := a.recv(65536): b.sendall(d)
        except OSError: pass
        finally:
            try: b.shutdown(socket.SHUT_WR)
            except OSError: pass
    def one(c):
        c.recv(262); c.sendall(b"\5\0")
        h = c.recv(262)
        if h[3] != 3: asked.append("address " + str(h[3])); c.close(); return
        host, port = h[5:5 + h[4]].decode(), int.from_bytes(h[5 + h[4]:7 + h[4]], "big")
        asked.append(host)
        s = socket.create_connection((host, port)); c.sendall(b"\5\0\0\1" + bytes(6))
        threading.Thread(target=pipe, args=(c, s), daemon=True).start(); pipe(s, c)
    def loop():
        while True: threading.Thread(target=one, args=(l.accept()[0],), daemon=True).start()
    threading.Thread(target=loop, daemon=True).start()
    return l.getsockname()[1], asked

def run(d, **c):
    log = os.path.join(d, "trace")
    c = {"dir": os.path.join(d, "node"), "mirrors": ["https://bdx.balc.one/net"], **c}
    r = subprocess.run(["strace", "-f", "-qq", "-e", "trace=socket,setsockopt,fcntl,connect,sendto,sendmsg,sendmmsg", "-o", log, sys.executable, __file__, LIB, json.dumps(c)], capture_output=True, text=True, timeout=90)
    out, held, to, begun, lines = set(), set(), {}, {}, []
    # calls of several threads come in halves
    for l in open(log, errors="replace"):
        pid = l.split()[0]
        if "<unfinished ...>" in l: begun[pid] = l.split("<unfinished ...>")[0]; continue
        if m := re.search(r"<\.\.\. \w+ resumed>(.*)", l): l = begun.pop(pid, "") + m[1] + "\n"
        lines.append(l)
    for l in lines:
        # sockets held to an interface, and their doubles
        if m := re.search(r"socket\(.* = (\d+)$", l): held.discard(m[1]); to.pop(m[1], None); to.update({m[1]: set()} if "SOCK_DGRAM" in l else {})
        elif m := re.search(r"setsockopt\((\d+), SOL_SOCKET, SO_BINDTODEVICE,.* = 0$", l): held.add(m[1])
        elif m := re.search(r"fcntl\((\d+), F_DUPFD\w*, \d+\) += (\d+)$", l): (held.add if m[1] in held else held.discard)(m[2])
        if (m := re.search(r"(?:connect|send\w+)\((\d+),", l)) and m[1] in held: continue
        # what the system refused did not leave
        if re.search(r"= -1 (?!EINPROGRESS)", l): continue
        a = set(re.findall(r'inet_addr\("([^"]+)"\)', l)) | set(re.findall(r'inet_pton\(AF_INET6, "([^"]+)"', l))
        # connect sends nothing over UDP: the system sorts addresses that way
        if m and m[1] in to:
            if l.split("(")[0].endswith("connect"): to[m[1]] = a; continue
            a |= to[m[1]]
        out |= a
    shutil.rmtree(c["dir"], ignore_errors=True)
    return r, {a.removeprefix("::ffff:") for a in out}

bad = 0
def check(what, ok, more=""):
    global bad
    print("PASS" if ok else "FAIL", what, "" if ok else more)
    bad |= not ok

with tempfile.TemporaryDirectory() as d:
    home = lambda a: a.startswith("127.") or a == "::1"
    port, asked = proxy()
    r, out = run(d, proxy=f"socks5h://127.0.0.1:{port}")
    check("a proxy: the copy answers", '"hits": [{' in r.stdout, r.stderr[-300:] + r.stdout[:300])
    check("a proxy: nothing past it, names neither", all(map(home, out)) and set(asked) == {"bdx.balc.one"}, f"{out} {asked}")
    r, out = run(d, proxy="socks5h://127.0.0.1:1")
    check("a dead proxy: nothing leaves", all(map(home, out)), out)
    r, _ = run(d, proxy=f"socks5h://127.0.0.1:{port}", role="node", disk=1 << 30)
    check("a proxy: no part in the network", "only ask copies" in r.stderr, r.stderr[-300:])
    r, _ = run(d, proxy="socks5://127.0.0.1:1")
    check("a proxy that would leave names to the system", "socks5h" in r.stderr, r.stderr[-300:])
    r, _ = run(d, address="203.0.113.7")
    check("an address that is not ours: does not start", r.returncode != 0, r.stdout[:300])
    if sys.platform == "linux":
        r, _ = run(d, interface="no-such-one")
        check("no such interface: does not start", r.returncode != 0, r.stdout[:300])
        r, out = run(d, interface="lo")
        # the system's own resolver asks for names by itself
        dns = {l.split()[1] for l in open("/etc/resolv.conf") if l.startswith("nameserver")}
        check("an interface without a way out: no answer, nothing leaves", '"hits": [{' not in r.stdout and all(home(a) or a in dns for a in out), f"{out} {r.stdout[:200]}")
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM); s.connect(("8.8.8.8", 53)); me = s.getsockname()[0]
        r, _ = run(d, address=me)
        check("our own address: the copy answers", '"hits": [{' in r.stdout, r.stderr[-300:] + r.stdout[:300])
sys.exit(bad)
