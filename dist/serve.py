"""Static HTTP server with Range support, to serve an index mirror (python3 dist/serve.py DIR PORT).
Any server that answers Range requests works (nginx, caddy, ...); this one is for tests."""
import http.server, os, re, sys

class H(http.server.SimpleHTTPRequestHandler):
    def send_head(self):
        path = self.translate_path(self.path.split("?")[0])
        if not os.path.isfile(path):
            self.send_error(404)
            return None
        size = os.path.getsize(path)
        m = re.match(r"bytes=(\d+)-(\d*)", self.headers.get("Range", ""))
        f = open(path, "rb")
        if m:
            a = int(m.group(1)); b = min(int(m.group(2) or size - 1), size - 1)
            f.seek(a)
            self.send_response(206)
            self.send_header("Content-Range", f"bytes {a}-{b}/{size}")
            self.send_header("Content-Length", str(b - a + 1))
            self.end_headers()
            self.copyfile = lambda src, dst, n=b - a + 1: dst.write(src.read(n))
            return f
        self.send_response(200)
        self.send_header("Content-Length", str(size))
        self.end_headers()
        return f

    def log_message(self, *a):
        pass

os.chdir(sys.argv[1])
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), H).serve_forever()
