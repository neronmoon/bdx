"""Static HTTP server with Range support (for testing the HTTP client locally)."""
import http.server, os, re, sys

class H(http.server.SimpleHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    def log_message(self, *a):
        pass
    def do_GET(self):
        path = self.translate_path(self.path)
        if not os.path.isfile(path):
            self.send_error(404); return
        size = os.path.getsize(path); rng = self.headers.get("Range")
        m = re.match(r"bytes=(\d+)-(\d*)", rng or "")
        with open(path, "rb") as f:
            if m:
                s = int(m.group(1)); e = int(m.group(2)) if m.group(2) else size - 1
                f.seek(s); b = f.read(e - s + 1)
                self.send_response(206); self.send_header("Content-Range", f"bytes {s}-{s + len(b) - 1}/{size}")
            else:
                b = f.read(); self.send_response(200)
        self.send_header("Content-Length", str(len(b))); self.end_headers(); self.wfile.write(b)

os.chdir(sys.argv[1])
http.server.ThreadingHTTPServer(("127.0.0.1", int(sys.argv[2])), H).serve_forever()
