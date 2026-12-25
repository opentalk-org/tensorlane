"""An app for the Workbench tests: a page, an echo and, as `broken`, a failed start."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path

if Path(__file__).name == "broken.py":
    raise SystemExit("no model file")


class Page(BaseHTTPRequestHandler):
    def reply(self, body: bytes):
        self.send_response(200)
        self.send_header("Content-Type", "text/html")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self.reply(b"<!doctype html><title>Rate</title><textarea></textarea>")

    def do_POST(self):
        self.reply(self.rfile.read(int(self.headers["Content-Length"])))


ThreadingHTTPServer((os.environ["HOST"], int(os.environ["PORT"])), Page).serve_forever()
