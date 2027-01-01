"""Interactive demo_rl explorer that reads only what tl.toml allows it.

Run via:
  tl app run inspector --port 8080                  # page on 8081, this machine only
  tl app run inspector --port 8080 --host 0.0.0.0   # page on 8081, other machines too
Or standalone, as you:
  python3 apps/inspector/app.py
"""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import sys

REPO_ROOT = Path(__file__).resolve().parents[4]
if str(REPO_ROOT / "sdks/python") not in sys.path:
    sys.path.insert(0, str(REPO_ROOT / "sdks/python"))

import tensorlane as tl

DB = tl.connect()
HOST = os.environ.get("HOST", os.environ.get("TL_APP_HOST", "127.0.0.1"))
PORT = int(os.environ.get("PORT", os.environ.get("TL_APP_PORT", "8091")))

HTML = """<!doctype html>
<html><head><meta charset="utf-8"><title>demo_rl Scoped Inspector App</title>
<style>body{font-family:system-ui,sans-serif;max-width:840px;margin:24px auto;background:#0d1117;color:#e6edf3}
pre{background:#161b22;padding:12px;border-radius:8px;overflow:auto}</style></head>
<body><h1>demo_rl Scoped Inspector App</h1>
<p>Served by <code>apps/inspector/app.py</code> with a token that only reads its tables.</p>
<pre id="out">Loading…</pre>
<script>fetch('/api/summary').then(r=>r.json()).then(d=>{document.getElementById('out').textContent=JSON.stringify(d,null,2);});</script>
</body></html>"""


class Handler(BaseHTTPRequestHandler):
    def _send(self, code: int, ctype: str, body: bytes):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/":
            return self._send(200, "text/html; charset=utf-8", HTML.encode())
        if self.path == "/api/summary":
            metrics = DB.sql('SELECT stage, step, loss, mean_reward FROM "pipeline.tlane:metrics" ORDER BY step').all()
            hard = DB.sql('SELECT id, avg_reward, prompt FROM "pipeline.tlane:hard_prompts" ORDER BY id').all()
            payload = {"metrics_count": len(metrics), "latest_metric": metrics[-1] if metrics else None, "hard_prompts": hard}
            return self._send(200, "application/json", json.dumps(payload).encode())
        self._send(404, "text/plain", b"not found")

    def log_message(self, *_args):
        pass


if __name__ == "__main__":
    print(f"demo_rl inspector app listening on http://{HOST}:{PORT}", flush=True)
    ThreadingHTTPServer((HOST, PORT), Handler).serve_forever()
