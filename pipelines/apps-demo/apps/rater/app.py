"""Interactive blind MOS rating & audio recording studio backed by Tensorlane.

Run it with `tl app run rater`, which gives it a token for the tables in tl.toml,
or as you with `python3 apps/rater/app.py`.
"""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
import math
import os
from pathlib import Path
import struct
import sys
from urllib.parse import parse_qs, urlsplit
import uuid
import wave

# Prefer installed `tensorlane` or `PYTHONPATH`; otherwise walk up safely from a repo checkout.
try:
    import tensorlane as tl
except ModuleNotFoundError:
    for parent in Path(__file__).resolve().parents:
        candidate = parent / "sdks/python"
        if (candidate / "tensorlane").is_dir():
            sys.path.insert(0, str(candidate))
            break
    import tensorlane as tl

DB = tl.connect()
HOST = os.environ.get("HOST", os.environ.get("TL_APP_HOST", "127.0.0.1"))
PORT = int(os.environ.get("PORT", os.environ.get("TL_APP_PORT", "8090")))

PAGE = """<!doctype html>
<html><head><meta charset="utf-8"><title>Blind MOS & Recording Studio</title>
<style>body{font-family:system-ui,sans-serif;max-width:640px;margin:32px auto;background:#111;color:#eee}
button{padding:8px 14px;margin:4px;cursor:pointer} .card{border:1px solid #333;padding:16px;border-radius:8px;margin:16px 0}</style>
</head><body>
<h1>Blind MOS Rating &amp; Recording Studio</h1>
<div class="card"><h2>1. Blind MOS Rating</h2><div id="prompt">Loading…</div>
<audio id="player" controls></audio>
<div>Rate 1–5: <span id="scores"></span></div><div id="msg"></div></div>
<div class="card"><h2>2. Upload Recording (WAV QC)</h2>
<input id="recPrompt" value="Hello Tensorlane" /><input id="file" type="file" accept="audio/wav" />
<button id="upload">Upload + QC</button><div id="recMsg"></div></div>
<script>
let current = null;
async function nextClip() {
  const r = await fetch('/api/next').then(x => x.json());
  current = r;
  document.getElementById('prompt').textContent = r.prompt || 'No clips available';
  if (r.audio_url) document.getElementById('player').src = r.audio_url;
}
document.getElementById('scores').innerHTML = [1,2,3,4,5].map(s => `<button onclick="rate(${s})">${s}</button>`).join('');
window.rate = async (score) => {
  if (!current || !current.clip_id) return;
  const r = await fetch('/api/rate', { method: 'POST', headers: {'Content-Type':'application/json'},
    body: JSON.stringify({ clip_id: current.clip_id, score, rater: 'web-user' }) }).then(x => x.json());
  document.getElementById('msg').textContent = 'Saved vote commit ' + (r.commit || r.error);
  nextClip();
};
document.getElementById('upload').onclick = async () => {
  const f = document.getElementById('file').files[0]; if (!f) return;
  const r = await fetch('/api/record?prompt=' + encodeURIComponent(document.getElementById('recPrompt').value),
    { method: 'POST', headers: {'Content-Type':'audio/wav'}, body: await f.arrayBuffer() }).then(x => x.json());
  document.getElementById('recMsg').textContent = JSON.stringify(r);
};
nextClip();
</script></body></html>"""


def wav_rms(data: bytes) -> float:
    with wave.open(io.BytesIO(data), "rb") as wf:
        raw = wf.readframes(wf.getnframes())
    if len(raw) < 2:
        return 0.0
    samples = struct.unpack(f"<{len(raw) // 2}h", raw)
    return math.sqrt(sum((s / 32768.0) ** 2 for s in samples) / len(samples))


class Handler(BaseHTTPRequestHandler):
    def _send(self, code: int, ctype: str, body: bytes):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        try:
            path = urlsplit(self.path).path
            if path == "/":
                return self._send(200, "text/html; charset=utf-8", PAGE.encode())
            if path == "/api/next":
                row = DB.sql('SELECT id, prompt FROM "pipeline.tlane:clips" ORDER BY id LIMIT 1').first()
                if row is None:
                    return self._send(200, "application/json", b'{"clip_id":null}')
                # Blind response: intentionally omits `model` from the browser payload!
                payload = {"clip_id": row["id"], "prompt": row["prompt"]}
                return self._send(200, "application/json", json.dumps(payload).encode())
            if path.startswith("/audio/"):
                audio = DB.files.read(path.removeprefix("/audio/"))
                return self._send(200, "audio/wav", audio)
            self._send(404, "text/plain", b"not found")
        except Exception as exc:
            self._send(500, "application/json", json.dumps({"error": str(exc)}).encode())

    def do_POST(self):
        try:
            parsed = urlsplit(self.path)
            length = int(self.headers.get("Content-Length", "0"))
            body = self.rfile.read(length)
            if parsed.path == "/api/rate":
                data = json.loads(body)
                res = DB.table("pipeline.tlane:votes").append([{
                    "vote_id": str(uuid.uuid4()),
                    "clip_id": data["clip_id"],
                    "score": int(data["score"]),
                    "rater": data.get("rater", "anon"),
                }])
                return self._send(200, "application/json", json.dumps(res).encode())
            if parsed.path == "/api/record":
                prompt = (parse_qs(parsed.query).get("prompt") or [""])[0].strip() or "recorded-prompt"
                rms = wav_rms(body)
                accepted = rms >= 0.01
                if not accepted:
                    return self._send(
                        422,
                        "application/json",
                        json.dumps({"accepted": False, "rms": rms, "reason": "too_quiet"}).encode(),
                    )
                audio = DB.files.put(body)
                res = DB.table("pipeline.tlane:recordings").append([{
                    "rec_id": str(uuid.uuid4()),
                    "prompt": prompt,
                    "audio": audio,
                    "rms": rms,
                    "accepted": True,
                }])
                return self._send(200, "application/json", json.dumps({
                    "accepted": True, "rms": rms, "audio_url": f"/audio/{audio}", "commit": res["commit"],
                }).encode())
            self._send(404, "text/plain", b"not found")
        except Exception as exc:
            self._send(500, "application/json", json.dumps({"error": str(exc)}).encode())

    def log_message(self, *_args):
        pass


if __name__ == "__main__":
    server = ThreadingHTTPServer((HOST, PORT), Handler)
    actual_port = server.server_address[1]
    print(f"Blind MOS & Recording Studio listening on http://{HOST}:{actual_port}", flush=True)
    server.serve_forever()
