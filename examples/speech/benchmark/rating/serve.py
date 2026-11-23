"""Serves a benchmark site and the rating state every rater shares on this machine.

`python serve.py SITE --data DIR [--port 8090]` serves the files of SITE and the API the rating
page uses when its storage is "This server":

- `GET /api/state`: the shared state and its sequence number.
- `POST /api/ops`: `{"client": id, "ops": [...]}`, applied in order and saved at once.
- `GET /api/events?client=id`: a stream of every applied batch (Server-Sent Events); a reconnect
  resumes after the browser's `Last-Event-ID`. Its `presence` events list the open pages each
  time one changes.
- `POST /api/presence`: `{"client": id, "browser": id, "at": {...}}`, what one page shows now
  (`"at": null`: the page is closed). A page counts while its event stream is open, hidden or not.

An op changes one item: `{"p": path, "v": value}` sets it, or deletes it without `v`; with `"c"`,
it adds, replaces or (without `v`) removes the entry of the list at `p` whose `case` is `c`. A batch
with an op on a whole collection of ITEMS (all votes, all decisions, ...) is refused: no page changes
those but item by item, and one that tries would replace what everyone rated.
The state is `DIR/shared.json`, written whole after every batch. Nothing is ever lost: every batch
is also appended to `DIR/journal.jsonl` with its time and client, and each start copies the state
to `DIR/backups/`.
"""

import argparse
import gzip
import json
import re
import shutil
import threading
import time
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlparse

LOG = 2000
ITEMS = {
    "votes",
    "decisions",
    "reviews",
    "played",
    "decks",
    "detectors",
    "detector_thresholds",
    "detector_notes",
}
PACKED = (".json", ".html", ".js", ".css")  # sent gzipped to a browser that takes it
HASHED = re.compile(r"/[0-9a-f]{64}\.\w+$")  # files named by their content's hash never change


def apply(state, op):
    *parents, last = op["p"]
    node = state
    for key in parents:
        node = node.setdefault(key, {})
    if "c" in op:
        entries = node.setdefault(last, [])
        at = next((i for i, e in enumerate(entries) if e.get("case") == op["c"]), None)
        if "v" not in op:
            if at is not None:
                entries.pop(at)
        elif at is None:
            entries.append(op["v"])
        else:
            entries[at] = op["v"]
    elif "v" in op:
        node[last] = op["v"]
    else:
        node.pop(last, None)


class Shared:
    def __init__(self, path):
        self.path = path
        if path.exists():
            backups = path.parent / "backups"
            backups.mkdir(exist_ok=True)
            shutil.copyfile(path, backups / f"shared-{time.strftime('%Y%m%d-%H%M%S')}.json")
        self.state = json.loads(path.read_text()) if path.exists() else {}
        self.journal = open(path.with_name("journal.jsonl"), "a", encoding="utf-8")
        self.seq = self.state.pop("_seq", 0)
        self.log = []  # (seq, batch) of the last LOG batches, for reconnecting streams
        self.pages = {}  # client -> (browser, at), of pages with an open event stream
        self.streams = {}  # client -> its open event streams
        self.moved = 0  # counts changes of `pages`
        self.changed = threading.Condition()

    def visit(self, page):
        with self.changed:
            if page["at"] is None:
                self.pages.pop(page["client"], None)
            else:
                self.pages[page["client"]] = (page["browser"], page["at"])
            self.moved += 1
            self.changed.notify_all()

    def stream(self, client, opened):
        with self.changed:
            self.streams[client] = self.streams.get(client, 0) + (1 if opened else -1)
            if not self.streams[client]:
                del self.streams[client]
            self.moved += 1
            self.changed.notify_all()

    def present(self):
        """The open pages. Called holding `changed`."""
        return [dict(client=c, browser=b, at=at) for c, (b, at) in self.pages.items() if c in self.streams]

    def commit(self, client, ops):
        with self.changed:
            for op in ops:
                apply(self.state, op)
            self.seq += 1
            self.log = [*self.log[-LOG + 1 :], (self.seq, dict(client=client, ops=ops))]
            entry = dict(seq=self.seq, at=time.strftime("%Y-%m-%dT%H:%M:%S"), client=client, ops=ops)
            self.journal.write(json.dumps(entry, ensure_ascii=False) + "\n")
            self.journal.flush()
            temp = self.path.with_suffix(".tmp")
            temp.write_text(json.dumps({**self.state, "_seq": self.seq}, ensure_ascii=False))
            temp.replace(self.path)
            self.changed.notify_all()
            return self.seq


class Handler(SimpleHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    shared: Shared
    packed: dict  # path -> (mtime, gzipped bytes)

    def reply(self, body):
        data = json.dumps(body, ensure_ascii=False).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        route = urlparse(self.path).path
        if route == "/api/ping":
            return self.reply({"ok": True})
        if route == "/api/state":
            with self.shared.changed:
                return self.reply({"state": self.shared.state, "seq": self.shared.seq})
        if route == "/api/events":
            return self.events(self.shared, parse_qs(urlparse(self.path).query).get("client", [""])[0])
        path = Path(self.translate_path(self.path))
        if route.endswith(PACKED) and path.is_file() and "gzip" in self.headers.get("Accept-Encoding", ""):
            return self.send_packed(path)
        return super().do_GET()

    def send_packed(self, path):
        mtime = path.stat().st_mtime
        if self.packed.get(path, (None,))[0] != mtime:
            self.packed[path] = (mtime, gzip.compress(path.read_bytes(), 6))
        data = self.packed[path][1]
        self.send_response(200)
        self.send_header("Content-Type", self.guess_type(str(path)))
        self.send_header("Content-Encoding", "gzip")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_POST(self):
        if urlparse(self.path).path == "/api/presence":
            self.shared.visit(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            return self.reply({})
        if urlparse(self.path).path != "/api/ops":
            return self.send_error(404)
        body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
        if any(len(op["p"]) < 2 and op["p"][0] in ITEMS for op in body["ops"]):
            return self.send_error(400, "an op replaces a whole collection")
        return self.reply({"seq": self.shared.commit(body["client"], body["ops"])})

    def events(self, r, client):
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-store")
        self.send_header("Connection", "close")
        self.close_connection = True
        self.end_headers()
        sent, moved = int(self.headers.get("Last-Event-ID") or r.seq), -1
        r.stream(client, True)
        try:
            while True:
                with r.changed:
                    r.changed.wait_for(
                        lambda sent=sent, moved=moved: r.seq > sent or r.moved != moved, timeout=3
                    )
                    batches = [(s, b) for s, b in r.log if s > sent]
                    pages = r.present()
                    news, moved = r.moved != moved, r.moved
                if news:
                    self.wfile.write(
                        f"event: presence\ndata: {json.dumps(pages, ensure_ascii=False)}\n\n".encode()
                    )
                for seq, batch in batches:
                    self.wfile.write(f"id: {seq}\ndata: {json.dumps(batch, ensure_ascii=False)}\n\n".encode())
                    sent = seq
                self.wfile.write(b": keep-alive\n\n")
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            return
        finally:
            r.stream(client, False)

    def end_headers(self):
        # Page code is never kept; rebuilt data files show on a plain reload.
        route = urlparse(self.path).path
        if HASHED.search(route):
            self.send_header("Cache-Control", "max-age=31536000, immutable")
        elif route.endswith(("/", ".html", ".js", ".css")):
            self.send_header("Cache-Control", "no-store")
        elif not route.startswith("/api/"):
            self.send_header("Cache-Control", "no-cache")
        super().end_headers()

    def log_message(self, *args):
        pass


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("site", type=Path)
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--port", type=int, default=8090)
    parser.add_argument("--bind", default="0.0.0.0")
    args = parser.parse_args()
    args.data.mkdir(parents=True, exist_ok=True)
    handler = partial(
        type("Site", (Handler,), dict(shared=Shared(args.data / "shared.json"), packed={})),
        directory=str(args.site),
    )
    ThreadingHTTPServer.daemon_threads = True
    ThreadingHTTPServer((args.bind, args.port), handler).serve_forever()


if __name__ == "__main__":
    main()
