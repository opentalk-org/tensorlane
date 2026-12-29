"""Version binding across real HTTP requests and a CLI process boundary."""
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
from threading import Thread

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from sdk_project import kill_isolated_host, pipeline, repo
from sdk_retry import invoke, rejected


@pytest.mark.parametrize("kind", ["jsonl", "parquet"])
def test_file_remote_version(repo, monkeypatch, kind):
    received = []
    value = 5
    drift = False

    class File(BaseHTTPRequestHandler):
        def do_HEAD(self):
            if self.path.startswith("/redirect"):
                self.send_response(302)
                self.send_header("Location", "/sample" if self.path == "/redirect" else "https://denied.invalid/input")
                self.end_headers()
                return
            self.serve(False)

        def do_GET(self):
            self.serve(True)

        def serve(self, read):
            current = value + int(read and drift)
            rows = [{"amount": current}, {"amount": 6}]
            body = "\n".join(map(json.dumps, rows)).encode()
            if kind == "parquet":
                with pa.BufferOutputStream() as stream:
                    pq.write_table(pa.Table.from_pylist(rows), stream)
                    body = stream.getvalue().to_pybytes()
            etag = f'"v{current}"'
            if read:
                received.append(self.headers.get("If-Match"))
                if received[-1] != etag:
                    self.send_error(412)
                    return
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("ETag", etag)
            self.end_headers()
            if read:
                self.wfile.write(body)

    source = "flow.tlane:incoming"
    sql = f'select amount from "{source}" order by _pos'
    with ThreadingHTTPServer(("127.0.0.1", 0), File) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            origin = f"http://127.0.0.1:{server.server_port}"
            monkeypatch.setenv("TL_INPUT_ORIGINS", origin)
            pipeline(repo, f"""
type Row {{ amount: int }}
let incoming: Row = {kind}("{origin}/redirect")
let escaping: Row = {kind}("{origin}/redirect-away")
let denied: Row = {kind}("https://denied.invalid/input")
""")
            rejected(repo, "plan", "flow.tlane:denied")
            rejected(repo, "plan", "flow.tlane:escaping")
            assert invoke(repo, "run", source)["completed_rows"] == 2
            assert invoke(repo, "sql", sql) == [{"amount": 5}, {"amount": 6}]
            kill_isolated_host(repo)
            assert invoke(repo, "run", source)["leases"] == 0
            assert received == ['"v5"']
            plan = invoke(repo, "plan", source)
            value = 9
            rejected(repo, "run", source, "--plan", plan["plan_hash"])
            drift = True
            failed = invoke(repo, "run", source, status=1)
            assert failed["status"] == "failed" and "external input changed" in failed["error"]
            assert invoke(repo, "sql", sql) == [{"amount": 5}, {"amount": 6}]
            drift = False
            assert invoke(repo, "run", source)["completed_rows"] == 2
            assert invoke(repo, "sql", sql) == [{"amount": 9}, {"amount": 6}]
            assert received == ['"v5"', '"v9"', '"v9"']
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize("kind", ["jsonl", "parquet"])
def test_file_local_version(repo, monkeypatch, kind):
    import os

    root = repo.parent / "allowed files"
    root.mkdir()
    monkeypatch.setenv("TL_INPUT_ROOT", str(root))
    allowed = root / "data"
    denied = repo.parent / "private"
    denied.write_bytes(b'{"amount":7}')
    link = root / "link"
    link.symlink_to(denied)
    location = allowed.as_uri() if kind == "jsonl" else str(allowed)
    source = "flow.tlane:incoming"

    def write(amount):
        if kind == "jsonl":
            allowed.write_bytes(b" " * (64 << 10) + json.dumps({"amount": amount}).encode())
        else:
            pq.write_table(pa.Table.from_pylist([{"amount": amount}]), allowed, compression=None)

    write(3)
    pipeline(repo, f"""
type Sample {{ amount: int }}
let incoming: Sample = {kind}("{location}")
let denied: Sample = jsonl("{denied}")
let linked: Sample = jsonl("{link}")
""")
    for name in ("denied", "linked"):
        assert str(root) not in rejected(repo, "plan", f"flow.tlane:{name}")
    assert invoke(repo, "run", source)["completed_rows"] == 1
    assert invoke(repo, "run", source)["leases"] == 0
    plan = invoke(repo, "plan", source)
    assert str(allowed) not in json.dumps(plan)
    before = allowed.stat()
    write(8)
    os.utime(allowed, ns=(before.st_atime_ns, before.st_mtime_ns))
    assert allowed.stat().st_size == before.st_size
    rejected(repo, "run", source, "--plan", plan["plan_hash"])
    assert invoke(repo, "run", source)["completed_rows"] == 1
    assert invoke(repo, "sql", f'select amount from "{source}"') == [{"amount": 8}]


def test_file_large_parquet_blobs(repo):
    pq.write_table(pa.table({"parts": [[b"a" * 65537, b"abc"], [], [b"a" * 65536]]}), repo / "data.parquet")
    pipeline(repo, """
type Entry { parts: list[blob] }
from "leaf.py" import lengths
let source: Entry = parquet("data.parquet")
let result = lengths(source.parts)
""", """
from pathlib import Path

def lengths(parts: list[Path]) -> int:
    for part in parts:
        assert len(part.read_bytes()) == part.stat().st_size
    return sum(part.stat().st_size for part in parts)
""")
    invoke(repo, "run", "flow.tlane:source")
    kill_isolated_host(repo)
    invoke(repo, "run", "flow.tlane:result")
    assert invoke(repo, "sql", 'select value from "flow.tlane:result" order by _pos') == [
        {"value": n} for n in (65540, 0, 65536)
    ]


def test_file_worker_blob_inline_threshold(repo, monkeypatch):
    monkeypatch.setenv("TL_FUSE", "1")
    pipeline(repo, """
from "leaf.py" import create, size
let small = create(65536)
let large = create(65537)
let inline = size(small.value)
let referenced = size(large.value)
""", """
from pathlib import Path
import mmap
import os

def create(n: int) -> Path:
    path = Path(os.environ["TMPDIR"]) / "payload"
    path.write_bytes(b"x" * n)
    return path

def size(path: Path) -> int:
    n = path.stat().st_size
    assert (path.descriptor is None) == (n <= 65536)
    actual = Path(path)
    if n > 65536 and os.environ.get("TL_FUSE") == "1":
        assert actual.name == path.descriptor[:32].hex()
        assert actual.stat().st_mode & 0o222 == 0
    with actual.open("rb") as source, mmap.mmap(source.fileno(),0,access=mmap.ACCESS_READ) as data:
        assert data[:] == b"x" * n
    return n
""")
    for value, table in [(65536, "inline"), (65537, "referenced")]:
        invoke(repo, "run", "flow.tlane:" + ("small" if value == 65536 else "large"))
        kill_isolated_host(repo)
        invoke(repo, "run", "flow.tlane:" + table)
        assert invoke(repo, "sql", f'select value from "flow.tlane:{table}"') == [{"value": value}]


@pytest.mark.parametrize("size", [0, (65 << 20) + 1])
def test_file_worker_directory_roundtrip(repo, size):
    pipeline(repo, """
from "leaf.py" import directory, content
let paths = directory()
let result = content(paths.value)
""", """
from pathlib import Path
import os

def directory() -> Path:
    root = Path(os.environ["TMPDIR"]) / "payload"
    (root / "empty").mkdir(parents=True)
    (root / "nested").mkdir()
    (root / "nested" / "item").write_text("value")
    with (root / "nested" / "data").open("wb") as file:
        file.seek(N)
        file.write(b"z")
    return root

def content(root: Path) -> str:
    assert root.is_dir() and (root / "empty").is_dir()
    assert root.exists() and sorted(p.name for p in root.iterdir()) == ["empty", "nested"]
    assert list(root.rglob("data")) == [root.joinpath("nested", "data")]
    with root.joinpath("nested", "data").open("rb") as file:
        file.seek(N)
        assert file.read() == b"z"
    return (root / "nested" / "item").read_text()
""".replace("seek(N)", f"seek({size})"))
    assert invoke(repo, "run", "flow.tlane:paths")["leases"] == 1
    kill_isolated_host(repo)
    assert invoke(repo, "run", "flow.tlane:result")["leases"] == 1
    assert invoke(repo, "sql", 'select value from "flow.tlane:result"') == [{"value": "value"}]


@pytest.mark.parametrize("kind", ["jsonl", "parquet"])
def test_file_remote_sample(repo, monkeypatch, kind):
    current = 4
    replace = False
    ranges, reads, heads = [], [], []

    def data(value):
        if kind == "jsonl":
            return json.dumps({"amount": value}).encode() + b" " * 70000
        table = pa.table({"amount": [value]}).replace_schema_metadata({b"pad": b"X" * 70000})
        with pa.BufferOutputStream() as stream:
            pq.write_table(table, stream)
            return stream.getvalue().to_pybytes()

    class File(BaseHTTPRequestHandler):
        def do_HEAD(self):
            heads.append(self.path)
            self.serve(False)

        def do_GET(self):
            self.serve(True)

        def serve(self, read):
            selection = self.headers.get("Range")
            # Execution reads the whole object once: a plain GET for JSONL,
            # one ranged GET from byte 0 for a small range-capable Parquet file.
            # Planning reads only the Parquet footer or the JSONL head.
            whole = read and (not selection or kind == "parquet" and selection.startswith("bytes=0-"))
            body = data(current + int(replace and whole))
            if read and self.headers.get("If-Match") != '"stable"':
                self.send_error(412)
                return
            if selection:
                first, last = map(int, selection.removeprefix("bytes=").split("-"))
                ranges.append((first, last))
                self.send_response(206)
                self.send_header("Content-Range", f"bytes {first}-{last}/{len(body)}")
                body = body[first:last + 1]
            else:
                self.send_response(200)
            if whole:
                reads.append(current)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Accept-Ranges", "bytes")
            self.send_header("ETag", '"stable"')
            self.end_headers()
            if read:
                self.wfile.write(body)

    source = "flow.tlane:incoming"
    sql = f'select amount from "{source}"'
    with ThreadingHTTPServer(("127.0.0.1", 0), File) as server:
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            origin = f"http://127.0.0.1:{server.server_port}"
            monkeypatch.setenv("TL_INPUT_ORIGINS", origin)
            pipeline(repo, f"""
type Row {{ amount: int }}
let incoming: Row = {kind}("{origin}/sample")
""")
            assert invoke(repo, "run", source)["completed_rows"] == 1
            heads.clear()
            assert invoke(repo, "run", source)["leases"] == 0
            # A warm run checks the version with a single HEAD.
            assert heads == ["/sample"]
            assert reads == [4] and ranges
            if kind == "jsonl":
                assert set(ranges) == {(0, 65535)}
            else:
                # Two footer ranges at planning, one whole-object range at execution.
                assert len(set(ranges)) == 3 and min(ranges)[0] == 0
            plan = invoke(repo, "plan", source)
            current = 5
            rejected(repo, "run", source, "--plan", plan["plan_hash"])
            replace = True
            failed = invoke(repo, "run", source, status=1)
            assert failed["status"] == "failed" and "external input changed" in failed["error"]
            assert invoke(repo, "sql", sql) == [{"amount": 4}]
            replace = False
            assert invoke(repo, "run", source)["completed_rows"] == 1
            assert invoke(repo, "sql", sql) == [{"amount": 5}]
            assert reads == [4, 5, 5]
        finally:
            server.shutdown()
            thread.join()
