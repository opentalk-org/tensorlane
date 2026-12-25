"""A joined node captures Path output and reopens it after publication."""

import json


def exercise(client, branch, project):
    root = project.checkout
    (root / "paths.py").write_text("""
from collections.abc import Iterator
from pathlib import Path
import os

def create() -> Iterator[Path]:
    for size in (0, 90000, 7, 90000, 5242881, 68157441):
        output = Path(os.environ["TMPDIR"]) / str(size)
        output.write_bytes(b"z" * size)
        yield output

def forward(path: Path) -> Path:
    return path

def verify(path: Path) -> int:
    size = path.stat().st_size
    with path.open("rb") as f:
        f.seek(max(0, size - 5))
        assert f.read() == b"z" * min(5, size)
    return size

def repeated(path: Path) -> int:
    return verify(path) + 1

def small() -> Iterator[Path]:
    for i in range(5):
        output = Path(os.environ["TMPDIR"]) / f"small{i}"
        output.write_bytes(bytes([65 + i]) * 300000)
        yield output

def whole(path: Path) -> int:
    data = path.read_bytes()
    assert data == data[:1] * len(data)
    return len(data)

def tail(path: Path) -> int:
    with path.open("rb") as f:
        f.seek(-5, 2)
        assert len(set(f.read())) == 1
    return path.stat().st_size

def temporary() -> Path:
    output = Path(os.environ["TMPDIR"]) / "unique"
    output.write_bytes(b"z" * 123456)
    return output
""")
    (root / "paths.tlane").write_text("""
from "paths.py" import create, forward, verify, repeated, small, whole, tail, temporary
let raw = create()
let preserved = forward(raw.value)
let sizes = verify(preserved.value)
tune sizes { persist = "disk" }
let again = repeated(preserved.value)
tune again { persist = "disk" }
temp let staged = temporary()
let length = verify(staged.value)
let retained = forward(staged.value)
let restored = verify(retained.value)
let packed = small()
let dense = whole(packed.value)
let tails = tail(packed.value)
""")
    project.bare("check path workers", "check", "--update-lock", "--codegen")
    for step in ("raw", "preserved", "sizes"):
        run = *branch, "run", f"paths.tlane:{step}", "--json"
        project.succeeded(json.loads(client(*run)))
        requests = project.wire.cut("joined Path " + step)
        blobs = [r for r in requests if "/blobs/" in r["path"]]
        if step == "raw":
            writes = [r for r in blobs if r["method"] == "PUT"]
            assert writes and all(r["query"] and r["status"] == 200 for r in writes)
            parts = [dict(r["params"]) for r in writes if r["params"]]
            assert sorted(int(part["partNumber"]) for part in parts) == [1,2,3,4,5]
            complete, = [r for r in blobs if r["method"] == "POST" and "uploadId" in dict(r["params"])]
            assert complete["none"] == "*" and {p["uploadId"] for p in parts} == {dict(complete["params"])["uploadId"]}
        if step == "preserved":
            assert not blobs, "forwarded descriptors must not move any blob payload"
        if step == "sizes":
            assert blobs and all(
                r["method"] == "GET" and r["query"] and r["match"] and r["range"]
                for r in blobs
            )
        project.succeeded(json.loads(client(*run)), hit=True)
        assert not project.wire.cut("joined warm Path")
    sql = 'SELECT value FROM "paths.tlane:sizes" ORDER BY _pos'
    rows = json.loads(client(*branch, "sql", sql, "--json"))
    assert [r["value"] for r in rows] == [0, 90000, 7, 90000, 5242881, 68157441]
    assert len(project.wire.cut("joined lengths")) == 1

    for name, result in [
        ("again", [1, 90001, 8, 90001, 5242882, 68157442]),
        ("length", [123456]),
        ("retained", None),
        ("restored", [123456]),
    ]:
        table = "paths.tlane:" + name
        project.succeeded(json.loads(client(*branch, "run", table, "--json")))
        io = [r for r in project.wire.cut("joined " + name) if "/blobs/" in r["path"]]
        if name in {"again", "length"}:
            assert not io, (name, io)
        if name == "retained":
            assert len([r for r in io if r["method"] == "PUT"]) == 1
        if result is not None:
            sql = f'SELECT value FROM "{table}" ORDER BY _pos'
            rows = json.loads(client(*branch, "sql", sql, "--json"))
            assert [r["value"] for r in rows] == result
            project.wire.cut("inspect " + name)

    # Five distinct 300,000-byte files share packs. Reading them in input
    # order takes one signed range that covers exactly the five abutting
    # values, never a sibling outside the request.
    project.succeeded(json.loads(client(*branch, "run", "paths.tlane:packed", "--json")))
    writes = [r for r in project.wire.cut("joined packed") if "/blobs/" in r["path"] and r["method"] == "PUT"]
    assert 1 <= len(writes) <= 5, writes
    project.succeeded(json.loads(client(*branch, "run", "paths.tlane:dense", "--json")))
    reads = [r for r in project.wire.cut("joined dense") if "/blobs/" in r["path"]]
    # At most one ranged GET per pack, however frames were grouped.
    assert 1 <= len(reads) <= len(writes), (reads, writes)
    assert all(r["method"] == "GET" and r["range"] and r["match"] for r in reads), reads
    rows = json.loads(client(*branch, "sql", 'SELECT value FROM "paths.tlane:dense" ORDER BY _pos', "--json"))
    assert [r["value"] for r in rows] == [300000] * 5
    # A tail read beyond one 256 KiB block fetches only its own range,
    # never the whole value or a neighbour.
    project.succeeded(json.loads(client(*branch, "run", "paths.tlane:tails", "--json")))
    reads = [r for r in project.wire.cut("joined tails") if "/blobs/" in r["path"]]
    assert len(reads) == 5 and all(r["method"] == "GET" and r["range"] for r in reads), reads
