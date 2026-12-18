"""Cross-process protocol tests with real Python leaves and sealed Arrow arenas."""

from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import sys

import pyarrow as pa
import pytest


ROOT = Path(__file__).resolve().parents[2]
WORKER = ROOT / "py/tensorlane/worker.py"
OPS = '''
from dataclasses import dataclass
from datetime import datetime
import asyncio
from pathlib import Path
from typing import AsyncIterator, Iterator


@dataclass
class Entry:
    word: str
    i: int


def source(prefix: str, n: int = 1025) -> Iterator[Entry]:
    for i in range(n):
        yield Entry(prefix + str(i), i)


async def delayed(x: int, offset: int = 1) -> tuple[str, int]:
    await asyncio.sleep(.0001 * (5 - x))
    return f"x{x}", x + offset


class Prefix:
    def __init__(self, base: str):
        self.base = base
        self.n = 0

    def __call__(self, entry: Entry, numbers: list[int]) -> str:
        self.n += 1
        return f"{self.base}{entry.word}{sum(numbers)}#{self.n}"


def invalid(n: int) -> Iterator[int]:
    yield from range(1023)
    yield n
    yield False


def secret(token: str) -> str:
    raise ValueError(f"token is {token}")


def touch(x: Path) -> tuple[Path, bytes]:
    import io
    assert x.stat().st_size == 2 ** 34
    with x.open("rb") as file:
        assert isinstance(file, io.BufferedReader)
        file.seek(-3, 2)
        return x, file.read(2)


def unpack(x: Path) -> bytes:
    assert x.is_dir() and str(x) == str(Path(x))
    return (x / "data.bin").read_bytes()


def small(x: Path) -> bytes:
    assert x.stat().st_size == 3
    assert x.read_bytes() == x.read_bytes()
    with x.open("rb") as reader:
        reader.seek(1)
        return reader.read(1)


def untouched(x: Path) -> Path:
    return x


def save(name: str) -> Path:
    path = Path(name)
    if name == 'large.bin':
        with path.open('wb') as out:
            out.truncate(2 ** 32 + 3)
    elif name == 'folder':
        path.mkdir()
        (path / 'inner').write_bytes(b"stored")
    else:
        path.write_bytes(b"saved")
    return path


async def events(x: int) -> AsyncIterator[Entry]:
    for i in range(x):
        yield Entry("row", i)


class Accumulator:
    def __init__(self):
        self.total = 0

    def __call__(self, a: Iterator[int], b: Iterator[int]) -> int:
        self.total += sum(a) + sum(b)
        return self.total

    def state_dict(self):
        return {"sum": self.total}

    def load_state_dict(self, state):
        self.total = state["sum"]


def stats(rows: Iterator[Entry]) -> int:
    return sum(row.i for row in rows)


def next_value(x: int) -> int:
    return x + 1


@dataclass
class EntryList:
    value: list[Entry]


def entries(values: list[Entry]) -> EntryList:
    return EntryList([Entry(v.word.upper(), v.i + 1) for v in values])


@dataclass
class Vector:
    value: list[float]


def transform(value: list[float]) -> Vector:
    return Vector([v + .5 for v in value])
'''


def receive(sock, size):
    data = sock.recv(size, socket.MSG_WAITALL)
    assert len(data) == size
    return data


def payload(sock):
    return receive(sock, int.from_bytes(receive(sock, 4), "big"))


def pack(data):
    return struct.pack(">I", len(data)) + data


def schema(**fields):
    return [{"name": n, "ty": t, "key": False} for n, t in fields.items()]


def row_input(slot="pos:0"):
    return {"Input": {"domain": "row", "delivery": "Row", "value": {"Slot": slot}}}


def leaf(symbol, args, outputs, shape="Map1To1", constructor=None):
    output = "Iterator" if shape in ("Source", "Expand1ToN", "ManyToMany") else "Single"
    scope = {"Source": "Once", "Once": "Once", "Reduce": "Global", "ManyToMany": "Global"}.get(shape, "Row")
    call = {"file": "ops/test.py", "symbol": symbol, "args": args, "output": output,
            "constructor": constructor or {}, "key": [], "scope": scope, "order": "Input"}
    return {"id": symbol, "outputs": outputs, "hints": {"concurrency": "3"},
            "actors": [], "kind": {"Compute": {"shape": shape, "runtime": "Python", "call": call}}}


def send(sock, op, columns=None, shared=True, metadata=None):
    sock.sendall(pack(json.dumps(op).encode()))
    send_batch(sock, columns, shared, metadata)


def send_batch(sock, columns, shared=True, metadata=None):
    batch = pa.record_batch(columns or {"_pos": [0]})
    if metadata:
        batch = batch.replace_schema_metadata(metadata)
    with pa.BufferOutputStream() as stream:
        with pa.ipc.new_stream(stream, batch.schema) as writer:
            writer.write_batch(batch)
        data = stream.getvalue().to_pybytes()
    if shared:
        fd = os.memfd_create("arrow-input", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
        try:
            assert os.write(fd, data) == len(data)
            fcntl.fcntl(fd, 1033, 15)
            socket.send_fds(sock, [b"F"], [fd])
        finally:
            os.close(fd)
    else:
        sock.sendall(b"B" + pack(data))


def response(sock, shared=True, *, terminal=None):
    tag, fds, _, _ = socket.recv_fds(sock, 1, 1)
    if tag == b"D":
        assert not fds
        result = json.loads(payload(sock))
        assert set(result) == {"scopes", "rows"} and type(result["rows"]) is dict
        assert all(type(n) is int and 0 <= n < 1 << 64 for n in [result["scopes"], *result["rows"].values()])
        assert terminal is None or result == terminal
        return None
    if tag == b"E":
        return payload(sock).decode()
    if shared:
        assert tag == b"F"
        fd, = fds
        assert fcntl.fcntl(fd, 1034) & 15 == 15
        src = pa.memory_map(f"/proc/self/fd/{fd}", "r")
        os.close(fd)
    else:
        assert tag == b"B"
        src = pa.BufferReader(payload(sock))
    with src, pa.ipc.open_stream(src) as stream:
        batch, = list(stream)
        return batch.schema.metadata[b"tl.port"].decode(), batch


def stream_batch(sock, count, shared=True):
    """Read one logical prefix without assuming transport frame boundaries."""
    pieces = []
    remaining = count
    while True:
        port, batch = response(sock, shared)
        assert port == "" and batch.num_rows <= 1024
        if pieces:
            assert batch.schema.metadata == pieces[0].schema.metadata
        pieces.append(batch)
        remaining -= batch.num_rows
        if not remaining:
            return pa.Table.from_batches(pieces)
        assert batch.num_rows and remaining > 0


@pytest.fixture
def worker(tmp_path):
    with open_worker(tmp_path) as connection:
        yield connection


@contextmanager
def open_worker(tmp_path):
    (tmp_path / "ops").mkdir()
    (tmp_path / "ops/test.py").write_text(OPS)
    client, child = socket.socketpair()
    client.settimeout(8)
    env = dict(os.environ, TL_SECRET_API_KEY="test-value-123")
    proc = subprocess.Popen([sys.executable, "-u", WORKER], stdin=child, cwd=tmp_path, env=env)
    child.close()
    try:
        yield client
    finally:
        client.close()
        if proc.wait(timeout=5):
            pytest.fail(f"worker exited {proc.returncode}")


def test_record_lists_and_warm_constructor(worker):
    record = {"Record": ["Entry", {"word": row_input("pos:0.word"), "i": {"Literal": "1"}}]}
    args = {"pos:0": record, "kw:numbers": {"List": [{"Literal": "2"}, {"Literal": "3"}]}}
    op = leaf("Prefix", args, {"": schema(value="Str")}, constructor={"pos:0": {"Literal": '"x"'}})
    for i in [1, 2]:
        send(worker, op, {"pos:0.word": ["abc"]})
        assert response(worker)[1].column(0).to_pylist() == [f"xabc5#{i}"]
        assert response(worker) is None


def test_invalid_generator_tail_and_secret_redaction(worker):
    op = leaf("invalid", {"pos:0": {"Literal": "7"}}, {"": schema(value="Int")}, "Source")
    send(worker, op)
    assert stream_batch(worker, 1024).column(0).to_pylist() == [*range(1023), 7]
    assert "expected int64" in response(worker)
    op = leaf("secret", {"pos:0": {"Secret": "API_KEY"}}, {"": schema(value="Str")})
    send(worker, op)
    failure = response(worker)
    assert "test-value-123" not in failure and "[redacted]" in failure
    assert " · Traceback · " in failure and "test.py:" in failure and "in secret" in failure and "\n" not in failure


def test_blob_lazy_range_passthrough_and_new_files(worker):
    descriptor = b"x" * 32 + bytes(12) + (2 ** 34).to_bytes(8, "little")
    inputs = {"pos:0": pa.array([descriptor], type=pa.binary(52))}
    args = {"pos:0": row_input()}
    send(worker, leaf("untouched", args, {"": schema(value="Blob")}), inputs)
    assert response(worker)[1].column(0)[0].as_py() == descriptor
    assert response(worker) is None
    send(worker, leaf("touch", args, {"0": schema(value="Blob"), "1": schema(value="Bytes")}), inputs)
    assert receive(worker, 53) == b"R" + descriptor
    assert struct.unpack(">QQ", receive(worker, 16)) == (2 ** 34 - 3, 2 ** 34)
    worker.sendall(pack(b"abc"))
    assert response(worker)[1].column(0)[0].as_py() == descriptor
    assert response(worker)[1].column(0)[0].as_py() == b"ab"
    assert response(worker) is None
    for name, tag, body in [("model.bin", b"W", b"saved"), ("folder", b"T", b"folder"), ("large.bin", b"P", b"large.bin")]:
        send(worker, leaf("save", {"pos:0": {"Literal": json.dumps(name)}}, {"": schema(value="Blob")}))
        assert receive(worker, 1) == tag
        assert payload(worker) == body
        worker.sendall(descriptor)
        assert response(worker)[1].column(0)[0].as_py() == descriptor
        assert response(worker) is None


def test_async_expand_and_reduce(worker):
    send(worker, leaf("events", {"pos:0": row_input()},
                      {"": schema(word="Str", i="Int")}, "Expand1ToN"), {"pos:0": [0, 1, 2]})
    _, empty = response(worker)
    assert empty.num_rows == 0 and empty.schema.metadata[b"tl.done"] == b"1"
    assert empty.schema.metadata[b"tl.parent"] == b"0"
    for parent in (1, 2):
        batch = stream_batch(worker, parent)
        assert batch.column(1).to_pylist() == list(range(parent))
        assert batch.schema.metadata[b"tl.parent"] == str(parent).encode()
    assert response(worker) is None
    inner = {"Record": ["Entry", {"word": "pos:0.word", "i": "pos:0.i"}]}
    args = {"pos:0": {"Input": {"value": inner, "domain": "group:0", "delivery": "Iterator"}}}
    send(worker, leaf("stats", args, {"": schema(value="Int")}, "Reduce"),
         {"pos:0.word": ["a", "b"], "pos:0.i": [4, 5]})
    assert response(worker)[1].column(0).to_pylist() == [9]
    assert response(worker) is None


def test_small_blob_and_canonical_directory_read_once(worker):
    import io
    import tarfile

    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as archive:
        root = tarfile.TarInfo("./")
        root.type = tarfile.DIRTYPE
        archive.addfile(root)
        file = tarfile.TarInfo("data.bin")
        file.size = 3
        archive.addfile(file, io.BytesIO(b"abc"))

    for name, body, expected in [("small", b"abc", b"b"), ("unpack", buf.getvalue(), b"abc")]:
        descriptor = b"x" * 32 + bytes(12) + len(body).to_bytes(8, "little")
        inputs = {"pos:0": pa.array([descriptor], type=pa.binary(52))}
        op = leaf(name, {"pos:0": row_input()}, {"": schema(value="Bytes")})
        send(worker, op, inputs)
        assert receive(worker, 53) == b"R" + descriptor
        assert struct.unpack(">QQ", receive(worker, 16)) == (0, len(body))
        worker.sendall(pack(body))
        assert response(worker)[1].column(0)[0].as_py() == expected
        assert response(worker) is None


def test_large_map_batch_and_list_of_generated_records(worker):
    args = {"pos:0": row_input()}
    op = leaf("next_value", args, {"": schema(value="Int")})
    op["hints"] = {}
    send(worker, op, {"pos:0": list(range(1025))})
    assert response(worker)[1].column(0).to_pylist() == list(range(1, 1025))
    assert response(worker)[1].column(0).to_pylist() == [1025]
    assert response(worker) is None
    op = leaf("entries", args, {"": schema(value={"List": {"Named": "Entry"}})})
    send(worker, op, {"pos:0": [[{"word": "x", "i": 2}]]})
    assert response(worker)[1].column(0).to_pylist() == [[{"word": "X", "i": 3}]]
    assert response(worker) is None


def test_reject_unsealed_shared_memory(worker):
    worker.sendall(pack(b"{}"))
    fd = os.memfd_create("unsealed", os.MFD_CLOEXEC | os.MFD_ALLOW_SEALING)
    try:
        socket.send_fds(worker, [b"F"], [fd])
    finally:
        os.close(fd)
    assert "expected bounded sealed descriptor" in response(worker)


def test_resume_suffix_and_independent_stream_lengths(worker):
    args = {k: {"Input": {"value": {"Slot": k}, "domain": k, "delivery": "Iterator"}} for k in ("pos:0", "kw:b")}
    op = leaf("Accumulator", args, {"": schema(value="Int")}, "Reduce")
    metadata = {b"tl.lengths": b'{"pos:0":3,"kw:b":1}', b"tl.resume": b"1"}
    for initial, total in [(None, 10), (b'{"sum":44}', 54), (None, 10)]:
        meta = {**metadata, b"tl.state": initial} if initial else metadata
        send(worker, op, {"pos:0": [1, 2, 3], "kw:b": [4, None, None]}, metadata=meta)
        assert response(worker)[1].column(0).to_pylist() == [total]
        _, state = response(worker)
        assert not state.num_rows
        assert json.loads(state.schema.metadata[b"tl.state"]) == {"sum": total}
        assert response(worker) is None


def test_column_requires_explicit_delivery(worker):
    op = leaf("next_value", {"pos:0": {"Slot": "pos:0"}}, {"": schema(value="Int")})
    op["hints"] = {}
    send(worker, op, {"pos:0": [1]})
    assert "unknown argument kind Slot" in response(worker)
