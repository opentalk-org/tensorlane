"""FGP on a local cluster (design §6): every connection begins with `Hello`, seen in the
message trace (docs/features/transport.md), and a client speaking raw FGP gets ranged
blobs of its own project only."""

import json
import os
import re
import socket
import ssl
import struct
import subprocess

import pyarrow as pa

import fieldgraph as fg
from conftest import FG, Cluster, rows
from fieldgraph import _native

TRACE = re.compile(r"fgp: conn=(\d+) (send|recv) (\w+) (.*)")
ANSI = re.compile(r"\x1b\[[0-9;]*m")


def traced(lines):
    """(conn, direction, message, rest of the line) of each trace line."""
    return [m.groups() for ln in lines if (m := TRACE.search(ANSI.sub("", ln)))]


def fields(rest):
    return dict(kv.split("=", 1) for kv in re.findall(r"(\w+=\[[^\]]*\]|\w+=\{[^}]*\}|\w+=\S+)", rest))


def double(x: int) -> int:
    return 2 * x


def test_every_connection_begins_with_hello_and_a_workers_hello_names_it(tmp_path, monkeypatch):
    c = Cluster(tmp_path / "c", FG_LOG="warn,fgp=trace")
    try:
        node = c.node("h1")
        p = c.project(monkeypatch)
        t = p.table("t", [{"id": "a", "x": 1}])
        op = fg.op(double)
        p.worker("dbl", ops=[op], cpu=2, memory="1GB")
        t["y"] = op(t.x)
        assert p.run(t.y).wait(120).status == "succeeded"
        for proc in (c.server, node):
            first = {}
            for conn, _, msg, _ in traced(proc.lines):
                first.setdefault(conn, msg)
            assert first and set(first.values()) == {"Hello"}, first
        hellos = [fields(rest) for _, d, msg, rest in traced(node.lines) if (d, msg) == ("recv", "Hello")]
        worker = next(h for h in hellos if h["role"] == "worker")
        assert worker["project"] == f"local.{p.name}" and worker["language"] == "python"
        assert worker["worker"] == 'Some("dbl")' and worker["token"] == "set"
        assert worker["ops"] == '["double"]', worker
        assert (worker["cpu"], worker["gpu"], worker["memory"]) == ("2", "0", str(2**30)), worker
        assert int(worker["process"]) > 0 and worker["host"] == "h1"
        assert worker["transports"] != "[]"
        assign = next(fields(r) for _, d, m, r in traced(node.lines) if (d, m) == ("send", "Assign"))
        assert assign["op"] == "double" and assign["op_key"] and assign["bundle"].startswith("Some(")
    finally:
        c.close()


# plan gap: spec 3.34 adds `protocol`, `process_start`, `graphs`, `leases`, `session`, `bulk` to `Hello` (a `protocol` mismatch gets an `Error`); the plan does not say what a `Hello` without them gets, so this sends today's fields
class RawClient:
    """A client speaking FGP itself: TLS, frames of `u32 length, u8 body kind, u32 header
    length, JSON header, body` (crates/protocol/src/frame.rs)."""

    def __init__(self, address, token, ca, project, answer="Hello"):
        host, port = address.removeprefix("fg://").rsplit(":", 1)
        ctx = ssl.create_default_context(cafile=ca)
        self.sock = ctx.wrap_socket(socket.create_connection((host, int(port))), server_hostname=host)
        self.seq = 0
        self.send(
            {
                "type": "Hello",
                "process": str(os.getpid()),
                "role": "client",
                "project": project,
                "worker": None,
                "ops": [],
                "language": "python",
                "resources": {"cpu": 0, "gpu": 0, "memory_bytes": 0},
                "transports": ["tcp"],
                "host": socket.gethostname(),
                "labels": [],
                "listen": None,
                "token": token,
            }
        )
        self.answer = self.recv()[0]
        assert self.answer["type"] == answer, self.answer

    def send(self, msg):
        header = json.dumps(msg).encode()
        self.sock.sendall(struct.pack("<IBI", 1 + 4 + len(header), 0, len(header)) + header)

    def read(self, n):
        out = b""
        while len(out) < n:
            chunk = self.sock.recv(n - len(out))
            assert chunk, "the coordinator closed the connection"
            out += chunk
        return out

    def recv(self):
        (total,) = struct.unpack("<I", self.read(4))
        frame = self.read(total)
        kind, hlen = frame[0], struct.unpack("<I", frame[1:5])[0]
        body = frame[5 + hlen :]
        batch = pa.ipc.open_stream(body).read_all() if kind == 1 else None
        return json.loads(frame[5 : 5 + hlen]), batch

    def data_node(self):
        """The node runtime the coordinator picks for this client's data, and its ticket."""
        self.seq += 1
        self.send({"type": "Request", "seq": self.seq, "method": "data_node", "args": {}})
        msg, _ = self.recv()
        assert msg["type"] == "Reply", msg
        return msg["value"]["addr"], msg["value"]["ticket"]

    def fetch(self, h, offset=0, length=None):
        self.seq += 1
        self.send({"type": "Fetch", "seq": self.seq, "hash": h, "offset": offset, "len": length})
        msg, batch = self.recv()
        return msg, batch and batch.column("bytes")[0].as_py()


def test_a_raw_fetch_returns_the_range_of_its_own_projects_blob_only(tmp_path, monkeypatch):
    c = Cluster(tmp_path / "c")
    try:
        c.node("h1")

        def token(*args):
            out = subprocess.run(
                [str(FG), "token", "create", *args], env=c.base, capture_output=True, text=True
            )
            assert out.returncode == 0, out.stderr
            return out.stdout.strip()

        tp, tq = token("--org", "pp"), token("--org", "qq")
        data = os.urandom(1 << 20)
        (tmp_path / "big.bin").write_bytes(data)
        monkeypatch.setenv("FG_CA", c.ca)
        monkeypatch.setenv("FG_TOKEN", tp)
        p = fg.project("pp", cluster=c.address)
        p.table("files", [{"id": "a", "f": tmp_path / "big.bin"}])
        h = rows(p, "SELECT f FROM files")[0]["f"]

        coordinator = RawClient(c.address, tp, c.ca, "pp")
        msg, body = coordinator.fetch(h)
        assert msg["type"] == "Error" and "node runtime" in msg["message"] and body is None
        own = RawClient(*coordinator.data_node(), c.ca, "pp")
        msg, part = own.fetch(h, 100, 100)
        assert msg["type"] == "Blob" and part == data[100:200]
        _, whole = own.fetch(h)
        assert _native.hash_bytes(whole) == h

        other = RawClient(*RawClient(c.address, tq, c.ca, "qq").data_node(), c.ca, "qq")
        msg, body = other.fetch(h)
        assert msg["type"] == "Error" and msg["kind"] == "PermissionDenied" and body is None
        addr, _ = coordinator.data_node()
        refused = RawClient(addr, "not-a-ticket", c.ca, "pp", answer="Error")
        assert refused.answer["kind"] == "PermissionDenied", refused.answer
    finally:
        c.close()
