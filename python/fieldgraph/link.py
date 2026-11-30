"""Worker messages over one call stream (contracts.md §2.7): framing, the inbox and stream params.

A message is a u32 LE length, JSON meta (serde_json's form), zero padding to a multiple of 64
bytes, then the Arrow IPC stream of its batch, if it has one. The inbox keeps messages that arrive
before they are asked for, opens `Device` refs as they come, reads blobs by `BlobGet` and sends
reply batches after the blobs (`BlobPut`) and device refs they hold.
"""

import functools
import json
import os
import tempfile

import pyarrow as pa

from fieldgraph import codec, tensor
from fieldgraph.blob import Blob

ALIGN, PUT = 64, 8 << 20
END = {"Mark": "End"}


def encode(meta, batch: pa.RecordBatch | None = None) -> bytes:
    text = json.dumps(meta, separators=(",", ":"), ensure_ascii=False).encode()
    head = len(text).to_bytes(4, "little") + text
    head += bytes(-len(head) % ALIGN)
    return head if batch is None else head + codec.ipc(batch)


def decode(buf: bytes) -> tuple:
    """The meta and the batch (None without one); the batch is a view of `buf`."""
    n = int.from_bytes(buf[:4], "little")
    start = -(-(4 + n) // ALIGN) * ALIGN
    if start >= len(buf):
        return json.loads(bytes(buf[4 : 4 + n])), None
    return json.loads(bytes(buf[4 : 4 + n])), pa.ipc.open_stream(pa.py_buffer(buf)[start:]).read_next_batch()


def state_bytes(v) -> bytes:
    """A checkpoint's codec bytes: equal states give equal bytes."""
    return codec.ipc(codec.encode({"state": [v]}))


def state_value(data: bytes):
    return codec.decode(pa.ipc.open_stream(pa.py_buffer(data)).read_next_batch())[0]["state"]


class Inbox:
    """One call stream: messages not yet asked for wait here; device refs open as they come."""

    def __init__(self, recv, send):
        self.recv, self.send, self.pending, self.passes, self.devices = recv, send, [], {}, {}
        self.streams, self.consumed = [], {}  # rows read in the current pass of each stream param
        self.tmp = tempfile.gettempdir()

    def take(self, want=lambda meta: True) -> tuple:
        for i, (meta, body) in enumerate(self.pending):
            if want(meta):
                return self.pending.pop(i)
        while (buf := self.recv()) is not None:
            meta, body = decode(buf)
            if isinstance(meta, dict) and "Device" in meta:
                self.devices[meta["Device"]["id"]] = tensor.open_ref(meta["Device"])
            elif isinstance(meta, dict) and "Release" in meta:
                tensor.release(meta["Release"])
            elif want(meta):
                return meta, body
            else:
                self.pending.append((meta, body))
        return None, None

    def rows(self, batch: pa.RecordBatch | None) -> list[dict]:
        blob = functools.partial(Blob.at, self.tmp, fetch=self.fetch)
        return [] if batch is None else codec.decode(batch, blob, lambda i: self.devices[i][0])

    def fetch(self, hash: str, at: bytes | None, start: int, end: int) -> tuple[bytes, int]:
        rng = {"start": start, "end": end}
        self.send(encode({"BlobGet": {"hash": hash, "at": at and list(at), "range": rng}}))
        info, _ = self.take(lambda m: isinstance(m, dict) and "BlobInfo" in m)
        data = []
        while (got := self.take(lambda m: m in ("Batch", END)))[0] == "Batch":
            data += got[1].column(0).to_pylist()
        return b"".join(data), info["BlobInfo"]["len"]

    def reply(self, meta, columns: dict, schema_meta: dict | None = None) -> None:
        """Sends one reply batch after the blobs and device refs it holds."""
        blobs, devices = {}, []
        batch = codec.encode(columns, blobs, devices)
        for path in blobs.values():
            size = os.path.getsize(path)
            self.send(encode({"BlobPut": {"hash": None, "len": size}}))
            with open(path, "rb") as f:
                while chunk := f.read(PUT):
                    self.send(encode("Batch", pa.record_batch({"data": pa.array([chunk], pa.binary())})))
        for ref in devices:
            self.send(encode({"Device": ref}))
        self.send(encode(meta, batch.replace_schema_metadata(schema_meta) if schema_meta else batch))

    def read(self) -> list[int]:
        """Rows consumed so far in the current pass of each stream parameter, in `Call.streams`
        order: where a link ends when the node sends input ahead (N-chain R6)."""
        return [self.consumed.get(s, 0) for s in self.streams]

    def close(self) -> None:
        for ref_id, (_, dev) in self.devices.items():
            tensor.close_ref(dev)
            self.send(encode({"Release": ref_id}))
        self.devices.clear()


class Stream:
    """A stream parameter: each `iter()` is a new pass."""

    def __init__(self, inbox: Inbox, param: str):
        self.inbox, self.param = inbox, param

    def __iter__(self):
        inbox, param = self.inbox, self.param
        n = inbox.passes[param] = inbox.passes.get(param, -1) + 1
        inbox.send(encode({"Pass": {"param": param}}))
        inbox.consumed[param] = 0
        while True:
            meta, body = inbox.take(lambda m: isinstance(m, dict) and m.get("Input", {}).get("param") == param
                                    and m["Input"]["pass"] == n)  # fmt: skip
            if meta is None:
                raise EOFError(f"stream {param!r} closed during pass {n}")
            rows = inbox.rows(body)
            for r in [r["value"] for r in rows] if body.schema.names == ["value"] else rows:
                inbox.consumed[param] += 1
                yield r
            if meta["Input"]["end"]:
                return

    async def __aiter__(self):
        for x in self:
            yield x
