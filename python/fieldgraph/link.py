"""Worker messages over one call stream (contracts.md §2.7): the inbox and stream params.

A message is `(meta, batch or None)`; `_native.CallStream` frames it (fg-model `wire.rs`) and a
new blob's bytes go up from Rust (`send_file`). The inbox keeps messages that arrive before they
are asked for, opens `Device` refs as they come, reads blobs by `BlobGet` and sends reply batches
after the blobs (`BlobPut`) and device refs they hold.
"""

import functools
import json
import tempfile

import pyarrow as pa

from fieldgraph import codec, tensor
from fieldgraph.blob import Blob

PUT = 8 << 20
END = {"Mark": "End"}


def meta_json(meta) -> str:
    """A meta in serde_json's form, as the native stream parses it."""
    return json.dumps(meta, separators=(",", ":"), ensure_ascii=False)


def _old_native(stream) -> tuple:  # THIN TEMP: until the rebuild with framing in CallStream; then deleted
    def recv():
        buf = stream.recv()
        if buf is None:
            return None
        n = int.from_bytes(buf[:4], "little")
        start, meta = -(-(4 + n) // 64) * 64, json.loads(bytes(buf[4 : 4 + n]))
        return meta, None if start >= len(buf) else pa.ipc.open_stream(
            pa.py_buffer(buf)[start:]
        ).read_next_batch()

    def send(meta, batch=None):
        text = meta_json(meta).encode()
        head = len(text).to_bytes(4, "little") + text
        stream.send(head + bytes(-len(head) % 64) + (b"" if batch is None else codec.ipc(batch)))

    def send_file(path, chunk):
        import os

        send({"BlobPut": {"hash": None, "len": os.path.getsize(path)}})
        with open(path, "rb") as f:
            while data := f.read(chunk):
                send("Batch", pa.record_batch({"data": pa.array([data], pa.binary())}))

    return recv, send, send_file


def native(stream) -> tuple:
    """`recv`, `send` and `send_file` over a native call stream, with metas as JSON values."""
    if not hasattr(stream, "send_file"):
        return _old_native(stream)

    def recv():
        got = stream.recv()
        return got and (json.loads(got[0]), got[1])

    def send(meta, batch: pa.RecordBatch | None = None) -> None:
        stream.send(meta_json(meta), batch)

    return recv, send, stream.send_file


def state_bytes(v) -> bytes:
    """A checkpoint's codec bytes: equal states give equal bytes."""
    return codec.ipc(codec.encode({"state": [v]}))


def state_value(data: bytes):
    return codec.decode(pa.ipc.open_stream(pa.py_buffer(data)).read_next_batch())[0]["state"]


class Inbox:
    """One call stream: messages not yet asked for wait here; device refs open as they come."""

    def __init__(self, recv, send, send_file=None):
        self.recv, self.send, self.send_file, self.pending = recv, send, send_file, []
        self.passes, self.devices = {}, {}
        self.streams, self.consumed = [], {}  # rows read in the current pass of each stream param
        self.tmp = tempfile.gettempdir()

    def take(self, want=lambda meta: True) -> tuple:
        for i, (meta, body) in enumerate(self.pending):
            if want(meta):
                return self.pending.pop(i)
        while (got := self.recv()) is not None:
            meta, body = got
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
        columns = self.columns(batch)
        return [dict(zip(columns, row, strict=True)) for row in zip(*columns.values(), strict=True)]

    def columns(self, batch: pa.RecordBatch | None) -> dict[str, list]:
        blob = functools.partial(Blob.at, self.tmp, fetch=self.fetch)
        return {} if batch is None else codec.decode_columns(batch, blob, lambda i: self.devices[i][0])

    def fetch(self, hash: str, at: bytes | None, start: int, end: int) -> tuple[bytes, int]:
        rng = {"start": start, "end": end}
        self.send({"BlobGet": {"hash": hash, "at": at and list(at), "range": rng}})
        info, _ = self.take(lambda m: isinstance(m, dict) and ("BlobInfo" in m or "Failed" in m))
        if "Failed" in info:
            raise OSError(f"blob {hash}: {info['Failed']}")
        data = []
        while (got := self.take(lambda m: m in ("Batch", END)))[0] == "Batch":
            data += got[1].column(0).to_pylist()
        return b"".join(data), info["BlobInfo"]["len"]

    def reply(
        self, meta, columns: dict, schema_meta: dict | None = None, declared: dict | None = None
    ) -> None:
        """Sends one reply batch after the blobs and device refs it holds."""
        blobs, devices = {}, []
        batch = codec.encode(columns, blobs, devices, declared or {})
        for path in blobs.values():
            self.send_file(str(path), PUT)
        for ref in devices:
            self.send({"Device": ref})
        self.send(meta, batch.replace_schema_metadata(schema_meta) if schema_meta else batch)

    def read(self) -> list[int]:
        """Rows consumed so far in the current pass of each stream parameter, in `Call.streams`
        order: where a link ends when the node sends input ahead (N-chain R6)."""
        return [self.consumed.get(s, 0) for s in self.streams]

    def close(self) -> None:
        for ref_id, (_, dev) in self.devices.items():
            tensor.close_ref(dev)
            self.send({"Release": ref_id})
        self.devices.clear()


class Stream:
    """A stream parameter: each `iter()` is a new pass."""

    def __init__(self, inbox: Inbox, param: str):
        self.inbox, self.param = inbox, param

    def __iter__(self):
        inbox, param = self.inbox, self.param
        n = inbox.passes[param] = inbox.passes.get(param, -1) + 1
        inbox.send({"Pass": {"param": param}})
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
