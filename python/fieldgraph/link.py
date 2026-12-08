"""Worker call stream (`Inbox`, `Stream`, deterministic seeding; contracts.md §2.7)."""

import functools
import importlib.abc
import json
import random
import sys
import tempfile
import time

from fieldgraph import _native
from fieldgraph.blob import Blob


def _codec():
    from fieldgraph import codec

    return codec


def _tensor():
    from fieldgraph import tensor

    return tensor


PUT, CHUNK, QUICK, SLOW, KEEP = 8 << 20, 8192, 0.025, 0.2, 16 << 20
END = {"Mark": "End"}
_current = [0]


def meta_json(meta) -> str:
    return json.dumps(meta, separators=(",", ":"), ensure_ascii=False)


def native(stream) -> tuple:
    """`recv`, `send` and `send_file` over a native call stream, with metas as JSON values."""
    recv = lambda: (got := stream.recv()) and (json.loads(got[0]), got[1])
    send = lambda meta, batch=None: stream.send(meta_json(meta), batch)
    return recv, send, stream.send_file


def state_bytes(v, blobs: dict | None = None) -> bytes:
    c = _codec()
    return c.ipc(c.encode({"state": [v]}, blobs))


def state_value(data: bytes, blob=None):
    import pyarrow as pa

    return _codec().decode(pa.ipc.open_stream(pa.py_buffer(data)).read_next_batch(), blob)[0]["state"]


class Inbox:
    """One call stream: queues out-of-order messages, opens `Device` refs, fetches blobs."""

    def __init__(self, recv, send, send_file=None):
        self.recv, self.send, self.send_file, self.pending = recv, send, send_file, []
        self.passes, self.devices, self.streams, self.consumed = {}, {}, [], {}
        self.kept: dict | None = None
        self.tmp, self.blob_s, self.waiting = tempfile.gettempdir(), 0.0, lambda: None

    def take(self, want=lambda meta: True) -> tuple:
        for i, (meta, body) in enumerate(self.pending):
            if want(meta):
                return self.pending.pop(i)
        while (got := self.recv()) is not None:
            meta, body = got
            if isinstance(meta, dict) and "Device" in meta:
                self.devices[meta["Device"]["id"]] = _tensor().open_ref(meta["Device"])
            elif isinstance(meta, dict) and "Release" in meta:
                _tensor().release(meta["Release"])
            elif want(meta):
                return meta, body
            else:
                self.pending.append((meta, body))
        return None, None

    def blob(self):
        return functools.partial(Blob.at, self.tmp, fetch=self.fetch)

    def rows(self, batch) -> list[dict]:
        if batch is None:
            return []
        return _codec().decode(batch, self.blob(), lambda i: self.devices[i][0])

    def columns(self, batch) -> dict[str, list]:
        return (
            {} if batch is None else _codec().decode_columns(batch, self.blob(), lambda i: self.devices[i][0])
        )

    def fetch(self, hash: str, at: bytes | None, start: int, end: int) -> tuple[bytes, int]:
        began = time.perf_counter()
        self.send({"BlobGet": {"hash": hash, "at": at and list(at), "range": {"start": start, "end": end}}})
        info, _ = self.take(lambda m: isinstance(m, dict) and ("BlobInfo" in m or "Failed" in m))
        if "Failed" in info:
            raise OSError(f"blob {hash}: {info['Failed']}")
        data = []
        while (got := self.take(lambda m: m in ("Batch", END)))[0] == "Batch":
            data += got[1].column(0).to_pylist()
        self.blob_s += time.perf_counter() - began
        return (data[0] if len(data) == 1 else b"".join(data)), info["BlobInfo"]["len"]

    def reply(
        self, meta, columns: dict, schema_meta: dict | None = None, declared: dict | None = None
    ) -> None:
        blobs, devices = {}, []
        batch = _codec().encode(columns, blobs, devices, declared or {})
        for path in blobs.values():
            self.send_file(str(path), PUT)
        for ref in devices:
            self.send({"Device": ref})
        self.send(meta, batch.replace_schema_metadata(schema_meta) if schema_meta else batch)

    def reply_actor(self, values: list, raised: dict) -> None:
        meta = {"Return": {"row": 0}}
        try:
            self.reply(meta, {"value": values, **raised})
        except TypeError:
            if len(values) <= 1:
                raise
            blobs, devices = {}, []
            c = _codec()
            packed = [c.ipc(c.encode({"value": [v]}, blobs, devices)) for v in values]
            batch = c.encode({"__fg_poly": packed, **raised})
            for path in blobs.values():
                self.send_file(str(path), PUT)
            for ref in devices:
                self.send({"Device": ref})
            self.send(meta, batch)

    def read(self) -> list[int]:
        return [self.consumed.get(s, 0) for s in self.streams]

    def close(self) -> None:
        for ref_id, (_, dev) in self.devices.items():
            _tensor().close_ref(dev), self.send({"Release": ref_id})
        self.devices.clear()


class Stream:
    """A stream parameter: each `iter()` is a new pass."""

    def __init__(self, inbox: Inbox, param: str, fast: bool = False):
        self.inbox, self.param, self.fast = inbox, param, fast

    def __iter__(self):
        inbox, param = self.inbox, self.param
        inbox.consumed[param], kept = 0, inbox.kept
        if kept is not None and param in kept:
            items = kept[param]
            consumed = inbox.consumed
            c = 0
            if items and type(items[0]) is dict:
                for r in items:
                    c += 1
                    consumed[param] = c
                    yield r.copy()
            else:
                for r in items:
                    c += 1
                    consumed[param] = c
                    yield r
            consumed[param] = c + 1
            return
        n = inbox.passes[param] = inbox.passes.get(param, -1) + 1
        inbox.send({"Pass": {"param": param}})
        want = lambda m: isinstance(m, dict) and m.get("Input", {}).get("param") == param
        seen, size = [], 0
        while True:
            inbox.waiting()
            meta, body = inbox.take(lambda m: want(m) and m["Input"]["pass"] == n)
            if meta is None:
                raise EOFError(f"stream {param!r} closed during pass {n}")
            rows = inbox.columns(body)["value"] if body.schema.names == ["value"] else inbox.rows(body)
            size += body.nbytes
            seen = seen if size <= KEEP else None
            if seen is not None and kept is not None:
                seen += [dict(r) if type(r) is dict else r for r in rows]
            consumed = inbox.consumed
            if self.fast:
                n_rows = len(rows)
                if n_rows <= 4096:
                    yield from rows
                    consumed[param] += n_rows
                else:
                    for off in range(0, n_rows, 4096):
                        chunk = rows[off : off + 4096]
                        yield from chunk
                        consumed[param] += len(chunk)
            else:
                c = consumed[param]
                for r in rows:
                    c += 1
                    consumed[param] = c
                    yield r
            if meta["Input"]["end"]:
                inbox.consumed[param] += 1
                if seen is not None and kept is not None:
                    kept[param] = seen
                return

    async def __aiter__(self):
        for x in self:
            yield x


def _seed(name: str) -> None:
    if name == "numpy":
        npr = sys.modules["numpy"].random
        if "numpy" not in _PENDING:
            _PENDING["numpy"] = _lazy(npr.mtrand, "_rand", [npr, npr.mtrand], 2**32)
            SEEDS.append(_PENDING["numpy"])
        _PENDING["numpy"][0] = _current[0] % 2**32
    elif name == "torch":
        if "torch" not in _PENDING:
            SEEDS.append(_PENDING.setdefault("torch", sys.modules["torch"].manual_seed))
        sys.modules["torch"].manual_seed(_current[0])


class _SeedAtImport(importlib.abc.MetaPathFinder):
    def find_spec(self, name, path, target=None):
        if name not in ("numpy", "torch"):
            return None
        finders = [f for f in sys.meta_path if f is not self and hasattr(f, "find_spec")]
        if (spec := next(filter(None, (f.find_spec(name, path, target) for f in finders)), None)) is not None:
            run = spec.loader.exec_module

            def exec_module(module):
                run(module)
                _seed(name)

            spec.loader.exec_module = exec_module
        return spec


_HOOK = _SeedAtImport()


def _lazy(module, attr: str, modules, mod: int | None = None) -> list:
    """Wraps `module.<attr>` so seeding defers until first draw; returns `[pending_seed]`."""
    pending, old = [None], getattr(module, attr)
    kind = type(old)

    class Lazy(kind):
        def __getattribute__(self, name):
            if pending[0] is not None:
                seed, pending[0] = pending[0], None
                kind.seed(self, seed % mod if mod else seed)
            return super().__getattribute__(name)

    new = Lazy()
    for m in modules:
        for k, f in list(vars(m).items()):
            if getattr(f, "__self__", None) is old:
                setattr(m, k, lambda *a, _k=k, **kw: getattr(new, _k)(*a, **kw))
    setattr(module, attr, new)
    return pending


_RANDOM, _PENDING = _lazy(random, "_inst", [random]), {}
SEEDS = [_current, _RANDOM]


_HOOK_INSTALLED = False


def seed_all(seed: int) -> None:
    global _HOOK_INSTALLED
    if not _HOOK_INSTALLED:
        _HOOK_INSTALLED = True
        if _HOOK not in sys.meta_path:
            sys.meta_path.insert(0, _HOOK)
            for name in ("numpy", "torch"):
                if name in sys.modules:
                    _seed(name)
    for s in SEEDS:
        if type(s) is list:
            s[0] = seed
        else:
            s(seed)


def link_seed(call_key: str, state: bytes) -> int:
    return _native.link_seed(call_key, state)
