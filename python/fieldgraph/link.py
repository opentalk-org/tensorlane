"""Worker messages over one call stream (contracts.md §2.7): the inbox and stream params.

A message is `(meta, batch or None)`; `_native.CallStream` frames it (fg-model `wire.rs`) and a
new blob's bytes go up from Rust (`send_file`). The inbox keeps messages that arrive before they
are asked for, opens `Device` refs as they come, reads blobs by `BlobGet` and sends reply batches
after the blobs (`BlobPut`) and device refs they hold.

Seeds: each call or `Init` from its seed, and after each checkpoint from `link_seed`: `random`
(at its first draw), the legacy `numpy.random` global (seed mod 2³²) and `torch`, each once
imported; a module imported later is seeded at import.
"""

import asyncio
import contextlib
import dataclasses
import functools
import importlib.abc
import json
import random
import sys
import tempfile
import threading
import time
import typing

import blake3
import pyarrow as pa

from fieldgraph import codec, tensor, walker
from fieldgraph.blob import Blob

PUT = 8 << 20
CHUNK = 1024  # values per reply batch
QUICK = 0.025  # a call of several rows running this long sends the rows it finished so far
SLOW = 0.2  # a row of a call running this long gives up the rows after it (`Gives`)
END = {"Mark": "End"}
KEEP = 16 << 20  # a per-row call keeps a stream pass of at most this many Arrow bytes for its later rows
_current = [0]


def meta_json(meta) -> str:
    """A meta in serde_json's form, as the native stream parses it."""
    return json.dumps(meta, separators=(",", ":"), ensure_ascii=False)


def native(stream) -> tuple:
    """`recv`, `send` and `send_file` over a native call stream, with metas as JSON values."""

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
        self.kept: dict | None = None  # a per-row call's passes, each the same rows: param → rows
        self.tmp, self.blob_s = tempfile.gettempdir(), 0.0
        self.waiting = lambda: None  # before a stream waits for input: the yields held go out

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
        rng, began = {"start": start, "end": end}, time.perf_counter()
        self.send({"BlobGet": {"hash": hash, "at": at and list(at), "range": rng}})
        info, _ = self.take(lambda m: isinstance(m, dict) and ("BlobInfo" in m or "Failed" in m))
        if "Failed" in info:
            raise OSError(f"blob {hash}: {info['Failed']}")
        data = []
        while (got := self.take(lambda m: m in ("Batch", END)))[0] == "Batch":
            data += got[1].column(0).to_pylist()
        self.blob_s += time.perf_counter() - began  # `Stats.blob_s`: the call's waits on blob reads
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
        order, plus one once its end was read: where a link ends when the node sends input ahead
        (N-chain R6)."""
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
        inbox.consumed[param] = 0
        kept = inbox.kept
        if kept is not None and param in kept:  # a per-row call's later pass: the rows it read
            for r in kept[param]:
                inbox.consumed[param] += 1
                yield dict(r) if type(r) is dict else r
            inbox.consumed[param] += 1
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
            rows = inbox.rows(body)
            rows = [r["value"] for r in rows] if body.schema.names == ["value"] else rows
            size += body.nbytes
            seen = seen if size <= KEEP else None
            if seen is not None and kept is not None:
                seen += [dict(r) if type(r) is dict else r for r in rows]
            for r in rows:
                inbox.consumed[param] += 1
                yield r
            if meta["Input"]["end"]:
                inbox.consumed[param] += 1  # the end, read: the link open now holds it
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
    """`module.<attr>`, a global generator whose bound methods are functions of `modules`, made
    one seeded at its first use after `seed_all` (seeding costs more than a small row): the same
    draws as seeded at once, from the seed modulo `mod`. Returns its pending seed, `[seed or None]`."""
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
SEEDS = [_current, _RANDOM]  # what a seed sets: lists' item 0 (pending seeds); others are called


def seed_all(seed: int) -> None:
    if _HOOK not in sys.meta_path:  # once: numpy or torch imported later are seeded at import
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
    """The seed after a checkpoint: derive(fg-link, [call key, state digest]), the state digest
    being the first 16 bytes of the checkpoint blob's hash. A restart after it gets this seed."""
    return walker.seed(walker.derive(b"fg-link", bytes.fromhex(call_key), blake3.blake3(state).digest()[:16]))


_RUNNING: dict = {}  # per op and kind of call: a semaphore of its `concurrency`


@contextlib.asynccontextmanager
async def turn(entry: str, concurrency: int, gated: bool, give=None):
    """A call of op `entry` runs while fewer than `concurrency` of its calls run in this process:
    the node keeps one more open per slot (K2), so the next is here when one ends. Calls reading a
    stream are not gated: a `by=` call's buckets wait on each other's input. A call whose turn has
    not come within `SLOW` (a row before it runs long, perhaps hangs) `give`s up its rows, which
    the node calls elsewhere. Yields whether the call runs."""
    wait = SLOW if give else None
    if not gated:
        yield True
        return
    if threading.current_thread() is threading.main_thread():  # async calls share the loop
        gate = _RUNNING.setdefault((entry, "async"), asyncio.Semaphore(concurrency))
        try:
            await asyncio.wait_for(gate.acquire(), wait)
        except TimeoutError:
            give()
            yield False
            return
    else:
        gate = _RUNNING.setdefault((entry, "sync"), threading.Semaphore(concurrency))
        if not gate.acquire(timeout=wait):
            give()
            yield False
            return
    try:
        yield True
    finally:
        gate.release()


def every(stop: threading.Event, tick) -> None:
    """Calls `tick` every `QUICK` on a daemon thread until `stop` is set or `tick` returns true."""
    threading.Thread(
        target=lambda: any(tick() for _ in iter(lambda: stop.wait(QUICK), True)), daemon=True
    ).start()


class Finished:
    """A function's values over the rows of its call, sent in order as `Batch`es: at the end and,
    while `watch`ed, every `QUICK` the rows finished so far, so the node commits them while a row
    still runs. One lock orders the replies."""

    def __init__(self, inbox: Inbox, returns):
        self.inbox, self.returns, self.values, self.errors = inbox, returns, [], []
        self.sent, self.lock, self.stop = 0, threading.Lock(), threading.Event()

    def watch(self, on: bool) -> None:
        if on:
            every(self.stop, lambda: len(self.values) > self.sent and self.send())

    def add(self, value, error) -> None:  # no lock: `send` takes the rows whose value is in
        self.errors.append(error), self.values.append(value)

    def send(self) -> None:
        with self.lock:
            end = len(self.values)
            if self.sent < max(end, 1):
                self.reply(self.values[self.sent :], self.errors[self.sent :])
            self.sent = max(end, 1)

    def reply(self, values: list, errors: list) -> None:
        """Sends `values` (and their errors) as `Batch`es of `CHUNK`; none sends one empty batch."""
        for i in range(0, max(len(values), 1), CHUNK):
            out = {"value": values[i : i + CHUNK]}
            failed = errors[i : i + CHUNK]
            out |= {"__fg_error": failed} if any(failed) else {}
            self.inbox.reply("Batch", out, declared={"value": self.returns})


class Gives:
    """A call's rows (parents) still its own: the loop `take`s each before running it; while
    `watch`ed, a row running past `SLOW` gives up the unstarted rows after it (`Gave`)."""

    def __init__(self, inbox: Inbox, n: int):
        self.inbox, self.n, self.at = inbox, n, (-1, 0.0)
        self.lock, self.stop = threading.Lock(), threading.Event()

    def take(self, i: int) -> bool:
        self.at = (i, time.monotonic())  # one assignment: the watcher reads both or neither
        return i < self.n

    def watch(self) -> None:
        def give() -> bool:
            with self.lock:
                at, since = self.at
                if slow := 0 <= at < self.n - 1 and time.monotonic() - since > SLOW:
                    self.n = at + 1
                    self.inbox.send({"Gave": self.n})
                return slow

        every(self.stop, give)


HELD_S, YIELD_BYTES = 0.05, 4 << 20  # a batch of yields: held at most HELD_S; a yield counts >= 64 B


class Yields:
    """A generator's yields over the rows (parents) of its call, sent in batches of consecutive
    records of one type, each tagged with its parent (`__fg_row`) when a batch holds several:
    flushed before each checkpoint, before a stream waits for input, at the next yield once the
    first was held `HELD_S` and, while `watch`ed, every `QUICK`."""

    def __init__(self, inbox: Inbox, resume, call_key: str):
        self.inbox, self.row, self.resume, self.call_key = inbox, 0, resume, call_key
        self.kind, self.items, self.rows, self.since, self.bytes = None, [], [], 0.0, 0
        self.lock, self.stop = threading.RLock(), threading.Event()

    def watch(self) -> None:
        every(self.stop, self.flush)

    def __call__(self, v) -> None:
        with self.lock:
            if self.resume is not None and isinstance(v, self.resume):  # state only, never a row
                self.flush()
                return checkpoint(self.inbox, self.row, v, self.call_key)
            held = time.monotonic() - self.since > HELD_S
            if self.items and (type(v) is not self.kind or self.bytes >= YIELD_BYTES or held):
                self.flush()
            self.since, self.kind = (self.since if self.items else time.monotonic()), type(v)
            self.items.append(v), self.rows.append(self.row)
            vs = v.values() if isinstance(v, dict) else getattr(v, "__dict__", {0: v}).values()
            big = [getattr(x, "nbytes", 0) or sys.getsizeof(x) for x in vs if not isinstance(x, (int, float))]
            self.bytes += max(64, sum(big))  # roughly: shallow, and a tensor by its nbytes

    def flush(self) -> None:
        with self.lock:
            if not self.items:
                return
            records = self.kind is dict or hasattr(self.items[0], "__dataclass_fields__")
            columns = codec.columns(self.items) if records else {"value": self.items}
            columns |= {"__fg_row": self.rows} if self.rows[0] != self.rows[-1] else {}
            tag = {b"fg.type": codec.type_tag(self.kind).encode()}
            hints = typing.get_type_hints(self.kind) if dataclasses.is_dataclass(self.kind) else {}
            declared = {n: codec.declared(h, n) for n, h in hints.items()}  # a record's fields as typed
            meta = {"Yield": {"row": self.rows[0], "read": self.inbox.read()}}
            self.inbox.reply(meta, columns, tag, declared)
            self.items, self.rows, self.bytes = [], [], 0


def checkpoint(inbox: Inbox, row: int, state, call_key: str) -> None:
    data = state_bytes(state)
    batch = pa.record_batch({"state": pa.array([data], pa.large_binary())})
    inbox.send({"Checkpoint": {"row": row, "read": inbox.read()}}, batch)
    seed_all(link_seed(call_key, data))
