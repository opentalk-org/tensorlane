"""Worker call gating (`turn`) and reply batching (`Finished`, `Gives`, `Yields`, `checkpoint`)."""

import asyncio
import base64
import contextlib
import dataclasses
import functools
import hashlib
import importlib
import importlib.util
import inspect
import itertools
import pathlib
import pickle
import sys
import threading
import time
import typing
import urllib.parse
from collections import abc

from fieldgraph import blob
from fieldgraph.link import CHUNK, PUT, QUICK, SLOW, Inbox, link_seed, seed_all, state_bytes


def _codec():
    from fieldgraph import codec

    return codec


_RUNNING: dict = {}
HELD_S, YIELD_BYTES = 0.05, 4 << 20
_STREAMS = {abc.Iterable, abc.Iterator, abc.AsyncIterable, abc.AsyncIterator}


@dataclasses.dataclass
class LoadedOp:
    """Minimal op metadata needed by the worker runtime to invoke an entry point."""

    fn: typing.Any
    name: str
    is_class: bool
    yields: bool
    streams: tuple[str, ...]
    retries: int
    concurrency: int
    resume: str | None
    init: dict | None = None
    has_ret: bool = True

    @functools.cached_property
    def returns(self):
        try:
            hint = None if self.is_class or self.yields else typing.get_type_hints(self.fn).get("return")
        except Exception:  # noqa: BLE001 (an unresolvable annotation declares nothing)
            return None
        return _codec().declared(hint)


def _load_py_file(path: str):
    """Loads a Python file by path into `sys.modules` under a deterministic module name."""
    p = pathlib.Path(path)
    if not p.is_file():
        if not p.is_absolute():
            for root in sys.path:
                if root:
                    cand = pathlib.Path(root) / p
                    if cand.is_file():
                        p = cand
                        break
        else:
            # Remote worker receiving a client absolute path: match relative suffix inside bundle roots on sys.path.
            parts = p.parts
            for i in range(1, len(parts)):
                rel = pathlib.Path(*parts[i:])
                for root in sys.path:
                    if root:
                        cand = pathlib.Path(root) / rel
                        if cand.is_file():
                            p = cand
                            break
                if p.is_file():
                    break
    abs_path = str(p.resolve())
    digest = hashlib.blake2b(abs_path.encode(), digest_size=8).hexdigest()
    mod_name = f"_fg_lane_{pathlib.Path(abs_path).stem}_{digest}"
    if mod_name in sys.modules:
        return sys.modules[mod_name]
    spec = importlib.util.spec_from_file_location(mod_name, abs_path)
    if spec is None or spec.loader is None:
        raise ModuleNotFoundError(f"cannot load Python file {abs_path!r}")
    mod = importlib.util.module_from_spec(spec)
    sys.modules[mod_name] = mod
    try:
        spec.loader.exec_module(mod)
    except Exception:
        sys.modules.pop(mod_name, None)
        raise
    return mod


def _project(value=None, field: str | None = None):
    """Project a named field out of a dict/TypedDict/dataclass/NamedTuple for `.tlane` unpack."""
    if isinstance(field, dict) and isinstance(value, str):
        value, field = field, value
    if isinstance(field, dict) and "value" in field:
        field = field["value"]
    if field is None:
        return value
    if isinstance(value, dict):
        return value[field]
    return getattr(value, field)


@functools.cache
def load_op(entry: str) -> LoadedOp:
    """Loads `module:qualname?resume=...&retries=...&concurrency=...` for the worker."""
    entry, _, query = entry.partition("?")
    options = dict(urllib.parse.parse_qsl(query))
    pickled = options.pop("pickle", None)
    retries = int(options.get("retries", 3))
    concurrency = int(options.get("concurrency", 1))
    resume = options.get("resume")
    module, qualname = entry.rsplit(":", 1)
    module = blob.MAIN if module == "__main__" else module
    try:
        is_file = module.endswith(".py") or "/" in module or "\\" in module
        mod = _load_py_file(module) if is_file else importlib.import_module(module)
        fn = functools.reduce(getattr, qualname.split("."), mod)
    except (AttributeError, ModuleNotFoundError, FileNotFoundError):
        if pickled is None:
            raise
        fn = pickle.loads(base64.urlsafe_b64decode(pickled))
    is_class = isinstance(fn, type)
    target = fn.__call__ if is_class else fn
    params = list(inspect.signature(target).parameters.values())[is_class:]
    hints: dict = {}
    with contextlib.suppress(Exception):
        hints = typing.get_type_hints(target)
    is_stream = lambda a: (typing.get_origin(a) or a) in _STREAMS
    streams = tuple(p.name for p in params if is_stream(hints.get(p.name, p.annotation)))
    yields = inspect.isgeneratorfunction(target) or inspect.isasyncgenfunction(target)
    has_ret = False
    if yields and inspect.isgeneratorfunction(target):
        import dis

        ins = list(dis.get_instructions(target))
        has_ret = any(
            (i.opname == "RETURN_CONST" and i.argval is not None)
            or (
                i.opname == "RETURN_VALUE"
                and (idx == 0 or ins[idx - 1].opname != "LOAD_CONST" or ins[idx - 1].argval is not None)
            )
            for idx, i in enumerate(ins)
        )
    name = getattr(fn, "__qualname__", qualname)
    return LoadedOp(fn, name, is_class, yields, streams, retries, concurrency, resume, has_ret=has_ret)


@contextlib.asynccontextmanager
async def turn(call: dict, o, inbox: Inbox):
    """Gates concurrency per op; row calls waiting past `SLOW` give up (`Gave: 0`)."""
    sync = threading.current_thread() is not threading.main_thread()
    if call.get("streams", o.streams):
        yield True
        return
    kind = (threading.Semaphore, "sync") if sync else (asyncio.Semaphore, "async")
    gate = _RUNNING.setdefault((call["entry"], kind[1]), kind[0](o.concurrency))
    wait = None if call.get("batch") or o.yields else SLOW
    try:
        runs = gate.acquire(timeout=wait) if sync else await asyncio.wait_for(gate.acquire(), wait)
    except TimeoutError:
        runs = False
    if not runs:
        inbox.send({"Gave": 0})
        yield False
        return
    try:
        yield True
    finally:
        gate.release()


def every(stop: threading.Event, tick) -> None:
    fn = lambda: any(tick() for _ in iter(lambda: stop.wait(QUICK), True))
    threading.Thread(target=fn, daemon=True).start()


class Finished:
    """Row results sent as `Batch`es in order, flushed periodically while `watch`ed."""

    def __init__(self, inbox: Inbox, returns):
        self.inbox, self.returns, self.values, self.errors = inbox, returns, [], []
        self.sent, self.lock, self.stop = 0, threading.Lock(), threading.Event()

    def watch(self, on: bool) -> None:
        if on:
            every(self.stop, lambda: len(self.values) > self.sent and self.send())

    def add(self, value, error) -> None:
        self.errors.append(error), self.values.append(value)

    def send(self) -> None:
        with self.lock:
            end = max(len(self.values), 1)
            if self.sent < end:
                self.reply(self.values[self.sent :], self.errors[self.sent :])
            self.sent = end

    def reply(self, values: list, errors: list | None = None) -> None:
        for i in range(0, max(len(values), 1), CHUNK):
            out = {"value": values[i : i + CHUNK]}
            failed = errors[i : i + CHUNK] if errors else None
            if failed and any(failed):
                out["__fg_error"] = failed
            self.inbox.reply("Batch", out, declared={"value": self.returns})


class Gives:
    """Tracks owned rows; while `watch`ed, a row past `SLOW` yields remaining rows (`Gave`)."""

    def __init__(self, inbox: Inbox, n: int):
        self.inbox, self.n, self.at = inbox, n, (-1, 0.0)
        self.lock, self.stop = threading.Lock(), threading.Event()

    def take(self, i: int) -> bool:
        self.at = (i, time.monotonic())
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


class Yields:
    """Batches consecutive same-type yields, flushing on type change, size, age, or checkpoint."""

    def __init__(self, inbox: Inbox, resume, call_key: str, has_ret: bool = True, single: bool = False):
        self.inbox, self.row, self.first_row, self.resume, self.call_key = inbox, 0, 0, resume, call_key
        self.kind, self.items, self.rows, self.since, self.bytes = None, [], [], 0.0, 0
        self.lock, self.stop, self._watched, self.has_ret, self.single = (
            threading.RLock(),
            threading.Event(),
            False,
            has_ret,
            single,
        )

    def watch(self) -> None:
        self._watched = True
        every(self.stop, self.flush)

    def put_gen(self, gen):
        if self._watched or self.resume is not None:
            while True:
                try:
                    self(next(gen))
                except StopIteration as stop:
                    return stop.value
        if self.single and not self.has_ret and not self.items:
            try:
                first = next(gen)
            except StopIteration:
                return None
            sz = 64
            if type(first) is dict:
                for x in first.values():
                    tx = type(x)
                    if tx is bytes or tx is str:
                        sz += len(x)
                    elif tx is not int and tx is not float and x is not None:
                        sz += getattr(x, "nbytes", 0) or sys.getsizeof(x)
            batch = max(1, min(16384, YIELD_BYTES // max(sz, 64)))
            chunk = [first]
            if batch > 1:
                chunk.extend(itertools.islice(gen, batch - 1))
            while True:
                n_chunk = len(chunk)
                types = set(map(type, chunk))
                if len(types) == 1:
                    self.items, self.rows, self.kind, self.first_row = chunk, [], next(iter(types)), self.row
                    self.flush()
                else:
                    for v in chunk:
                        self._put(v)
                    self.flush()
                if n_chunk < batch:
                    return None
                chunk = list(itertools.islice(gen, batch))
                if not chunk:
                    return None
        items, rows, row, avg, cur_bytes = self.items, self.rows, self.row, 64, self.bytes
        same_row = not rows and (not items or self.first_row == row)
        if not same_row and not rows and items:
            rows.extend([self.first_row] * len(items))
        while True:
            try:
                v = next(gen)
            except StopIteration as stop:
                self.bytes = cur_bytes
                return stop.value
            t, n = type(v), len(items)
            if n and (
                t is not self.kind
                or cur_bytes >= YIELD_BYTES
                or (not (n & 255) and time.monotonic() - self.since > HELD_S)
            ):
                self.bytes = cur_bytes
                self.flush()
                items, rows, n, cur_bytes, same_row = self.items, self.rows, 0, 0, True
            if not n:
                self.since, self.kind, self.first_row, cur_bytes, same_row = time.monotonic(), t, row, 0, True
            items.append(v)
            if not same_row:
                rows.append(row)
            if t is dict:
                if n & 15 == 0:
                    sz = 64
                    for x in v.values():
                        tx = type(x)
                        if tx is bytes or tx is str:
                            sz += len(x)
                        elif tx is not int and tx is not float and x is not None:
                            sz += getattr(x, "nbytes", 0) or sys.getsizeof(x)
                    avg = sz
                cur_bytes += avg
            else:
                cur_bytes += 64

    def __call__(self, v) -> None:
        if self._watched:
            with self.lock:
                return self._put(v)
        self._put(v)

    def _put(self, v) -> None:
        if self.resume is not None and isinstance(v, self.resume):
            self.flush()
            return checkpoint(self.inbox, self.row, v, self.call_key)
        t, n = type(v), len(self.items)
        stale = (n <= 4 or not (n & 255)) and time.monotonic() - self.since > HELD_S
        if n and (t is not self.kind or self.bytes >= YIELD_BYTES or stale):
            self.flush()
            n = 0
        if not n:
            self.since, self.kind = time.monotonic(), t
        self.items.append(v), self.rows.append(self.row)
        if t is dict:
            sz = 64
            for x in v.values():
                tx = type(x)
                if tx is bytes or tx is str:
                    sz += len(x)
                elif tx is not int and tx is not float and x is not None:
                    sz += getattr(x, "nbytes", 0) or sys.getsizeof(x)
            self.bytes += sz
        else:
            vs = getattr(v, "__dict__", {0: v}).values()
            self.bytes += max(
                64,
                sum(
                    getattr(x, "nbytes", 0) or sys.getsizeof(x) for x in vs if not isinstance(x, (int, float))
                ),
            )

    def flush(self) -> None:
        with self.lock:
            if not self.items:
                return
            meta = {
                "Yield": {"row": self.rows[0] if self.rows else self.first_row, "read": self.inbox.read()}
            }
            if self.kind is dict and (not self.rows or self.rows[0] == self.rows[-1]):
                from fieldgraph import _native

                if (fast := _native.encode_dicts(self.items, "builtins:dict")) is not None:
                    self.inbox.send(meta, fast)
                    self.items.clear()
                    self.rows.clear()
                    self.bytes = 0
                    return
            records = self.kind is dict or hasattr(self.items[0], "__dataclass_fields__")
            c = _codec()
            columns = c.columns(self.items) if records else {"value": self.items}
            if self.rows and self.rows[0] != self.rows[-1]:
                columns["__fg_row"] = self.rows
            tag = {b"fg.type": c.type_tag(self.kind).encode()}
            hints = typing.get_type_hints(self.kind) if dataclasses.is_dataclass(self.kind) else {}
            declared = {n: c.declared(h, n) for n, h in hints.items()}
            self.inbox.reply(meta, columns, tag, declared)
            self.items.clear()
            self.rows.clear()
            self.bytes = 0


def checkpoint(inbox: Inbox, row: int, state, call_key: str) -> None:
    blobs: dict = {}
    data = state_bytes(state, blobs)
    for path in blobs.values():
        inbox.send_file(str(path), PUT)
    import pyarrow as pa

    batch = pa.record_batch({"state": pa.array([data], pa.large_binary())})
    inbox.send({"Checkpoint": {"row": row, "read": inbox.read()}}, batch)
    seed_all(link_seed(call_key, data))
