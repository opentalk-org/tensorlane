"""Worker call gating (`turn`) and reply batching (`Finished`, `Gives`, `Yields`, `checkpoint`)."""

import asyncio
import contextlib
import dataclasses
import sys
import threading
import time
import typing

import pyarrow as pa

from fieldgraph import codec
from fieldgraph.link import CHUNK, PUT, QUICK, SLOW, Inbox, link_seed, seed_all, state_bytes

_RUNNING: dict = {}
HELD_S, YIELD_BYTES = 0.05, 4 << 20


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

    def __init__(self, inbox: Inbox, resume, call_key: str):
        self.inbox, self.row, self.resume, self.call_key = inbox, 0, resume, call_key
        self.kind, self.items, self.rows, self.since, self.bytes = None, [], [], 0.0, 0
        self.lock, self.stop, self._watched = threading.RLock(), threading.Event(), False

    def watch(self) -> None:
        self._watched = True
        every(self.stop, self.flush)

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
            records = self.kind is dict or hasattr(self.items[0], "__dataclass_fields__")
            columns = codec.columns(self.items) if records else {"value": self.items}
            if self.rows[0] != self.rows[-1]:
                columns["__fg_row"] = self.rows
            tag = {b"fg.type": codec.type_tag(self.kind).encode()}
            hints = typing.get_type_hints(self.kind) if dataclasses.is_dataclass(self.kind) else {}
            declared = {n: codec.declared(h, n) for n, h in hints.items()}
            meta = {"Yield": {"row": self.rows[0], "read": self.inbox.read()}}
            self.inbox.reply(meta, columns, tag, declared)
            self.items, self.rows, self.bytes = [], [], 0


def checkpoint(inbox: Inbox, row: int, state, call_key: str) -> None:
    blobs: dict = {}
    data = state_bytes(state, blobs)
    for path in blobs.values():
        inbox.send_file(str(path), PUT)
    batch = pa.record_batch({"state": pa.array([data], pa.large_binary())})
    inbox.send({"Checkpoint": {"row": row, "read": inbox.read()}}, batch)
    seed_all(link_seed(call_key, data))
