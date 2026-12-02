"""A worker call's turn and what it sends back: its finished rows, the rows it gives up, its
yields and its checkpoints (contracts.md §2.7)."""

import asyncio
import contextlib
import dataclasses
import sys
import threading
import time
import typing

import pyarrow as pa

from fieldgraph import codec
from fieldgraph.link import CHUNK, QUICK, SLOW, Inbox, link_seed, seed_all, state_bytes

_RUNNING: dict = {}  # per op and kind of call: a semaphore of its `concurrency`


@contextlib.asynccontextmanager
async def turn(call: dict, o, inbox: Inbox):
    """A call of op `o` runs while fewer than `o.concurrency` of its calls run in this process: the
    node keeps one more open per slot (K2), so the next is here when one ends. Calls reading a stream
    are not gated (a `by=` call's buckets wait on each other's input). A call of rows whose turn has
    not come within `SLOW` (a row before it runs long, or hangs) gives them up (`Gave`): the node
    calls them elsewhere. Yields whether the call runs."""
    streams, sync = call.get("streams", o.streams), threading.current_thread() is not threading.main_thread()
    if streams:
        yield True
        return
    kind = (threading.Semaphore, "sync") if sync else (asyncio.Semaphore, "async")  # async calls share a loop
    gate, wait = _RUNNING.setdefault((call["entry"], kind[1]), kind[0](o.concurrency)), None
    if not (call.get("batch") or o.yields):  # its rows are cells, which the node can call elsewhere
        wait = SLOW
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

    def reply(self, values: list, errors: list | None = None) -> None:
        """Sends `values` (and their errors) as `Batch`es of `CHUNK`; none sends one empty batch."""
        for i in range(0, max(len(values), 1), CHUNK):
            out = {"value": values[i : i + CHUNK]}
            failed = errors[i : i + CHUNK] if errors else None
            out |= {"__fg_error": failed} if failed and any(failed) else {}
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
