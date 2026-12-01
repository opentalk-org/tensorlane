"""The Python worker: `python -m fieldgraph.worker`.

It speaks the language-neutral Link messages of crates/fg-model `wire.rs` (contracts.md §2.7,
framed by the native `CallStream`); the native Link carries them.

One call stream each: optional `Init`s (an instance for later calls: a class op or an actor),
then a `Call` or `ActorCall`s. The reply, ending with `Stats` and `Mark::End`, or one `Error`:
- a function, or a `Batch` call over lists: `Batch` of a `value` column (≤1,024 rows each); a
  function's call over several rows seeds each row (`__fg_seed`) and runs it alone: a row that
  raises gets a null value and its `Error` fields as JSON in an `__fg_error` column; once a row
  runs past 25 ms, the rows finished before it go ahead in a `Batch` of their own;
- a non-generator with stream parameters: `Return{row}` per argument row;
- a generator: `Yield{row, read}` batches of consecutive records of one type (schema metadata `fg.type`,
  K13), and after a yield of the `resume=` type `Checkpoint{row, read}` with its codec bytes
  (`read`: rows consumed in each stream's current pass, `Call.streams` order); then
  `Return{row}` when it returns a value;
- an actor call: `Return{row: 0}` with its reply, `Checkpoint` for a `resume=`-type reply, `Stats`.
A stream parameter's `iter()` sends `Pass{param}` and reads `Input{param, pass, end}`. Blob
arguments read by `BlobGet` (`BlobInfo`, then `Batch [data]`* and `Mark::End`); a new path in a
reply goes up first as `BlobPut{hash: null, len}` and `Batch [data]`*. CUDA tensors cross as
`Device` refs, released with `Release(id)`. A call's `tempfile` files go in its `TMPDIR` (a context
variable; the process environment never changes per call).

Seeds: `fieldgraph.link`. Calls write capture marks (`\\x1ffg <call key> start|end`) to
fds 1 and 2 so the node can attribute captured output.
"""

import asyncio
import contextlib
import contextvars
import dataclasses
import functools
import importlib
import importlib.abc
import inspect
import json
import os
import sys
import tempfile
import threading
import time
import traceback
import types
import typing

import pyarrow as pa

from fieldgraph import bind, blob, codec, tensor
from fieldgraph.bind import Op
from fieldgraph.link import (
    CHUNK,
    END,
    Finished,
    Inbox,
    Stream,
    link_seed,
    native,
    seed_all,
    state_bytes,
    state_value,
)

HELD_S = 0.05  # the longest a yield waits for more of its batch
_TMPDIR: contextvars.ContextVar[str | None] = contextvars.ContextVar("fg_tmpdir", default=None)
_gettempdir = tempfile.gettempdir


def _call_tempdir() -> str:
    """The running call's TMPDIR (`tempfile` names files under it), else the process's."""
    return _TMPDIR.get() or _gettempdir()


tempfile.gettempdir = _call_tempdir
tempfile.gettempdirb = lambda: os.fsencode(_call_tempdir())
_instances: dict[str, object] = {}


def _error(e: BaseException) -> dict:
    t = type(e)
    type_name = t.__qualname__ if t.__module__ == "builtins" else f"{t.__module__}.{t.__qualname__}"
    try:
        message = str(e)
    except Exception:  # noqa: BLE001 (any user __str__)
        message = f"<{type_name}: str() failed; args {e.args!r}>"
    tb = "".join(traceback.format_exception(e))
    return {"Error": {"type_name": type_name, "message": message, "traceback": tb}}


def remote_error(type_name: str, message: str, traceback: str) -> BaseException:
    """The exception a worker raised, rebuilt from its message when its type takes one, else a
    RuntimeError with the recorded text."""
    module, _, qualname = type_name.rpartition(".")
    try:
        cls = functools.reduce(getattr, qualname.split("."), importlib.import_module(module or "builtins"))
        err = cls(message)
    except Exception:  # noqa: BLE001 (the type may not take a message)
        err = None
    return err if isinstance(err, BaseException) else RuntimeError(f"{type_name}: {message}\n{traceback}")


def _resume_type(o: Op):
    if o.resume is None:
        return None
    hint = typing.get_type_hints(o.fn.__init__ if o.is_class else o.fn)[o.resume]
    union = typing.get_origin(hint) in (typing.Union, types.UnionType)  # `T | None`: the state is a T
    args = typing.get_args(hint) if union else (hint,)
    return tuple(typing.get_origin(a) or a for a in args if a is not type(None))


class _Yields:
    """A generator's yields for one argument row, sent in batches of consecutive records of one
    type, flushed before each checkpoint, before a stream waits for input, and at the next yield
    once the first was held `HELD_S` (a slow source's rows reach live readers one yield late)."""

    def __init__(self, inbox: Inbox, row: int, resume, call_key: str):
        self.inbox, self.row, self.resume, self.call_key, self.kind, self.items = (
            inbox,
            row,
            resume,
            call_key,
            None,
            [],
        )
        self.since = 0.0

    def __call__(self, v) -> None:
        held = time.monotonic() - self.since > HELD_S
        if self.items and (type(v) is not self.kind or len(self.items) >= CHUNK or held):
            self.flush()
        self.since = self.since if self.items else time.monotonic()
        self.kind = type(v)
        self.items.append(v)
        if self.resume is not None and isinstance(v, self.resume):
            self.flush()
            checkpoint(self.inbox, self.row, v, self.call_key)

    def flush(self) -> None:
        if self.items:
            records = self.kind is dict or hasattr(self.items[0], "__dataclass_fields__")
            columns = codec.columns(self.items) if records else {"value": self.items}
            tag = {b"fg.type": codec.type_tag(self.kind).encode()}
            hints = typing.get_type_hints(self.kind) if dataclasses.is_dataclass(self.kind) else {}
            declared = {n: codec.declared(h, n) for n, h in hints.items()}  # a record's fields as typed
            self.inbox.reply({"Yield": {"row": self.row, "read": self.inbox.read()}}, columns, tag, declared)
            self.items = []


def checkpoint(inbox: Inbox, row: int, state, call_key: str) -> None:
    data = state_bytes(state)
    inbox.send(
        {"Checkpoint": {"row": row, "read": inbox.read()}},
        pa.record_batch({"state": pa.array([data], pa.large_binary())}),
    )
    seed_all(link_seed(call_key, data))


async def _invoke(fn, kwargs: dict, emit):
    """Calls `fn`; each yield goes to `emit`. Returns its (or the generator's) return value."""
    out = fn(**kwargs)
    if inspect.isawaitable(out):
        out = await out
    if emit is None:  # a batch call: its value, whatever it is
        return out
    if inspect.isasyncgen(out):
        async for x in out:
            emit(x)
        return None
    if inspect.isgenerator(out):
        while True:
            try:
                emit(next(out))
            except StopIteration as stop:
                return stop.value
    return out


def _construct(o: Op, init: dict, seed: int):
    seed_all(seed)
    if (state := init.pop("__fg_resume", None)) is not None:
        init[o.resume] = state_value(state)
    return o.fn(**init)


def _instance(inbox: Inbox, call: dict, o: Op):
    key = call.get("instance") or call["op_key"]
    if key not in _instances:
        _instances[key] = _construct(o, dict(o.init or {}), call["seed"])
    inst = _instances[key]
    return getattr(inst, call["method"]) if call.get("method") else inst


async def _call(inbox: Inbox, call: dict, args) -> None:
    o = bind.load(call["entry"])
    fn = _instance(inbox, call, o) if o.is_class else o.fn
    seed_all(call["seed"])
    columns, resume = inbox.columns(args), _resume_type(o)
    states, seeds, _ = (columns.pop(k, None) for k in ("__fg_resume", "__fg_seed", "__fg_rank"))
    inbox.streams = list(call.get("streams", o.streams))
    streams = {s: Stream(inbox, s) for s in inbox.streams}
    finished = Finished(inbox, o.returns)
    if call.get("batch"):  # one call over the columns, seeded from the first row; constants once
        named = args.schema if args is not None else ()
        once = {f.name for f in named if b"fg.constant" in (f.metadata or {})}
        kwargs = {k: v[0] if k in once else v for k, v in columns.items() if v}
        if states:
            kwargs[o.resume] = [None if x is None else state_value(x) for x in states]
        n = len(next(iter(columns.values()), [None]))
        finished.values = _batch_values(o, await _invoke(fn, kwargs, None), n)
    else:
        rows = [dict(zip(columns, row, strict=True)) for row in zip(*columns.values(), strict=True)] or [{}]
        for r, state in zip(rows, states or (), strict=False):
            if state is not None:
                r[o.resume] = state_value(state)
        finished.watch(len(rows) > 1 and not (o.yields or streams))
        for i, r in enumerate(rows):
            if seeds:  # a call of several rows seeds each as a call of its own
                seed_all(seeds[i])
            yields = _Yields(inbox, i, resume, call["call_key"])
            inbox.waiting = yields.flush  # a live input may not come for long: never hold yields
            if o.yields or streams:
                value = await _invoke(fn, {**r, **streams}, yields)
                yields.flush()
                if value is not None or not o.yields:
                    inbox.reply({"Return": {"row": i}}, {"value": [value]})
                continue
            finished.started = time.perf_counter()
            try:  # a row that raises fails alone; an out-of-memory fails the call, which halves
                value, error = await _invoke(fn, r, yields), None
            except Exception as e:  # the node retries the row alone
                if len(rows) == 1 or isinstance(e, MemoryError):
                    finished.stop.set()
                    raise
                value, error = None, json.dumps(_error(e)["Error"])
            finished.add(value, error)
    if not (o.yields or streams):
        finished.stop.set()
        finished.send()


def _batch_values(o: Op, values, rows: int):
    """A batch op's reply: one value per row of its call."""
    if inspect.isgenerator(values) or inspect.isasyncgen(values) or not hasattr(values, "__len__"):
        what = (
            "a generator"
            if inspect.isgenerator(values) or inspect.isasyncgen(values)
            else type(values).__qualname__
        )
        raise TypeError(
            f"batch op {o.name} returned {what} for {rows} rows; it returns a list of one value per row"
        )
    if len(values) != rows:
        raise ValueError(
            f"batch op {o.name} returned {len(values)} values for {rows} rows; it returns one per row"
        )
    return values


async def _actor(inbox: Inbox, o: Op, inst, meta, body, call_key: str) -> None:
    """Serves `ActorCall`s in order until the client ends the stream."""
    resume = _resume_type(o)
    while meta is not None and meta != END:
        start = time.perf_counter()
        try:
            kwargs = (inbox.rows(body) or [{}])[0]
            with _marked(call_key):
                value = await _invoke(getattr(inst, meta["ActorCall"]["method"]), kwargs, None)
            inbox.reply({"Return": {"row": 0}}, {"value": [value]})
            if resume is not None and isinstance(value, resume):
                checkpoint(inbox, 0, value, call_key)
        except Exception as e:  # noqa: BLE001 (a failed call answers with its error)
            inbox.send(_error(e))
        else:  # each call's reply ends with Stats, so a checkpoint after it is seen at once
            inbox.send({"Stats": {"worker_s": time.perf_counter() - start, "gpu_seconds": 0.0}})
        meta, body = inbox.take()


def _mark(call_key: str, event: str) -> None:
    sys.stdout.flush(), sys.stderr.flush()
    for fd in (1, 2):
        os.write(fd, f"\x1ffg {call_key} {event}\n".encode())


@contextlib.contextmanager
def _marked(call_key: str):
    """Brackets the output written meanwhile as `call_key`'s (`fg.logs`)."""
    _mark(call_key, "start")
    try:
        yield
    finally:
        _mark(call_key, "end")


async def _serve(inbox: Inbox) -> None:
    meta, body = inbox.take()
    inst = None
    while isinstance(meta, dict) and "Init" in meta:
        init = meta["Init"]
        o = bind.load(init["entry"])
        args = (inbox.rows(body) or [dict(o.init or {})])[0]
        with _marked(init["instance"]):  # its output is the op's, as a call's is
            inst = _instances[init["instance"]] = _construct(o, args, init["seed"])
        meta, body = inbox.take()
    if isinstance(meta, dict) and "ActorCall" in meta:
        if inst is None:
            raise RuntimeError("an actor stream starts with Init")
        return await _actor(inbox, o, inst, meta, body, init["instance"])
    if not (isinstance(meta, dict) and "Call" in meta):
        return
    call = meta["Call"]
    if call.get("tmpdir"):
        _TMPDIR.set(call["tmpdir"])  # this call's context only: calls run concurrently
        inbox.tmp = call["tmpdir"]
    start, gpu = time.perf_counter(), tensor.gpu_clock()
    with _marked(call["call_key"]):
        await _call(inbox, call, body)
    inbox.close()  # device refs are released before Stats, which comes last
    inbox.send({"Stats": {"worker_s": time.perf_counter() - start, "gpu_seconds": gpu()}})


def _is_async(meta) -> bool:
    if not (isinstance(meta, dict) and "Call" in meta):
        return True
    o = bind.load(meta["Call"]["entry"])
    fn = getattr(o.fn, meta["Call"].get("method") or "__call__") if o.is_class else o.fn
    return inspect.iscoroutinefunction(fn) or inspect.isasyncgenfunction(fn)


async def serve_stream(recv, send, send_file=None) -> None:
    """Serves one call stream: `recv()` returns the next `(meta, batch)` (None once closed),
    `send(meta, batch=None)` replies and `send_file(path, chunk)` puts a new blob. Sync user code runs on a thread, so its blocking stream reads hold up no other call."""
    first = recv()
    if first is None:
        return
    pending = [first]
    inbox = Inbox(lambda: pending.pop() if pending else recv(), send, send_file)

    async def run() -> None:
        try:
            await _serve(inbox)
            end = END
        except Exception as e:  # noqa: BLE001 (user errors cross as Error messages)
            end = _error(e)
        inbox.close()
        send(end)

    try:
        threaded = not _is_async(first[0])
    except Exception:  # noqa: BLE001 (a load error is answered by run())
        threaded = False
    await (_on_thread(run()) if threaded else run())


async def _on_thread(coro) -> None:
    """Runs `coro` on a thread of its own, not a pool's: a `by=` call holds up to 64 open bucket
    calls on one process, each blocked in its stream reads, and a pool's last free thread would
    leave the next call waiting forever."""
    loop = asyncio.get_running_loop()
    done = loop.create_future()

    def main() -> None:
        try:
            asyncio.run(coro)
        finally:
            loop.call_soon_threadsafe(done.set_result, None)

    threading.Thread(target=main, daemon=True).start()
    await done


async def serve(accept) -> None:
    """Serves call streams until `accept()` returns None; async calls run concurrently."""
    loop, tasks = asyncio.get_running_loop(), set()
    while (stream := await loop.run_in_executor(None, accept)) is not None:
        task = asyncio.create_task(serve_stream(*stream))
        tasks.add(task)
        task.add_done_callback(tasks.discard)
    await asyncio.gather(*tasks)


def detach_stdin() -> None:
    os.dup2(fd := os.open(os.devnull, os.O_RDONLY), 0)
    os.close(fd)


def main() -> None:
    from fieldgraph import _native

    detach_stdin()
    blob.bundle_path()
    link = _native.worker_link()

    def accept():
        stream = link.accept()
        return stream and native(stream)

    asyncio.run(serve(accept))


if __name__ == "__main__":
    main()
