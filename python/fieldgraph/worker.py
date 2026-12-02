"""The Python worker: `python -m fieldgraph.worker`, one call stream each over the native Link
(messages and replies: contracts.md §2.7, crates/fg-model `wire.rs`).

A plain row op's rows run natively (`_native.call_rows`); generators, streams and async ones here.
A call's `tempfile` files go in its `TMPDIR` (a context variable, never the process environment).
Calls write capture marks (`\\x1ffg <call key> start|end`) to fds 1, 2."""

import asyncio
import contextlib
import contextvars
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

from fieldgraph import _native, bind, blob, tensor
from fieldgraph.bind import Op
from fieldgraph.calls import Finished, Gives, Yields, checkpoint, turn
from fieldgraph.link import END, QUICK, SEEDS, SLOW, Inbox, Stream, native, seed_all, state_value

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


_PLAIN = {type(None), bool, int, float, str, bytes, list, dict, tuple}


async def _invoke(fn, kwargs: dict, emit):
    """Calls `fn`; each yield goes to `emit`. Returns its (or the generator's) return value."""
    out = fn(**kwargs)
    return out if type(out) in _PLAIN else await _settle(out, emit)  # most values: nothing to await


async def _settle(out, emit):
    """`fn`'s result `out` awaited, or its yields sent to `emit`."""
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
    named = args.schema if args is not None else ()
    once = {f.name for f in named if b"fg.constant" in (f.metadata or {})}
    if call.get("batch"):  # one call over the columns, seeded from the first row; constants once
        kwargs = {k: v[0] if k in once else v for k, v in columns.items() if v}
        if states:
            kwargs[o.resume] = [None if x is None else state_value(x) for x in states]
        n = len(next(iter(columns.values()), [None]))
        finished.values = _batch_values(o, await _invoke(fn, kwargs, None), n)
    else:
        sync = threading.current_thread() is not threading.main_thread()  # `serve_stream` threads sync calls
        if sync and not (o.yields or streams or states or set(columns) <= once):
            return _rows(inbox, fn, columns, seeds, finished)
        names, n = list(columns), len(next(iter(columns.values()), [None]))
        values = zip(*columns.values(), strict=True) if columns else iter([()])
        rows = (dict(zip(names, row, strict=True)) for row in values)  # one at a time
        if states:
            rows = ({**r, o.resume: state_value(x)} if x is not None else r for r, x in zip(rows, states))
        finished.watch(n > 1 and not (o.yields or streams))
        inbox.kept = {} if n > 1 else None  # a per-row call: each pass is the lease's rows
        yields = Yields(inbox, resume, call["call_key"])
        inbox.waiting = yields.flush  # a live input may not come for long: never hold yields
        if o.yields and not streams and n > 1:
            yields.watch()
        gives = Gives(inbox, n)
        if n > 1 and not streams:
            gives.watch()
        whole = o.yields or set(columns) <= once  # constants only: a value's or a stream's call (N→1)
        try:
            for i, r in enumerate(rows):
                if not gives.take(i):  # given up: the node calls it elsewhere
                    break
                if seeds:  # a call of several rows seeds each as a call of its own
                    seed_all(seeds[i])
                yields.row = i
                if whole:
                    try:
                        value = await _invoke(fn, {**r, **streams}, yields)
                    except BaseException:  # the parents before a failing one keep what they yielded
                        yields.stop.set(), yields.flush()
                        raise
                    if streams and n == 1 or value is not None or not o.yields:  # a chain: its reads
                        yields.flush()
                        inbox.reply({"Return": {"row": i, "read": inbox.read()}}, {"value": [value]})
                    continue
                try:  # a row that raises fails alone; an out-of-memory fails the call, which halves
                    value, error = fn(**r, **streams), None  # a row reads each stream
                    value = value if type(value) in _PLAIN else await _settle(value, yields)
                except Exception as e:  # the node retries the row alone
                    if n == 1 or isinstance(e, MemoryError):
                        finished.stop.set()
                        raise
                    value, error = None, json.dumps(_error(e)["Error"])
                finished.add(value, error)
        finally:
            gives.stop.set()
        yields.stop.set(), yields.flush()
    if not (o.yields or streams and set(columns) <= once):
        finished.stop.set()
        finished.send()


def _positional(fn, names: list[str]) -> bool:
    try:
        params = list(inspect.signature(fn).parameters.values())
    except (TypeError, ValueError):
        return False
    kinds = (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
    return len(names) <= len(params) and all(p.name == n and p.kind in kinds for p, n in zip(params, names))


def _rows(inbox: Inbox, fn, columns: dict, seeds, finished: Finished) -> None:
    """A plain row op's call: the loop, seeds, give-ups and replies run natively (`call_rows`)."""
    names = list(columns)
    error, gave = lambda e: json.dumps(_error(e)["Error"]), lambda k: inbox.send({"Gave": k})
    args = (names, list(columns.values()), seeds, SEEDS, error, finished.reply, gave, QUICK, SLOW)
    _native.call_rows(fn, *args, _positional(fn, names))


def _batch_values(o: Op, values, rows: int):
    """A batch op's reply: one value per row of its call."""
    gen = inspect.isgenerator(values) or inspect.isasyncgen(values)
    if gen or not hasattr(values, "__len__"):
        what = "a generator" if gen else type(values).__qualname__
        raise TypeError(
            f"batch op {o.name} returned {what} for {rows} rows; it returns a list of one value per row"
        )
    if len(values) != rows:
        raise ValueError(
            f"batch op {o.name} returned {len(values)} values for {rows} rows; it returns one per row"
        )
    return values


async def _actor(inbox: Inbox, o: Op, inst, meta, body, call_key: str) -> None:
    """Serves `ActorCall`s in order until the client ends the stream, each up to `retries`
    attempts while it raises; the node sends the next calls meanwhile."""
    resume = _resume_type(o)
    while meta is not None and meta != END:
        if resume is None:  # a batch of calls; with `resume=` each call comes alone
            await _actor_rows(inbox, o, getattr(inst, meta["ActorCall"]["method"]), body, call_key)
            meta, body = inbox.take()
            continue
        for attempt in range(1, o.retries + 1):
            start, replied = time.perf_counter(), False
            try:
                kwargs = (inbox.rows(body) or [{}])[0]
                with _marked(call_key):
                    value = await _invoke(getattr(inst, meta["ActorCall"]["method"]), kwargs, None)
                inbox.reply({"Return": {"row": 0}}, {"value": [value]})
                replied = True
                if resume is not None and isinstance(value, resume):
                    checkpoint(inbox, 0, value, call_key)
            except Exception as e:  # noqa: BLE001 (a failed call answers with its error)
                if attempt < o.retries and not replied:  # it runs again: this attempt ends with Stats alone
                    inbox.send({"Stats": {"worker_s": time.perf_counter() - start, "gpu_seconds": 0.0}})
                    continue
                inbox.send(_error(e))
            else:  # each call's reply ends with Stats, so a checkpoint after it is seen at once
                inbox.send({"Stats": {"worker_s": time.perf_counter() - start, "gpu_seconds": 0.0}})
            break
        meta, body = inbox.take()


async def _actor_rows(inbox: Inbox, o: Op, fn, body, call_key: str) -> None:
    """Runs a batch of calls of one method in order, each up to `retries` attempts while it raises;
    one `Return` holds every row's value, or its error (`type_name` message traceback) where it raised."""
    start, columns = time.perf_counter(), inbox.columns(body)
    rows = zip(*columns.values(), strict=True) if columns else [()]  # a call without arguments
    values, types, messages, tracebacks = [], [], [], []
    with _marked(call_key):
        for row in rows:
            for attempt in range(1, o.retries + 1):
                try:
                    out = fn(*row)
                    if type(out) not in _PLAIN and inspect.isawaitable(out):
                        out = await out
                    values.append(out), types.append(None), messages.append(None), tracebacks.append(None)
                    break
                except Exception as e:  # noqa: BLE001 (a raised call answers with its error)
                    if attempt == o.retries:
                        t, m, tb = _error(e)["Error"].values()
                        values.append(None), types.append(t), messages.append(m), tracebacks.append(tb)
    raised = {"type_name": types, "message": messages, "traceback": tracebacks} if any(types) else {}
    inbox.reply({"Return": {"row": 0}}, {"value": values, **raised})  # error columns only when one raised
    inbox.send({"Stats": {"worker_s": time.perf_counter() - start, "gpu_seconds": 0.0}})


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
    o = bind.load(call["entry"])
    async with turn(call, o, inbox) as runs:
        if not runs:
            return
        start, gpu = time.perf_counter(), tensor.gpu_clock()
        with _marked(call["call_key"]):
            await _call(inbox, call, body)
    inbox.close()  # device refs are released before Stats, which comes last
    stats = {"worker_s": time.perf_counter() - start, "gpu_seconds": gpu(), "blob_s": inbox.blob_s}
    inbox.send({"Stats": stats})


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
    head = next(iter(first[0].values())) if isinstance(first[0], dict) else {}
    if blob.use_bundle(head.get("bundle") if isinstance(head, dict) else None):
        bind.load.cache_clear(), _instances.clear()  # a pooled worker's previous job's code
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
    """Runs `coro` on a thread of its own: a `by=` call's up to 64 open bucket calls block in
    their stream reads, and a pool would run out of threads and leave the next call waiting."""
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
    detach_stdin()
    link = _native.worker_link()
    asyncio.run(serve(lambda: (stream := link.accept()) and native(stream)))


if __name__ == "__main__":
    main()
