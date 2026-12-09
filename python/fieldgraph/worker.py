"""The Python worker (`python -m fieldgraph.worker`) over the native Link (contracts.md §2.7).
Plain row ops run natively (`_native.call_rows`); calls isolate `tempfile` and mark fds 1, 2."""

import asyncio
import contextlib
import contextvars
import functools
import importlib
import inspect
import json
import os
import sys
import tempfile
import time
import traceback
import types
import typing

from fieldgraph import _native, blob
from fieldgraph.calls import Finished, Gives, LoadedOp, Yields, checkpoint, load_op, turn
from fieldgraph.link import END, QUICK, SEEDS, SLOW, Inbox, Stream, native, seed_all, state_value


def _tensor():
    from fieldgraph import tensor

    return tensor


_TMPDIR: contextvars.ContextVar[str | None] = contextvars.ContextVar("fg_tmpdir", default=None)
_gettempdir = tempfile.gettempdir
tempfile.gettempdir = lambda: _TMPDIR.get() or _gettempdir()
tempfile.gettempdirb = lambda: os.fsencode(tempfile.gettempdir())
_instances: dict[str, object] = {}
_PLAIN = {type(None), bool, int, float, str, bytes, list, dict, tuple}


def _error(e: BaseException) -> dict:
    t = type(e)
    name = t.__qualname__ if t.__module__ == "builtins" else f"{t.__module__}.{t.__qualname__}"
    try:
        msg = str(e)
    except Exception:  # noqa: BLE001 (any user __str__)
        msg = f"<{name}: str() failed; args {e.args!r}>"
    return {"Error": {"type_name": name, "message": msg, "traceback": "".join(traceback.format_exception(e))}}


def remote_error(type_name: str, message: str, traceback: str) -> BaseException:
    """Rebuilds a worker exception from its message when its type takes one, else a RuntimeError."""
    mod, _, qual = type_name.rpartition(".")
    try:
        err = functools.reduce(getattr, qual.split("."), importlib.import_module(mod or "builtins"))(message)
    except Exception:  # noqa: BLE001 (the type may not take a message)
        err = None
    return err if isinstance(err, BaseException) else RuntimeError(f"{type_name}: {message}\n{traceback}")


def _resume_type(o: LoadedOp):
    if o.resume is None:
        return None
    fn = o.fn.__init__ if o.is_class else o.fn
    ann = inspect.signature(fn).parameters[o.resume].annotation
    if ann is inspect.Parameter.empty:
        return None
    if isinstance(ann, str):
        mod_name = getattr(o.fn, "__module__", None)
        mod = sys.modules.get(blob.MAIN if mod_name == "__main__" else mod_name)
        mod = mod or sys.modules.get(mod_name)
        ns = {**vars(typing), **(vars(mod) if mod else {}), **(getattr(fn, "__globals__", None) or {})}
        hint = eval(ann, ns)
    else:
        hint = ann
    args = typing.get_args(hint) if typing.get_origin(hint) in (typing.Union, types.UnionType) else (hint,)
    return tuple(typing.get_origin(a) or a for a in args if a is not type(None))


async def _invoke(fn, kwargs: dict, emit):
    out = fn(**kwargs)
    return out if type(out) in _PLAIN else await _settle(out, emit)


async def _settle(out, emit):
    if inspect.isawaitable(out):
        out = await out
    if emit is None:
        return out
    if inspect.isasyncgen(out):
        async for x in out:
            emit(x)
        return None
    if inspect.isgenerator(out):
        if hasattr(emit, "put_gen"):
            return emit.put_gen(out)
        while True:
            try:
                emit(next(out))
            except StopIteration as stop:
                return stop.value
    return out


def _construct(o: LoadedOp, init: dict, seed: int, blob_ctx=None):
    seed_all(seed)
    if (state := init.pop("__fg_resume", None)) is not None:
        init[o.resume] = state_value(state, blob_ctx)
    for v in init.values():
        if isinstance(v, blob.Blob):
            os.fspath(v)
    return o.fn(**init)


async def _call(inbox: Inbox, call: dict, args) -> tuple | None:
    o = load_op(call["entry"])
    if o.is_class:
        k = call.get("instance") or call["op_key"]
        inst = _instances.get(k)
        if inst is None:
            inst = _instances[k] = _construct(o, dict(o.init or {}), call["seed"], inbox.blob())
        fn = getattr(inst, call["method"]) if call.get("method") else inst
    else:
        fn = o.fn
    resume = _resume_type(o)
    seed_all(call["seed"])
    inbox.streams = list(call.get("streams", o.streams))
    is_async = inspect.iscoroutinefunction(fn) or inspect.isasyncgenfunction(fn)
    named = args.schema if args is not None else ()
    once = {f.name for f in named if b"fg.constant" in (f.metadata or {})}
    non_const = {f.name for f in named} - {"__fg_seed", "__fg_rank"}
    plain = not (is_async or call.get("batch") or o.yields or inbox.streams) and args is not None
    if plain and args.schema.get_field_index("__fg_resume") == -1 and not (non_const <= once):
        finished, n, nb = Finished(inbox, o.returns), args.num_rows, args.nbytes
        step = max(64, (1 << 20) // max(1, nb // n)) if n > 128 and nb > (2 << 20) else max(1, n)
        for off in range(0, max(1, n), step):
            cols = inbox.columns(args if step >= n else args.slice(off, min(step, n - off)))
            seeds, _ = cols.pop("__fg_seed", None), cols.pop("__fg_rank", None)
            if _rows(inbox, fn, cols, seeds, finished, off):
                break
        return None
    columns = inbox.columns(args)
    states, seeds, _ = (columns.pop(k, None) for k in ("__fg_resume", "__fg_seed", "__fg_rank"))
    streams, finished = (
        {s: Stream(inbox, s, not o.yields) for s in inbox.streams},
        Finished(inbox, o.returns),
    )
    n = len(next(iter(columns.values()), [None]))
    if call.get("batch"):
        kwargs = {k: v[0] if k in once else v for k, v in columns.items() if v}
        if states:
            kwargs[o.resume] = [None if x is None else state_value(x, inbox.blob()) for x in states]
        finished.values = _batch_values(o, await _invoke(fn, kwargs, None), n)
    else:
        names = list(columns)
        values = zip(*columns.values(), strict=True) if columns else iter([()])
        rows = (dict(zip(names, row, strict=True)) for row in values)
        if states:
            rows = (
                {**r, o.resume: state_value(x, inbox.blob())} if x is not None else r
                for r, x in zip(rows, states)
            )
        finished.watch(n > 1 and not (o.yields or streams))
        inbox.kept = {} if n > 1 else None
        yields, gives = (
            Yields(inbox, resume, call["call_key"], o.has_ret, n == 1 and not streams),
            Gives(inbox, n),
        )
        inbox.waiting = yields.flush
        if o.yields and not streams and n > 1:
            yields.watch()
        if n > 1 and not streams:
            gives.watch()
        whole = o.yields or set(columns) <= once  # constants only: value or stream call (N→1)
        fast_gen = (
            o.yields
            and not states
            and resume is None
            and inspect.isgeneratorfunction(fn)
            and not (streams and n == 1)
        )
        try:
            if fast_gen:
                col_vals = list(columns.values())
                one_col = len(col_vals) == 1
                pos_ok = False
                with contextlib.suppress(TypeError, ValueError):
                    ps = list(inspect.signature(fn).parameters.values())
                    kinds = (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
                    pos_ok = len(names) <= len(ps) and all(
                        p.name == nm and p.kind in kinds for p, nm in zip(ps, names)
                    )
                if one_col and pos_ok and not streams:
                    c0 = col_vals[0]
                    for i, v0 in enumerate(c0):
                        if not (i & 63) and not gives.take(i):
                            break
                        if seeds:
                            seed_all(seeds[i])
                        yields.row = i
                        yields.put_gen(fn(v0))
                elif one_col and pos_ok and len(streams) == 1:
                    c0, s0 = col_vals[0], next(iter(streams.values()))
                    for i, v0 in enumerate(c0):
                        if not (i & 63) and not gives.take(i):
                            break
                        if seeds:
                            seed_all(seeds[i])
                        yields.row = i
                        yields.put_gen(fn(v0, s0))
                elif pos_ok and col_vals:
                    for i, tup in enumerate(zip(*col_vals, strict=True)):
                        if not (i & 63) and not gives.take(i):
                            break
                        if seeds:
                            seed_all(seeds[i])
                        yields.row = i
                        yields.put_gen(fn(*tup, **streams) if streams else fn(*tup))
                else:
                    for i, r in enumerate(rows):
                        if not (i & 63) and not gives.take(i):
                            break
                        if seeds:
                            seed_all(seeds[i])
                        yields.row = i
                        yields.put_gen(fn(**r, **streams) if streams else fn(**r))
            else:
                for i, r in enumerate(rows):
                    if not gives.take(i):
                        break
                    if seeds:
                        seed_all(seeds[i])
                    yields.row = i
                    if whole:
                        try:
                            value = await _invoke(fn, {**r, **streams}, yields)
                        except BaseException:
                            yields.stop.set(), yields.flush()
                            raise
                        if streams and n == 1 or value is not None or not o.yields:
                            yields.flush()
                            if n == 1 and not o.yields:
                                return (i, value)
                            inbox.reply({"Return": {"row": i, "read": inbox.read()}}, {"value": [value]})
                        continue
                    try:
                        value, error = fn(**r, **streams), None
                        value = value if type(value) in _PLAIN else await _settle(value, yields)
                    except Exception as e:
                        if n == 1 or isinstance(e, MemoryError):
                            finished.stop.set()
                            raise
                        value, error = None, json.dumps(_error(e)["Error"])
                    finished.add(value, error)
        finally:
            gives.stop.set()
        yields.stop.set(), yields.flush()
    if not (o.yields or set(columns) <= once):
        finished.stop.set(), finished.send()
    return None


def _rows(inbox: Inbox, fn, columns: dict, seeds, finished: Finished, off: int = 0) -> bool:
    """Plain row op call: loop, seeds, give-ups and replies run natively (`call_rows`)."""
    names, handed = list(columns), [False]

    def gave(k: int) -> None:
        handed[0] = True
        inbox.send({"Gave": off + k})

    pos = False
    with contextlib.suppress(TypeError, ValueError):
        ps = list(inspect.signature(fn).parameters.values())
        kinds = (inspect.Parameter.POSITIONAL_ONLY, inspect.Parameter.POSITIONAL_OR_KEYWORD)
        pos = len(names) <= len(ps) and all(p.name == n and p.kind in kinds for p, n in zip(ps, names))
    error = lambda e: json.dumps(_error(e)["Error"])
    args = (names, list(columns.values()), seeds, SEEDS, error, finished.reply, gave, QUICK, SLOW)
    _native.call_rows(fn, *args, pos)
    return handed[0]


def _batch_values(o: LoadedOp, values, rows: int):
    gen = inspect.isgenerator(values) or inspect.isasyncgen(values)
    if gen or not hasattr(values, "__len__"):
        what = "a generator" if gen else type(values).__qualname__
        msg = f"batch op {o.name} returned {what} for {rows} rows; it returns a list of one value per row"
        raise TypeError(msg)
    if len(values) != rows:
        msg = f"batch op {o.name} returned {len(values)} values for {rows} rows; it returns one per row"
        raise ValueError(msg)
    return values


def _send_stats(inbox: Inbox, start: float, gpu: float = 0.0, **extra) -> None:
    inbox.send(
        {
            "Stats": {
                "worker_s": time.perf_counter() - start,
                "gpu_seconds": gpu,
                **_tensor().mem_stats(),
                **extra,
            }
        }
    )


async def _actor(inbox: Inbox, o: LoadedOp, inst, meta, body, call_key: str) -> None:
    """Serves `ActorCall`s in order until END, retrying each up to `o.retries` attempts."""
    resume = _resume_type(o)
    while meta is not None and meta != END:
        fn = getattr(inst, meta["ActorCall"]["method"])
        if resume is None or body.num_rows > 1:
            await _actor_rows(inbox, o, fn, body, call_key, resume)
        else:
            for attempt in range(1, o.retries + 1):
                start, replied = time.perf_counter(), False
                try:
                    kwargs = (inbox.rows(body) or [{}])[0]
                    if kwargs == {"_0": None} and not inspect.signature(fn).parameters:
                        kwargs = {}
                    with _marked(call_key):
                        value = await _invoke(fn, kwargs, None)
                    inbox.reply({"Return": {"row": 0}}, {"value": [value]})
                    replied = True
                    if isinstance(value, resume):
                        checkpoint(inbox, 0, value, call_key)
                except Exception as e:  # noqa: BLE001 (a failed call answers with its error)
                    if attempt < o.retries and not replied:
                        _send_stats(inbox, start)
                        continue
                    inbox.send(_error(e))
                else:
                    _send_stats(inbox, start)
                break
        meta, body = inbox.take()


async def _actor_rows(inbox: Inbox, o: LoadedOp, fn, body, call_key: str, resume=None) -> None:
    start, raw, values, errors = time.perf_counter(), inbox.columns(body), [], None
    if list(raw) == ["_0"] and raw["_0"] == [None] and not inspect.signature(fn).parameters:
        raw = {}
    cols = list(raw.values())
    one = len(cols) == 1
    items = cols[0] if one else (zip(*cols, strict=True) if cols else [()])
    with _marked(call_key):
        if (
            one
            and resume is None
            and o.retries <= 1
            and len(cols[0]) > 1
            and not inspect.iscoroutinefunction(fn)
        ):
            try:
                values = [fn(v) for v in cols[0]]
            except Exception:  # noqa: BLE001 (fall back to per-row error capture)
                values = []
        if not values:
            for i, row in enumerate(items):
                for attempt in range(1, o.retries + 1):
                    try:
                        out = fn(row) if one else fn(*row)
                        if type(out) not in _PLAIN and inspect.isawaitable(out):
                            out = await out
                        if resume is not None and isinstance(out, resume):
                            checkpoint(inbox, i, out, call_key)
                        values.append(out)
                        if errors:
                            errors[0].append(None), errors[1].append(None), errors[2].append(None)
                        break
                    except Exception as e:  # noqa: BLE001 (a raised call answers with its error)
                        if attempt == o.retries:
                            errors = errors or ([None] * i, [None] * i, [None] * i)
                            t, m, tb = _error(e)["Error"].values()
                            (
                                values.append(None),
                                errors[0].append(t),
                                errors[1].append(m),
                                errors[2].append(tb),
                            )
    raised = dict(zip(("type_name", "message", "traceback"), errors)) if errors else {}
    inbox.reply_actor(values, raised)
    _send_stats(inbox, start)


def _mark(call_key: str, event: str) -> None:
    sys.stdout.flush(), sys.stderr.flush()
    for fd in (1, 2):
        os.write(fd, f"\x1ffg {call_key} {event}\n".encode())


@contextlib.contextmanager
def _marked(call_key: str):
    _mark(call_key, "start")
    try:
        yield
    finally:
        _mark(call_key, "end")


@contextlib.contextmanager
def _call_env(body):
    raw = body.schema.metadata.get(b"fg.env") if body is not None and body.schema.metadata else None
    if not raw:
        yield
        return
    updates = json.loads(raw)
    prev = {k: os.environ.get(k) for k in updates}
    os.environ.update(updates)
    try:
        yield
    finally:
        for k, v in prev.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


async def _serve(inbox: Inbox) -> None:
    meta, body = inbox.take()
    inst = None
    with contextlib.ExitStack() as env_stack:
        while isinstance(meta, dict) and "Init" in meta:
            init = meta["Init"]
            env_stack.enter_context(_call_env(body))
            o = load_op(init["entry"])
            args = (inbox.rows(body) or [dict(o.init or {})])[0]
            with _marked(init["instance"]):
                inst = _instances[init["instance"]] = _construct(o, args, init["seed"], inbox.blob())
            meta, body = inbox.take()
        if isinstance(meta, dict) and "ActorCall" in meta:
            if inst is None:
                raise RuntimeError("an actor stream starts with Init")
            return await _actor(inbox, o, inst, meta, body, init["instance"])
        if not (isinstance(meta, dict) and "Call" in meta):
            return
        env_stack.enter_context(_call_env(body))
        call = meta["Call"]
        if td := call.get("tmpdir"):
            _TMPDIR.set(td)
            inbox.tmp = td
        key, marked = call["call_key"], False
        if call["entry"] == "__fg_loop__":
            from fieldgraph.loop_run import run_loop

            start, gpu = time.perf_counter(), _tensor().gpu_clock()
            with _marked(key):
                run_loop(inbox, body)
            inbox.close()
            _send_stats(inbox, start, gpu(), blob_s=inbox.blob_s)
            return
        try:
            o = load_op(call["entry"])
            async with turn(call, o, inbox) as runs:
                if not runs:
                    return _mark(key, "end")
                start, gpu, marked = time.perf_counter(), _tensor().gpu_clock(), True
                with _marked(key):
                    ret = await _call(inbox, call, body)
                if ret is not None:
                    inbox.reply({"Return": {"row": ret[0], "read": inbox.read()}}, {"value": [ret[1]]})
        except BaseException:
            if not marked:
                _mark(key, "end")
            raise
        inbox.close()  # device refs are released before Stats, which comes last
        _send_stats(inbox, start, gpu(), blob_s=inbox.blob_s)


async def serve_stream(recv, send, send_file=None) -> None:
    """Serves one call stream; sync user code runs on a thread so blocking reads don't stall async."""
    if (first := recv()) is None:
        return
    head = next(iter(first[0].values())) if isinstance(first[0], dict) else {}
    if blob.use_bundle(head.get("bundle") if isinstance(head, dict) else None):
        load_op.cache_clear(), _instances.clear()
    pending = [first]
    inbox = Inbox(lambda: pending.pop() if pending else recv(), send, send_file)

    async def run() -> None:
        try:
            await _serve(inbox)
            end = END
        except Exception as e:  # noqa: BLE001 (user errors cross as Error messages)
            end = _error(e)
        inbox.close(), send(end)

    threaded = False
    if isinstance(first[0], dict) and "Call" in first[0]:
        with contextlib.suppress(Exception):  # a load error is answered by run()
            call = first[0]["Call"]
            o = load_op(call["entry"])
            fn = getattr(o.fn, call.get("method") or "__call__") if o.is_class else o.fn
            is_async = inspect.iscoroutinefunction(fn) or inspect.isasyncgenfunction(fn)
            has_stream = bool(call.get("streams"))
            threaded = not is_async and has_stream
    if not threaded:
        return await run()
    loop, done = asyncio.get_running_loop(), asyncio.get_running_loop().create_future()

    def run_thread() -> None:
        try:
            _thread_loop().run_until_complete(run())
        finally:
            loop.call_soon_threadsafe(done.set_result, None)

    _run_threaded(run_thread)
    await done


_stream_pool = None
_thread_local = None


def _thread_loop():
    global _thread_local
    if _thread_local is None:
        import threading

        _thread_local = threading.local()
    lp = getattr(_thread_local, "loop", None)
    if lp is None or lp.is_closed():
        lp = asyncio.new_event_loop()
        _thread_local.loop = lp
    return lp


_idle_threads: list = []


def _run_threaded(fn) -> None:
    if _idle_threads:
        _idle_threads.pop().put(fn)
        return
    import queue
    import threading

    q: queue.SimpleQueue = queue.SimpleQueue()

    def worker() -> None:
        cur = fn
        while True:
            with contextlib.suppress(BaseException):
                cur()
            _idle_threads.append(q)
            try:
                cur = q.get(timeout=30.0)
            except queue.Empty:
                with contextlib.suppress(ValueError):
                    _idle_threads.remove(q)
                return

    threading.Thread(target=worker, daemon=True).start()


async def serve(accept) -> None:
    loop, tasks = asyncio.get_running_loop(), set()
    while (stream := await loop.run_in_executor(None, accept)) is not None:
        tasks.add(task := asyncio.create_task(serve_stream(*stream)))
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
