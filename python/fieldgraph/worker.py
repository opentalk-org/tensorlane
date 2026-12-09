"""The Python worker (`python -m fieldgraph.worker`) over the native Link (contracts.md §2.7).
Plain row ops run natively (`_native.call_rows`); calls isolate `tempfile` and mark fds 1, 2."""

import asyncio
import contextlib
import contextvars
import inspect
import json
import os
import tempfile
import time

from fieldgraph import _native, blob
from fieldgraph.calls import LoadedOp, checkpoint, load_op, turn
from fieldgraph.link import END, Inbox, native
from fieldgraph.worker_call import (
    _PLAIN,
    _call,
    _construct,
    _error,
    _instances,
    _invoke,
    _mark,
    _marked,
    _resume_type,
    _send_stats,
    _tensor,
    remote_error,  # noqa: F401 (re-exported for client)
)

_TMPDIR: contextvars.ContextVar[str | None] = contextvars.ContextVar("fg_tmpdir", default=None)
_gettempdir = tempfile.gettempdir
tempfile.gettempdir = lambda: _TMPDIR.get() or _gettempdir()
tempfile.gettempdirb = lambda: os.fsencode(tempfile.gettempdir())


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
