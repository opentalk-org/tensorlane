"""The Python worker: `python -m fieldgraph.worker`.

It speaks the language-neutral Link messages of crates/fg-model `wire.rs` (contracts.md §2.7,
framed by the native `CallStream`); the native Link carries them.

One call stream each: optional `Init`s (an instance for later calls: a class op or an actor),
then a `Call` or `ActorCall`s. The reply, ending with `Stats` and `Mark::End`, or one `Error`:
- a function, or a `Batch` call over lists: `Batch` of a `value` column (≤1,024 rows each); a
  function's call over several rows seeds each row (`__fg_seed`) and runs it alone: a row that
  raises gets a null value and its `Error` fields as JSON in an `__fg_error` column;
- a non-generator with stream parameters: `Return{row}` per argument row;
- a generator: `Yield{row, read}` batches of consecutive records of one type (schema metadata `fg.type`,
  K13), and after a yield of the `resume=` type `Checkpoint{row, read}` with its codec bytes
  (`read`: rows consumed in each stream's current pass, `Call.streams` order); then
  `Return{row}` when it returns a value;
- an actor call: `Return{row: 0}` with its reply, `Checkpoint` for a `resume=`-type reply, `Stats`.
A stream parameter's `iter()` sends `Pass{param}` and reads `Input{param, pass, end}`. Blob
arguments read by `BlobGet` (`BlobInfo`, then `Batch [data]`* and `Mark::End`); a new path in a
reply goes up first as `BlobPut{hash: null, len}` and `Batch [data]`*. CUDA tensors cross as
`Device` refs, released with `Release(id)`. A call runs with its `TMPDIR`.

Seeds: each call or `Init` from its seed, and after each checkpoint from `link_seed`: `random`,
the legacy `numpy.random` global (seed mod 2³²) and `torch`, each only once imported; a module
imported later is seeded at import. Calls write capture marks (`\\x1ffg <call key> start|end`) to
fds 1 and 2 so the node can attribute captured output.
"""

import asyncio
import functools
import importlib
import importlib.abc
import inspect
import json
import os
import random
import shutil
import sys
import tarfile
import tempfile
import time
import traceback
import types
import typing

import blake3
import pyarrow as pa

from fieldgraph import codec, tensor, walker
from fieldgraph.bind import Op, op
from fieldgraph.link import END, Inbox, Stream, native, state_bytes, state_value

CHUNK = 1024
_instances: dict[str, object] = {}
_current = [0]


def _seed(name: str) -> None:
    if name == "numpy":
        sys.modules["numpy"].random.seed(_current[0] % 2**32)
    elif name == "torch":
        sys.modules["torch"].manual_seed(_current[0])


class _SeedAtImport(importlib.abc.MetaPathFinder):
    def find_spec(self, name, path, target=None):
        if name not in ("numpy", "torch"):
            return None
        finders = (f for f in sys.meta_path if f is not self and hasattr(f, "find_spec"))
        spec = next((s for f in finders if (s := f.find_spec(name, path, target)) is not None), None)
        if spec is not None:
            run = spec.loader.exec_module

            def exec_module(module):
                run(module)
                _seed(name)

            spec.loader.exec_module = exec_module
        return spec


_HOOK = _SeedAtImport()


def seed_all(seed: int) -> None:
    _current[0] = seed
    random.seed(seed)
    for name in ("numpy", "torch"):
        if name in sys.modules:
            _seed(name)
    if _HOOK not in sys.meta_path:
        sys.meta_path.insert(0, _HOOK)


def link_seed(call_key: str, state: bytes) -> int:
    """The seed after a checkpoint: derive(fg-link, [call key, state digest]), the state digest
    being the first 16 bytes of the checkpoint blob's hash. A restart after it gets this seed."""
    return walker.seed(walker.derive(b"fg-link", bytes.fromhex(call_key), blake3.blake3(state).digest()[:16]))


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


@functools.cache
def _load(entry: str) -> Op:
    module, qualname = entry.split(":")
    module = codec.MAIN if module == "__main__" else module  # its body's `__main__` guard stays off
    found = functools.reduce(getattr, qualname.split("."), importlib.import_module(module))
    return found if isinstance(found, Op) else op(found)


def _resume_type(o: Op):
    if o.resume is None:
        return None
    hint = typing.get_type_hints(o.fn.__init__ if o.is_class else o.fn)[o.resume]
    union = typing.get_origin(hint) in (typing.Union, types.UnionType)  # `T | None`: the state is a T
    args = typing.get_args(hint) if union else (hint,)
    return tuple(typing.get_origin(a) or a for a in args if a is not type(None))


class _Yields:
    """A generator's yields for one argument row, sent in batches of consecutive records of one
    type, flushed before each checkpoint."""

    def __init__(self, inbox: Inbox, row: int, resume, call_key: str):
        self.inbox, self.row, self.resume, self.call_key, self.kind, self.items = (
            inbox,
            row,
            resume,
            call_key,
            None,
            [],
        )

    def __call__(self, v) -> None:
        if self.items and (type(v) is not self.kind or len(self.items) >= CHUNK):
            self.flush()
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
            self.inbox.reply({"Yield": {"row": self.row, "read": self.inbox.read()}}, columns, tag)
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
    o = _load(call["entry"])
    fn = _instance(inbox, call, o) if o.is_class else o.fn
    seed_all(call["seed"])
    columns, resume = inbox.columns(args), _resume_type(o)
    states, seeds, _ = (columns.pop(k, None) for k in ("__fg_resume", "__fg_seed", "__fg_rank"))
    inbox.streams = list(call.get("streams", o.streams))
    streams = {s: Stream(inbox, s) for s in inbox.streams}
    errors = []
    if call.get("batch"):  # one call over the columns, seeded from the first row; constants once
        named = args.schema if args is not None else ()
        once = {f.name for f in named if b"fg.constant" in (f.metadata or {})}
        kwargs = {k: v[0] if k in once else v for k, v in columns.items() if v}
        if states:
            kwargs[o.resume] = [None if x is None else state_value(x) for x in states]
        values = await _invoke(fn, kwargs, None)
    else:
        rows = [dict(zip(columns, row, strict=True)) for row in zip(*columns.values(), strict=True)] or [{}]
        for r, state in zip(rows, states or (), strict=False):
            if state is not None:
                r[o.resume] = state_value(state)
        values = []
        for i, r in enumerate(rows):
            if seeds:  # a call of several rows seeds each as a call of its own
                seed_all(seeds[i])
            yields = _Yields(inbox, i, resume, call["call_key"])
            if o.yields or streams:
                value = await _invoke(fn, {**r, **streams}, yields)
                yields.flush()
                if value is not None or not o.yields:
                    inbox.reply({"Return": {"row": i}}, {"value": [value]})
                continue
            try:  # a row that raises fails alone; an out-of-memory fails the call, which halves
                value, error = await _invoke(fn, r, yields), None
            except Exception as e:  # the node retries the row alone
                if len(rows) == 1 or isinstance(e, MemoryError):
                    raise
                value, error = None, json.dumps(_error(e)["Error"])
            values.append(value), errors.append(error)
    if not (o.yields or streams):
        for i in range(0, max(len(values), 1), CHUNK):
            out, failed = {"value": values[i : i + CHUNK]}, errors[i : i + CHUNK]
            out |= {"__fg_error": failed} if any(failed) else {}
            inbox.reply("Batch", out, declared={"value": o.returns})


async def _actor(inbox: Inbox, o: Op, inst, meta, body, call_key: str) -> None:
    """Serves `ActorCall`s in order until the client ends the stream."""
    resume = _resume_type(o)
    while meta is not None and meta != END:
        start = time.perf_counter()
        try:
            kwargs = (inbox.rows(body) or [{}])[0]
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


async def _serve(inbox: Inbox) -> None:
    meta, body = inbox.take()
    inst = None
    while isinstance(meta, dict) and "Init" in meta:
        init = meta["Init"]
        o = _load(init["entry"])
        args = (inbox.rows(body) or [dict(o.init or {})])[0]
        inst = _instances[init["instance"]] = _construct(o, args, init["seed"])
        meta, body = inbox.take()
    if isinstance(meta, dict) and "ActorCall" in meta:
        if inst is None:
            raise RuntimeError("an actor stream starts with Init")
        return await _actor(inbox, o, inst, meta, body, init["instance"])
    if not (isinstance(meta, dict) and "Call" in meta):
        return
    call, saved = meta["Call"], (os.environ.get("TMPDIR"), tempfile.tempdir)
    tmpdir = call.get("tmpdir")
    if tmpdir:
        os.environ["TMPDIR"] = tempfile.tempdir = inbox.tmp = tmpdir
    _mark(call["call_key"], "start")
    start, gpu = time.perf_counter(), tensor.gpu_clock()
    try:
        await _call(inbox, call, body)
    finally:
        _mark(call["call_key"], "end")
        if tmpdir:
            os.environ.pop("TMPDIR") if saved[0] is None else os.environ.update(TMPDIR=saved[0])
            tempfile.tempdir = saved[1]
    inbox.close()  # device refs are released before Stats, which comes last
    inbox.send({"Stats": {"worker_s": time.perf_counter() - start, "gpu_seconds": gpu()}})


def _is_async(meta) -> bool:
    if not (isinstance(meta, dict) and "Call" in meta):
        return True
    o = _load(meta["Call"]["entry"])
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
    await (asyncio.to_thread(asyncio.run, run()) if threaded else run())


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


def bundle_path() -> None:
    """Op modules import from the job's bundle (`FG_BUNDLE`: `<dir>/bundles/<hash>.tar.zst`, contracts
    §6), unpacked once into `<dir>/bundles/<hash>/` and put first on `sys.path`. Workers unpacking
    one hash at once each stage into `.<hash>.<pid>/` and rename it; a loser drops its copy."""
    blob = os.environ.get("FG_BUNDLE")
    if not blob:
        return
    out = blob.removesuffix(".tar.zst")
    if not os.path.isdir(out):
        stage = os.path.join(os.path.dirname(out), f".{os.path.basename(out)}.{os.getpid()}")
        try:
            with (
                pa.OSFile(blob) as f,
                pa.CompressedInputStream(f, "zstd") as z,
                tarfile.open(fileobj=z, mode="r|") as tar,
            ):
                tar.extractall(stage, filter=_member)
            os.rename(stage, out)
        except OSError:
            if not os.path.isdir(out):
                raise
        finally:
            shutil.rmtree(stage, ignore_errors=True)
    if out not in sys.path:
        sys.path.insert(0, out)


def _member(member: tarfile.TarInfo, dest: str) -> tarfile.TarInfo:
    """A bundle holds regular files at relative paths; anything else is refused."""
    outside = os.path.isabs(member.name) or ".." in member.name.split("/")
    if outside or not (member.isfile() or member.isdir()):
        raise ValueError(f"bundle member {member.name!r} is outside the bundle or not a file")
    return tarfile.data_filter(member, dest)


def main() -> None:
    from fieldgraph import _native

    detach_stdin()
    bundle_path()
    link = _native.worker_link()

    def accept():
        stream = link.accept()
        return stream and native(stream)

    asyncio.run(serve(accept))


if __name__ == "__main__":
    main()
