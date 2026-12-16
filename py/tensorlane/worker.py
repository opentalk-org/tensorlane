"""Warm per-snapshot leaf worker. The node owns scheduling and persistence."""

import asyncio
from functools import lru_cache
import importlib
import importlib.util
import inspect
import json
from itertools import islice
import os
from pathlib import Path
import socket
import sys
import tempfile

import pyarrow as pa

sys.dont_write_bytecode = True
if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tensorlane._transport import receive, send, write_batch
from tensorlane._values import Arguments, Output


@lru_cache(maxsize=256)
def module_for(file):
    if file.startswith("pkg:"):
        return importlib.import_module(file[4:])
    path = Path(file)
    if path.is_absolute() or ".." in path.parts or path.suffix != ".py":
        raise ValueError("ops must be repo-relative Python paths")
    absolute = path.resolve(strict=True)
    root = Path.cwd()
    if path.parts[0].startswith("@"):
        mounted = root / path.parts[0]
        if mounted.is_symlink() or not mounted.is_dir():
            raise ValueError("invalid dependency root")
        relative = absolute.relative_to(mounted)
        # Each warm process serves one op. Match the compiler's import root
        # without changing the working directory used for blob paths.
        search = [p for p in sys.path if p and Path(p).resolve() not in (root, mounted)]
        sys.path[:] = [str(mounted), *search]
    else:
        relative = absolute.relative_to(root)
    name = ".".join(relative.with_suffix("").parts)
    if name in sys.modules and getattr(sys.modules[name], "__file__", None) == str(absolute):
        return sys.modules[name]
    spec = importlib.util.spec_from_file_location(name, absolute)
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        sys.modules.pop(name, None)
        raise
    return module


async def chunks(iterable, size):
    if hasattr(iterable, "__aiter__"):
        chunk = []
        async for value in iterable:
            chunk.append(value)
            if len(chunk) == size:
                yield chunk
                chunk = []
        if chunk:
            yield chunk
    else:
        items = iter(iterable)
        while chunk := list(islice(items, size)):
            yield chunk


async def call(fn, index):
    value = fn(index)
    return await value if inspect.isawaitable(value) else value


async def expand(invoke, count, size, concurrency, emit, empty):
    # A synchronous generator can block before the next yield. Flush its last
    # complete chunk before requesting more data when no parents overlap.
    if concurrency == 1 or count == 1:
        for parent in range(count):
            meta = {b"tl.parent": str(parent).encode()}
            produced = False
            async for data in chunks(await call(invoke, parent), size):
                emit(data, meta)
                produced = True
            if not produced:
                empty({**meta, b"tl.done": b"1"})
        return

    # At most one queued child batch per parent. Draining in parent order
    # makes child positions independent of async I/O completion order.
    async def pump(index, queue):
        async for part in chunks(await call(invoke, index), size):
            await queue.put(part)
        await queue.put(None)

    for start in range(0, count, concurrency):
        active = {}
        async with asyncio.TaskGroup() as tasks:
            for index in range(start, min(start + concurrency, count)):
                queue = active[index] = asyncio.Queue(maxsize=1)
                tasks.create_task(pump(index, queue))
            for parent, queue in active.items():
                meta = {b"tl.parent": str(parent).encode()}
                produced = False
                while (data := await queue.get()) is not None:
                    emit(data, meta)
                    produced = True
                if not produced:
                    empty({**meta, b"tl.done": b"1"})


async def dispatch(sock, op, batch, shared, temp, instances):
    compute = op["kind"]["Compute"]
    spec = compute["call"]
    module = module_for(spec["file"])
    target = getattr(module, spec["symbol"])
    binder = Arguments(module, batch, sock, temp)
    meta = batch.schema.metadata or {}
    resume = meta.get(b"tl.resume") == b"1"
    if inspect.isclass(target):
        key = tuple(op.get("actors") or [op["id"]])
        if resume:
            target = binder.bind(target, spec["constructor"])(0)
            if b"tl.state" in meta:
                target.load_state_dict(json.loads(meta[b"tl.state"]))
        else:
            if key not in instances:
                instances[key] = binder.bind(target, spec["constructor"])(0)
            target = instances[key]
    invoke = binder.bind(target, spec["args"])
    output = Output(module, op["outputs"], sock)
    hints = op.get("hints", {})
    size = min(max(int(hints.get("batch_size", 1024)), 1), 8192)
    concurrency = min(max(int(hints.get("concurrency", 1)), 1), 64)

    def emit(values, metadata=None):
        for result in output.encode(values):
            if metadata:
                result = result.replace_schema_metadata({**result.schema.metadata, **metadata})
            write_batch(sock, result, shared)

    def empty(metadata):
        schema = next(iter(output.schemas.values()))
        schema = schema.with_metadata({**schema.metadata, **metadata})
        write_batch(sock, pa.RecordBatch.from_pylist([], schema=schema), shared)

    shape = compute["shape"]
    if shape == "Map1To1":
        if op.get("actors"):
            concurrency = 1
        for start in range(0, batch.num_rows, size):
            end = min(start + size, batch.num_rows)
            rows = []
            for group in range(start, end, concurrency):
                if concurrency == 1:
                    rows.append(await call(invoke, group))
                    continue
                async with asyncio.TaskGroup() as tasks:
                    calls = [tasks.create_task(call(invoke, i)) for i in range(group, min(group + concurrency, end))]
                rows.extend(t.result() for t in calls)
            emit(rows)
    elif shape == "Reduce":
        emit([await call(invoke, 0)])
    elif shape == "Expand1ToN":
        await expand(invoke, batch.num_rows, size, concurrency, emit, empty)
    elif shape in ("Source", "ManyToMany"):
        async for group in chunks(await call(invoke, 0), size):
            emit(group)
    else:
        raise ValueError(f"unknown compute shape {shape}")
    if resume and hasattr(target, "state_dict") and hasattr(target, "load_state_dict"):
        state = json.dumps(target.state_dict(), separators=(",", ":"), allow_nan=False).encode()
        empty({b"tl.state": state})


def diagnostic(exc):
    if isinstance(exc, BaseExceptionGroup):
        return diagnostic(exc.exceptions[0])
    text = f"{type(exc).__name__}: {exc}"
    for key, secret in os.environ.items():
        if key.startswith("TL_SECRET_") and secret:
            text = text.replace(secret, "[redacted]")
    return text.encode("utf-8", "replace")[:32768].decode("utf-8", "ignore").encode("utf-8")


def serve(sock):
    instances = {}
    sys.path.insert(0, os.getcwd())
    with asyncio.Runner() as loop:
        while True:
            try:
                op, batch, shared = receive(sock)
            except EOFError:
                return
            except Exception as exc:
                send(sock, b"E", diagnostic(exc))
                return
            try:
                with tempfile.TemporaryDirectory(prefix="tl-worker-") as temp:
                    loop.run(dispatch(sock, op, batch, shared, temp, instances))
            except Exception as exc:
                send(sock, b"E", diagnostic(exc))
            else:
                sock.sendall(b"D")


if __name__ == "__main__":
    with socket.socket(fileno=0) as connection:
        serve(connection)
