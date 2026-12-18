"""Warm per-snapshot leaf worker. The node owns scheduling and persistence."""

import asyncio
from collections.abc import AsyncIterator
from functools import lru_cache
import importlib
import importlib.util
import inspect
import json
import os
from pathlib import Path
import socket
import sys
import tempfile

from tensorlane_native import FRAME_ROWS

sys.dont_write_bytecode = True
if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tensorlane._invocation import Selection, collections
from tensorlane._stream import Stream
from tensorlane._transport import receive, send, sender
from tensorlane._values import Arguments, output_plan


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


async def call(fn, index):
    value = fn(index)
    return await value if inspect.isawaitable(value) else value


def parent_meta(parent):
    return {b"tl.parent": str(parent).encode()}


class Delivery:
    def __init__(self, output, mode, write):
        self.output, self.mode, self.write = output, mode, write
        self.stream = Stream(self.emit) if mode == "Iterator" else None

    def emit(self, writer):
        for frame in writer.take():
            self.write(frame)

    def empty(self, metadata):
        for frame in self.output.empty(metadata):
            self.write(frame)

    def materialized(self, writer, result):
        if self.mode == "Independent":
            if not isinstance(result, tuple) or len(result) != self.output.ports or not all(
                isinstance(items, list) for items in result
            ):
                raise TypeError("expected a tuple of lists matching the declared ports")
            for i, items in enumerate(result):
                writer.load(items, self.emit, i)
            return 1
        if self.mode != "List" or not isinstance(result, list):
            raise TypeError("expected a materialized list result")
        writer.load(result, self.emit)
        return len(result)

    async def deliver(self, writer, result, first=None):
        if self.stream:
            return await self.stream.drain(result, writer, first)
        if self.mode == "Single":
            writer.push(result)
            self.emit(writer)
            return 1
        return self.materialized(writer, result)

    def aligned(self, values, start):
        if self.output.alternatives:
            for parent, value in enumerate(values, start):
                writer = self.output.writer((), parent_meta(parent))
                writer.push(value)
                self.emit(writer)
        else:
            writer = self.output.writer((), {})
            writer.load(values, self.emit)

    async def expand(self, invoke, count, concurrency):
        async def start(parent):
            result = await call(invoke, parent)
            writer = self.output.writer((), parent_meta(parent))
            first = None
            if self.stream and isinstance(result, AsyncIterator):
                first = await self.stream.prefetch(result, writer)
            return writer, result, first

        for offset in range(0, count, concurrency):
            parents = range(offset, min(offset + concurrency, count))
            async with asyncio.TaskGroup() as tasks:
                calls = [tasks.create_task(start(i)) for i in parents] if len(parents) > 1 else []
                for i, parent in enumerate(parents):
                    args = await calls[i] if calls else await start(parent)
                    if not await self.deliver(*args):
                        self.empty({**parent_meta(parent), b"tl.done": b"1"})

    async def vectorize(self, invoke, batches):
        for parents in batches:
            result = await call(invoke, parents)
            if self.stream:
                writer = self.output.writer((), {}, (parents.start, parents.stop))
                await self.stream.drain(result, writer)
                for parent in writer.missing():
                    self.empty({**parent_meta(parent), b"tl.done": b"1"})
                continue
            if not isinstance(result, list) or len(result) != len(parents):
                raise ValueError("batch requires exactly one result per input")
            if self.mode == "Single":
                self.aligned(result, parents.start)
                continue
            if self.mode == "List" and not all(isinstance(children, list) for children in result):
                raise TypeError("expected one child list per input")
            for parent, children in zip(parents, result, strict=True):
                meta = parent_meta(parent)
                if not self.materialized(self.output.writer((), meta), children):
                    self.empty({**meta, b"tl.done": b"1"})


async def dispatch(sock, op, batch, shared, temp, instances):
    compute = op["kind"]["Compute"]
    spec = compute["call"]
    module = module_for(spec["file"])
    target = getattr(module, spec["symbol"])
    binder = Arguments(module, batch, sock, temp)
    binder.validate_inputs(spec)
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
    scope = spec["scope"]
    keys = next(iter(scope.values())).get("keys", 0) if isinstance(scope, dict) else 0
    output = output_plan(module, op["outputs"], sock, keys, spec["key"])
    delivery = Delivery(output, spec["output"], sender(sock, shared))
    hints = op.get("hints", {})
    row_count = binder.length("row", "row")
    vector_width = int(hints.get("batch", 1))
    concurrency = min(max(int(hints.get("concurrency", 1)), 1), 64)
    shape = compute["shape"]
    if shape in ("Map1To1", "Expand1ToN"):
        binder.validate_samples(row_count)
    if delivery.stream:
        binder.before_pull = delivery.stream.flush
    try:
        if "batch" in hints:
            if shape not in ("Map1To1", "Expand1ToN"):
                raise ValueError("only row operations can use batch")
            await delivery.vectorize(invoke, binder.batches(row_count, vector_width))
        elif shape == "Map1To1":
            if op.get("actors"):
                concurrency = 1
            sync = not (inspect.iscoroutinefunction(target) or inspect.iscoroutinefunction(target.__call__))
            for start in range(0, row_count, FRAME_ROWS):
                end = min(start + FRAME_ROWS, row_count)
                if sync and not output.alternatives:
                    writer = output.writer((), {})
                    pending = invoke.map(writer, start, end, delivery.emit)
                    if pending is None:
                        delivery.emit(writer)
                        continue
                    i, value = pending
                    if writer.push(await value):
                        delivery.emit(writer)
                    for index in range(i + 1, end):
                        if writer.push(await call(invoke, index)):
                            delivery.emit(writer)
                    delivery.emit(writer)
                    sync = False
                    continue
                rows = []
                for group in range(start, end, concurrency):
                    if concurrency == 1:
                        rows.append(await call(invoke, group))
                        continue
                    async with asyncio.TaskGroup() as tasks:
                        calls = [tasks.create_task(call(invoke, i)) for i in range(group, min(group + concurrency, end))]
                    rows.extend(t.result() for t in calls)
                delivery.aligned(rows, start)
        elif shape == "Expand1ToN":
            await delivery.expand(invoke, row_count, concurrency)
        elif shape in ("Reduce", "ManyToMany", "Once", "Source"):
            scopes = collections(spec, binder) if shape in ("Reduce", "ManyToMany") else [({}, {}, ())]
            completed = 0
            for rows, metadata, group_key in scopes:
                result = await call(invoke, Selection(completed, rows))
                completed += 1
                await delivery.deliver(output.writer(group_key, metadata), result)
            binder.validate_samples(completed)
        else:
            raise ValueError(f"unknown compute shape {shape}")
    finally:
        if delivery.stream:
            delivery.stream.close()
    if resume and hasattr(target, "state_dict") and hasattr(target, "load_state_dict"):
        state = json.dumps(target.state_dict(), separators=(",", ":"), allow_nan=False).encode()
        delivery.empty({b"tl.state": state})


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
