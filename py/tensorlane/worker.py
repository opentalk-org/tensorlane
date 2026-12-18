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
from tensorlane._transport import CONTROL, completion, frame, receive, receive_batch, send, sender
from tensorlane._actor import transition, receive_turn, restore
from tensorlane._values import Arguments, output_plan


_import_root: Path | None = None


def select_root(root: Path, mounted: Path) -> None:
    # sys.modules survives every call. Changing the search path alone could
    # serve a previously imported namesake from another repository.
    global _import_root
    if _import_root is not None:
        if _import_root != mounted:
            raise ValueError("cannot change the worker import root")
        return
    if mounted != root:
        search = [p for p in sys.path if p and Path(p).resolve() not in (root, mounted)]
        sys.path[:] = [str(mounted), *search]
    _import_root = mounted


def check_package(mounted: Path, name: str) -> None:
    # Validate the staged path before importlib executes parent initializers.
    directory = mounted
    for part in name.split("."):
        if not part or "/" in part or "\\" in part:
            raise ValueError("invalid package name")
        directory /= part
        if (directory.is_symlink() or directory.with_suffix(".py").is_symlink()
                or (directory / "__init__.py").is_symlink()):
            raise ValueError("linked package source")


@lru_cache(maxsize=256)
def module_for(file):
    path = Path(file)
    if path.is_absolute() or ".." in path.parts or not path.parts:
        raise ValueError("ops must be repo-relative Python paths")
    root = Path.cwd()
    mounted = root
    for part in path.parts[:-1]:
        if not part.startswith("@"):
            break
        mounted /= part
        if mounted.is_symlink() or not mounted.is_dir():
            raise ValueError("invalid dependency root")
    local = (root / path).relative_to(mounted)
    if len(local.parts) == 1 and local.name.startswith("pkg:"):
        name = local.name[4:]
        check_package(mounted, name)
        select_root(root, mounted)
        return importlib.import_module(name)
    if path.suffix != ".py":
        raise ValueError("ops must be repo-relative Python paths")
    absolute = path.resolve(strict=True)
    relative = absolute.relative_to(mounted)
    select_root(root, mounted)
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
    def __init__(self, output, mode, write, scoped=False):
        self.output, self.mode, self.write = output, mode, write
        self.scoped = scoped
        self.pending = None
        self.stream = Stream(self.emit, scoped and output.alternatives) if mode == "Iterator" else None

    def emit(self, writer):
        for frame in writer.take():
            if self.pending is not None:
                # A vector may yield any parent's next child. Forward the
                # first parent's children immediately, hold later parents in
                # their original per-parent order until the vector closes.
                page = frame.arrow()
                parent = int(page.schema.metadata[b"tl.parent"])
                if parent != self.first:
                    self.buffered += page.nbytes + 512
                    if self.buffered > 32 << 20:
                        raise ValueError("vector reorder capacity exceeded")
                    self.pending.setdefault(parent, []).append(frame)
                    continue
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
        if self.scoped and self.output.alternatives:
            for child in result:
                writer.push(child)
                self.emit(writer)
        else:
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
                if self.scoped:
                    self.first, self.buffered, self.pending = parents.start, 0, {}
                await self.stream.drain(result, writer)
                missing = set(writer.missing())
                for parent in parents:
                    if parent in missing:
                        self.empty({**parent_meta(parent), b"tl.done": b"1"})
                    elif self.pending:
                        for frame in self.pending.pop(parent, ()):
                            self.write(frame)
                self.pending = None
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
                snapshot = op.pop("previous", None)
                if snapshot:
                    instances[key] = restore(target, snapshot)
                else:
                    instances[key] = binder.bind(target, spec["constructor"])(0)
            target = instances[key]
    invoke = binder.bind(target, spec["args"])
    scope = spec["scope"]
    keys = next(iter(scope.values())).get("keys", 0) if isinstance(scope, dict) else 0
    output = output_plan(module, op["outputs"], sock, keys, spec["key"])
    counts = dict.fromkeys(op["outputs"], 0)
    scoped = meta.get(b"tl.scoped") == b"1"
    delivery = Delivery(output, spec["output"], sender(sock, shared, counts), scoped)
    hints = op.get("hints", {})
    row_count = binder.length("row", "row")
    vector_width = int(hints.get("batch", 1))
    concurrency = min(max(int(hints.get("concurrency", 1)), 1), 64)
    shape = compute["shape"]
    if op.get("actors") and shape == "Once":
        row_count = 1
        completed = 1
        binder.validate_samples(completed)
    if shape in ("Map1To1", "Expand1ToN"):
        binder.validate_samples(row_count)
        # A physical vector can complete several logical input parents.
        completed = row_count
    if delivery.stream:
        binder.before_pull = delivery.stream.flush
    try:
        if "batch" in hints:
            if shape not in ("Map1To1", "Expand1ToN"):
                raise ValueError("only row operations can use batch")
            await delivery.vectorize(invoke, binder.batches(row_count, vector_width))
        elif op.get("actors"):
            await transition(sock, target, invoke, call, row_count, delivery)
        elif shape == "Map1To1":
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
                if scoped:
                    metadata = parent_meta(completed)
                completed += 1
                if not await delivery.deliver(output.writer(group_key, metadata), result) and scoped:
                    delivery.empty({**metadata, b"tl.done": b"1"})
            binder.validate_samples(completed)
        else:
            raise ValueError(f"unknown compute shape {shape}")
    finally:
        if delivery.stream:
            delivery.stream.close()
    if resume and hasattr(target, "state_dict") and hasattr(target, "load_state_dict"):
        state = json.dumps(target.state_dict(), separators=(",", ":"), allow_nan=False).encode()
        delivery.empty({b"tl.state": state})
    return completion(completed, counts)


def diagnostic(exc):
    if isinstance(exc, BaseExceptionGroup):
        return diagnostic(exc.exceptions[0])
    text = f"{type(exc).__name__}: {exc}"
    # Keep only call sites. Traceback formatting can read source files and
    # include credentials from literals, arguments or the checkout path.
    frames = []
    tb = exc.__traceback__
    while tb:
        code = tb.tb_frame.f_code
        site = os.path.basename(code.co_filename)[:128]
        frames.append(f"{site}:{tb.tb_lineno} in {code.co_name[:128]}")
        if len(frames) > 8:
            frames.pop(0)
        tb = tb.tb_next
    if frames:
        text += " · Traceback · " + " → ".join(frames)
    for key, secret in os.environ.items():
        if key.startswith("TL_SECRET_") and secret:
            text = text.replace(secret, "[redacted]")
    return text.encode("utf-8", "replace")[:32768].decode("utf-8", "ignore").encode("utf-8")


def invoke(sock, loop, instances, op, batch, shared):
    with tempfile.TemporaryDirectory(prefix="tl-worker-") as temp:
        terminal = loop.run(dispatch(sock, op, batch, shared, temp, instances))
    send(sock, b"D", terminal, CONTROL)


def run_turn(sock, loop, instances, op):
    batch, shared = receive_batch(sock)
    if sock.recv(4096):
        raise ValueError("trailing worker input")
    invoke(sock, loop, instances, op, batch, shared)


def serve(sock, *, session=False):
    instances = {}
    sys.path.insert(0, os.getcwd())
    with asyncio.Runner() as loop:
        if session:
            op = json.loads(frame(sock, CONTROL))
            if op.get("resume"):
                op["previous"] = frame(sock, CONTROL)
            while (turn := receive_turn(sock)) is not None:
                # Close this endpoint before taking another request. A late
                # write cannot become part of a later invocation's result.
                with turn:
                    try:
                        run_turn(turn, loop, instances, op)
                    except Exception as exc:
                        send(turn, b"E", diagnostic(exc))
                        raise SystemExit(1) from None
            return
        while True:
            try:
                request = receive(sock)
            except EOFError:
                return
            except Exception as exc:
                send(sock, b"E", diagnostic(exc))
                return
            try:
                invoke(sock, loop, instances, *request)
            except Exception as exc:
                send(sock, b"E", diagnostic(exc))


if __name__ == "__main__":
    with socket.socket(fileno=0) as connection:
        if sys.argv[1:] == ["--service"]:
            from ._service import serve_actor
            serve_actor(connection, module_for, diagnostic)
        else:
            serve(connection, session=sys.argv[1:] == ["--session"])
