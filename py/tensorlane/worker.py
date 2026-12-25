"""Warm per-snapshot leaf worker. The node owns scheduling and persistence."""

import asyncio
from collections import deque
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

sys.dont_write_bytecode = True
if __name__ == "__main__" and not __package__:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from tensorlane._blob import Scratch
from tensorlane._diagnostic import diagnostic
from tensorlane._invocation import Failures, Selection, call, collections, map_rows, parent_meta, vectors
from tensorlane._stream import Stream
from tensorlane._transport import CONTROL, completion, frame, receive, receive_batch, send
from tensorlane._sender import Sender
from tensorlane._actor_context import construct
from tensorlane._actor import Aborted, transition, vector_transition, receive_turn, restore, call_site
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

    def aligned(self, values, start, tagged=False):
        if tagged or self.output.alternatives:
            for parent, value in enumerate(values, start):
                writer = self.output.writer((), parent_meta(parent))
                writer.push(value)
                self.emit(writer)
        else:
            writer = self.output.writer((), {})
            writer.load(values, self.emit)

    async def ordered(self, invoke, scopes, width, expand=False):
        """Overlap independent calls while draining their results in scope order."""
        async def start(index, scope):
            rows, metadata, group_key = scope
            if expand or self.scoped:
                metadata = parent_meta(index)
            argument = index if expand else Selection(index, rows)
            result = await call(invoke, argument, threaded=width > 1 and not self.stream)
            writer = self.output.writer(group_key, metadata)
            first = None
            if width > 1 and self.stream and isinstance(result, AsyncIterator):
                first = await self.stream.prefetch(result, writer)
            return metadata, writer, result, first

        async def finish(metadata, writer, result, first):
            if not await self.deliver(writer, result, first) and (expand or self.scoped):
                self.empty({**metadata, b"tl.done": b"1"})

        count = 0
        if width == 1:
            for scope in scopes:
                await finish(*await start(count, scope))
                count += 1
            return count
        async with asyncio.TaskGroup() as tasks:
            pending = deque()
            for scope in scopes:
                if len(pending) == width:
                    await finish(*await pending.popleft())
                pending.append(tasks.create_task(start(count, scope)))
                count += 1
            while pending:
                await finish(*await pending.popleft())
        return count

    async def vectorize(self, parents, result, ready):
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
            return
        if not isinstance(result, list) or len(result) != len(parents):
            raise ValueError("batch requires exactly one result per input")
        if self.mode == "Single":
            self.aligned(result, parents.start, tagged=ready)
            return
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
                instances[key] = (restore(target, snapshot) if snapshot
                                  else construct(target, lambda: binder.bind(target, spec["constructor"])(0)))
            target = instances[key]
    invoke = binder.bind(target, spec["args"])
    scope = spec["scope"]
    keys = next(iter(scope.values())).get("keys", 0) if isinstance(scope, dict) else 0
    output = output_plan(module, op["outputs"], sock, keys, spec["key"])
    counts = dict.fromkeys(op["outputs"], 0)
    scoped = meta.get(b"tl.scoped") == b"1"
    write = Sender(sock, shared, counts, b"tl.sample" in meta)
    delivery = Delivery(output, spec["output"], write, scoped)
    hints = op.get("hints", {})
    row_count = binder.length("row", "row")
    vector_width = int(hints.get("batch", 1))
    concurrency = min(max(int(hints.get("concurrency", 1)), 1), 64)
    shape = compute["shape"]
    row_count = 1 if op.get("actors") and shape in ("Once", "Source") else row_count
    if shape in ("Map1To1", "Expand1ToN"):
        binder.validate_samples(row_count)
        # A physical vector can complete several logical input parents.
        completed = row_count
    failures = Failures(diagnostic) if b"tl.retain" in meta else None
    if delivery.stream:
        binder.before_pull = delivery.stream.flush
    try:
        if "batch" in hints and shape not in ("Map1To1", "Expand1ToN"):
            raise ValueError("only row operations can use batch")
        batches = binder.batches(row_count, vector_width)
        # A retried actor turn may abort before mutation; the node restores it.
        retry, aborted = op.get("resume") and "retries" in hints, None
        if "batch" in hints and op.get("actors"):
            await vector_transition(sock, target, invoke, batches, delivery.vectorize, retry)
        elif "batch" in hints:
            ready = b"tl.ready" in meta and vector_width <= 32
            concurrency = min(concurrency, 64 // vector_width) if ready else concurrency
            width = 1 if delivery.stream else concurrency
            await vectors(invoke, batches, failures, width, ready, delivery.vectorize)
        elif op.get("actors"):
            groups = collections(spec, binder) if shape in ("Reduce", "ManyToMany") else None
            completed = await transition(sock, target, invoke, row_count, delivery, retry, groups)
            binder.validate_samples(completed)
        elif shape == "Map1To1":
            await map_rows(target, invoke, delivery, meta, row_count, concurrency, failures)
        elif shape == "Expand1ToN":
            await delivery.ordered(invoke, ((None, {}, ()) for _ in range(row_count)), concurrency, True)
        elif shape in ("Reduce", "ManyToMany"):
            width = 1 if binder.more or spec["scope"] == "Global" else concurrency
            completed = await delivery.ordered(invoke, collections(spec, binder), width)
            binder.validate_samples(completed)
        elif shape in ("Once", "Source"):
            try:
                result = await call(invoke, Selection(0, {}))
            except Exception as exc:
                if shape != "Once":
                    raise
                send(sock, b"U", diagnostic(exc))
                return None
            completed = 1
            metadata = parent_meta(0) if scoped else {}
            if not await delivery.deliver(output.writer((), metadata), result) and scoped:
                delivery.empty({**metadata, b"tl.done": b"1"})
            binder.validate_samples(completed)
        else:
            raise ValueError(f"unknown compute shape {shape}")
    except Aborted as exc:
        aborted = exc
    finally:
        if delivery.stream:
            delivery.stream.close()
        if binder.positions:
            send(sock, b"K", json.dumps(sorted(binder.positions.items())).encode(), CONTROL)
    if aborted is not None:
        del instances[key]
        send(sock, b"A", aborted.state, CONTROL)
        send(sock, b"", diagnostic(aborted.__cause__))
        return None
    if failures:
        details = json.dumps(sorted(failures.items()), ensure_ascii=False).encode()
        send(sock, b"H", details, 65536)
        return None
    if resume and hasattr(target, "state_dict") and hasattr(target, "load_state_dict"):
        state = json.dumps(target.state_dict(), separators=(",", ":"), allow_nan=False).encode()
        delivery.empty({b"tl.state": state})
    return completion(completed, counts, write.finish())


def invoke(sock, loop, instances, op, batch, shared):
    with Scratch("tl-worker-") as temp:
        terminal = loop.run(dispatch(sock, op, batch, shared, temp, instances))
    if terminal is not None:
        send(sock, b"D", terminal, CONTROL)


def run_turn(sock, loop, instances, op):
    batch, shared = receive_batch(sock)
    if not {b"tl.blobs", b"tl.more"}.intersection(batch.schema.metadata or {}) and sock.recv(4096):
        raise ValueError("trailing worker input")
    invoke(sock, loop, instances, op, batch, shared)


def serve(sock, *, session=False):
    instances = {}
    sys.path.insert(0, os.getcwd())
    with asyncio.Runner() as loop:
        if session:
            op = json.loads(frame(sock, CONTROL))
            if isinstance(op, dict) and op.get("resume"):
                op["previous"] = frame(sock, CONTROL)
            while (turn := receive_turn(sock)) is not None:
                # Close this endpoint before taking another request. A late
                # write cannot become part of a later invocation's result.
                with turn:
                    try:
                        run_turn(turn, loop, instances, call_site(turn, op))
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
