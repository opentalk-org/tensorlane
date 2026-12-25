"""Partition one finite set of Arrow inputs into logical calls."""

from dataclasses import dataclass
from itertools import islice
import asyncio
from copy import deepcopy
import inspect
import json
from tensorlane_native import FRAME_ROWS


@dataclass(frozen=True)
class Selection:
    ordinal: int
    rows: dict


def collections(spec, inputs):
    """Supply independent row positions per domain. Nothing pads a missing group."""
    keyed = inputs.more and "Keyed" in spec["scope"]
    lengths = {}
    for slot, arg in spec["args"].items():
        source = arg.get("Input")
        if not source or source["delivery"] not in ("List", "Iterator"):
            continue
        domain = source["domain"]
        length = inputs.length(domain, slot)
        if slot in inputs.more:
            if not keyed:
                # A global cursor checks alignment against closed inputs at EOF.
                lengths.setdefault(domain, inputs.completed.get(domain, length))
                continue
            if length or domain in inputs.completed:
                raise ValueError("expected empty iterators for the live domain")
            # Preserve the first key's representation (including -0.0) in
            # domain order, even when later lists arrive already materialized.
            length = inputs.lengths.get(domain, inputs.batch.num_rows)
            if length not in (0, 1):
                raise ValueError("expected one key across all iterator domains")
        if lengths.setdefault(domain, length) != length:
            raise ValueError("misaligned input columns")
    if keyed:
        # Aligned cursors share one key marker. A closed list can supply
        # that first key itself, or contain zero or more matching rows.
        markers = sum(n for domain, n in lengths.items() if domain not in inputs.completed)
        if markers > 1 or not any(lengths.values()):
            raise ValueError("expected one key across all iterator domains")
    if not lengths:
        raise ValueError("missing collection input")
    order = (inputs.batch.schema.metadata or {}).get(b"tl.domains")
    if order is not None:
        domains = json.loads(order)
        if (type(domains) is not list or len(domains) != len(lengths)
                or any(type(d) is not str for d in domains) or set(domains) != lengths.keys()):
            raise ValueError("invalid collection domain order")
        lengths = {domain: lengths[domain] for domain in domains}
    positions = {domain: range(n) for domain, n in lengths.items()}
    encoded = (inputs.batch.schema.metadata or {}).get(b"tl.order")
    scope = spec["scope"]
    if encoded is None:
        groups = _scopes(scope, inputs, positions)
        if keyed and inputs.completed:
            group = next(groups, None)
            if group is None or next(groups, None) is not None:
                raise ValueError("expected one key across live and closed domains")
            yield group
        else:
            yield from groups
        return
    replay = json.loads(encoded)
    if (spec["order"] != "Ready" or inputs.more or not isinstance(replay, dict)
            or not replay.keys() <= lengths.keys()):
        raise ValueError("invalid delivery order for this call")
    # Assign key, window and rank in logical input order. Restrict each
    # delivery permutation to those members, once for all aligned projections.
    priorities = {}
    for domain, order in replay.items():
        n = lengths[domain]
        if not isinstance(order, list) or len(order) != n:
            raise ValueError("invalid delivery order for domain")
        priority = [None] * n
        for index, row in enumerate(order):
            if type(row) is not int or not 0 <= row < n or priority[row] is not None:
                raise ValueError("invalid delivery order for domain")
            priority[row] = index
        priorities[domain] = priority
    if scope == "Global":
        yield positions | replay, {}, ()
        return
    for members, meta, key in _scopes(scope, inputs, positions):
        for domain, priority in priorities.items():
            members[domain] = sorted(members[domain], key=priority.__getitem__)
        yield members, meta, key


def _scopes(scope, inputs, positions):
    if scope == "Global":
        yield positions, {}, ()
        return

    kind, options = next(iter(scope.items()))
    if kind in ("Window", "Ranks") and len(positions) != 1:
        raise ValueError("partitioning requires one domain")
    if kind == "Ranks":
        if options.get("assignment") != "RoundRobinV1":
            raise ValueError("unsupported rank assignment")
        domain, = positions
        if b"tl.single_rank" in (inputs.batch.schema.metadata or {}):
            yield positions, {}, ()
            return
        count = options["count"]
        for rank in range(count):
            yield {domain: positions[domain][rank::count]}, {b"tl.rank": str(rank).encode()}, ()
        return

    count = options.get("count")
    if not options["keys"]:
        domain, = positions
        for start in range(0, len(positions[domain]), count):
            rows = positions[domain][start:start + count]
            yield {domain: rows}, {b"tl.window": str(start // count).encode()}, ()
        return

    for key, members in inputs.data.groups(positions, options["keys"]):
        meta = {b"tl.group": json.dumps(key, default=str, allow_nan=False).encode()}
        if not count:
            yield members, meta, key
            continue
        domain, = positions
        rows = members[domain]
        for start in range(0, len(rows), count):
            yield {domain: rows[start:start + count]}, {**meta, b"tl.window": str(start // count).encode()}, key


def _snapshot(fn, index):
    # A worker may recycle its return object on the next call.
    item = fn(index)
    return item if inspect.isawaitable(item) else deepcopy(item)


async def call(fn, index, *, threaded=False):
    value = await asyncio.to_thread(_snapshot, fn, index) if threaded else fn(index)
    if inspect.isawaitable(value):
        value = await value
        if threaded:
            value = deepcopy(value)
    return value


def parent_meta(parent):
    return {b"tl.parent": str(parent).encode()}


class Failures(dict):
    """Retain bounded, redacted messages instead of traceback objects."""

    def __init__(self, diagnostic):
        super().__init__()
        self.diagnostic = diagnostic
        self.remaining = 65536

    def __call__(self, index, error):
        message = self.diagnostic(error)
        self.remaining -= len(message)
        if self.remaining < 0:
            raise ValueError("map errors exceed the diagnostic limit")
        self[index] = message.decode()


async def vectors(invoke, batches, report, concurrency, ready, emit):
    # Split an unsuccessful physical call only before its first emission.
    # Limit the retained results to one bounded set of independent calls.
    failed = object()

    async def apply(parents):
        try:
            result = await call(invoke, parents, threaded=concurrency > 1)
        except Exception as exc:
            if report is None and not isinstance(exc, MemoryError):
                raise
            if len(parents) == 1:
                if report is None:
                    raise
                report(parents.start, exc)
            result = failed
        return parents, result

    async def finish(parents, result, held=None):
        if result is not failed:
            if held is None:
                await emit(parents, result, ready)
            else:
                # A worker may recycle its return object on the next call.
                held.append((parents, deepcopy(result)))
            return
        if len(parents) == 1:
            return
        # Rows sent before a sibling stalls would turn its timeout from an
        # ordinary failed attempt into a broken reply. Send them at the end.
        pieces = [] if held is None and report is not None else held
        middle = len(parents) // 2
        for piece in (parents[:middle], parents[middle:]):
            await finish(*await apply(piece), pieces)
        if held is None:
            for piece in pieces or ():
                await emit(*piece, ready)

    while group := list(islice(batches, concurrency)):
        if len(group) == 1:
            await finish(*await apply(group[0]))
            continue
        async with asyncio.TaskGroup() as tasks:
            calls = [tasks.create_task(apply(batch)) for batch in group]
            for task in (asyncio.as_completed(calls) if ready else calls):
                await finish(*await task)


async def map_rows(target, invoke, delivery, meta, row_count, concurrency, report):
    output = delivery.output
    sync = not (inspect.iscoroutinefunction(target) or inspect.iscoroutinefunction(target.__call__))
    ready = concurrency > 1 and meta.get(b"tl.ready") == b"1"
    # The writer records signed one-byte reorder deltas. Bound outstanding
    # ordinals even when the first row is slower than all other calls.
    width = 64 if ready else FRAME_ROWS
    for start in range(0, row_count, width):
        end = min(start + width, row_count)
        if sync and concurrency == 1 and not output.alternatives:
            writer = output.writer((), {})
            pending = invoke.map(writer, start, end, delivery.emit, report)
            if pending is None:
                delivery.emit(writer)
                continue
            i, value = pending
            try:
                value = await value
            except Exception as exc:
                if report is None:
                    raise
                report(i, exc)
            else:
                writer.push(value)
            delivery.emit(writer)
            start, sync = i + 1, False
        rows = [] if ready else [None] * (end - start)
        indices = iter(range(start, end))

        async def run():
            # The event loop hands out each index once. A slow call
            # only occupies its own slot, even in input order.
            for i in indices:
                try:
                    result = await call(invoke, i, threaded=sync and concurrency > 1)
                except Exception as exc:
                    if report is None:
                        raise
                    report(i, exc)
                    continue
                if ready:
                    await delivery.deliver(output.writer((), parent_meta(i)), result)
                else:
                    rows[i - start] = result if sync and concurrency > 1 else deepcopy(result)

        if concurrency == 1:
            await run()
        else:
            async with asyncio.TaskGroup() as tasks:
                for _ in range(min(end - start, concurrency)):
                    tasks.create_task(run())
        if report:
            rows = [value for i, value in enumerate(rows, start) if i not in report]
        if rows:
            delivery.aligned(rows, start)
