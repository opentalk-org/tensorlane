"""Partition one finite set of Arrow inputs into logical calls."""

from dataclasses import dataclass
import json


@dataclass(frozen=True)
class Selection:
    ordinal: int
    rows: dict


def collections(spec, inputs):
    """Supply independent row positions per domain. Nothing pads a missing group."""
    lengths = {}
    for slot, arg in spec["args"].items():
        source = arg.get("Input")
        if not source or source["delivery"] not in ("List", "Iterator"):
            continue
        domain = source["domain"]
        length = inputs.length(domain, slot)
        if slot in inputs.more:
            # Only the first page is present. Alignment is checked at EOF.
            continue
        if lengths.setdefault(domain, length) != length:
            raise ValueError("misaligned input columns")
    for slot in inputs.more:
        domain = spec["args"][slot]["Input"]["domain"]
        n = inputs.length(domain, slot)
        if "Keyed" in spec["scope"]:
            # The one-row header identifies this key. Its value projection
            # is empty until the iterator first requests a page.
            if lengths or len(inputs.more) != 1 or n or inputs.batch.num_rows != 1:
                raise ValueError("expected one key and one empty iterator")
            n = 1
        lengths.setdefault(domain, n)
    if not lengths:
        raise ValueError("missing collection input")
    # A recorded ready order permutes a domain once, including its keys.
    # Without a replay trace the caller supplies the rows in delivery order.
    replay = json.loads((inputs.batch.schema.metadata or {}).get(b"tl.order", b"{}"))
    if replay and (spec["order"] != "Ready" or inputs.more or not replay.keys() <= lengths.keys()):
        raise ValueError("invalid delivery order for this call")
    positions = {}
    for domain, n in lengths.items():
        if domain in replay:
            order = replay[domain]
            if any(type(i) is not int for i in order) or len(order) != n or set(order) != set(range(n)):
                raise ValueError("invalid delivery order for domain")
            positions[domain] = order
        else:
            positions[domain] = range(n)
    scope = spec["scope"]
    if scope == "Global":
        yield positions, {}, ()
        return

    kind, options = next(iter(scope.items()))
    if kind in ("Window", "Ranks") and len(lengths) != 1:
        raise ValueError("partitioning requires one domain")
    if kind == "Ranks":
        if options.get("assignment") != "RoundRobinV1":
            raise ValueError("unsupported rank assignment")
        domain, = lengths
        count = options["count"]
        for rank in range(count):
            yield {domain: positions[domain][rank::count]}, {b"tl.rank": str(rank).encode()}, ()
        return

    count = options.get("count")
    if not options["keys"]:
        domain, = lengths
        for start in range(0, lengths[domain], count):
            rows = positions[domain][start:start + count]
            yield {domain: rows}, {b"tl.window": str(start // count).encode()}, ()
        return

    for key, members in inputs.data.groups(positions, options["keys"]):
        meta = {b"tl.group": json.dumps(key, default=str, allow_nan=False).encode()}
        if not count:
            yield members, meta, key
            continue
        domain, = lengths
        rows = members[domain]
        for start in range(0, len(rows), count):
            yield {domain: rows[start:start + count]}, {**meta, b"tl.window": str(start // count).encode()}, key
