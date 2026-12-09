"""Co-located in-worker generator loop driver (`__fg_loop__`).

Runs synchronous Python generator loop members in one process via cooperative pull pipes
(zero per-row Arrow IPC / Unix socket hops), flushing yielded rows in batches to `fg-node`.
"""

import base64
import collections
import dataclasses
import inspect
import json
import typing

import pyarrow as pa

from fieldgraph import codec
from fieldgraph.calls import load_op
from fieldgraph.link import Inbox, seed_all

BATCH = 16384


class _Pipe:
    __slots__ = ("cols", "q", "src", "step")

    def __init__(self, src: int, cols: list[str], step):
        self.q = collections.deque()
        self.src = src
        self.cols = cols
        self.step = step

    def __iter__(self):
        return self

    def __next__(self):
        q = self.q
        if q:
            return q.popleft()
        src, step = self.src, self.step
        while not q:
            if not step(src):
                if q:
                    return q.popleft()
                raise StopIteration
        return q.popleft()


def _project(row, cols: list[str]):
    if not cols:
        return row
    if len(cols) == 1:
        c = cols[0]
        return row[c] if type(row) is dict else getattr(row, c)
    return {c: (row[c] if type(row) is dict else getattr(row, c)) for c in cols}


def _flush(inbox: Inbox, idx: int, items: list) -> None:
    if not items:
        return
    kind = type(items[0])
    if kind is dict:
        from fieldgraph import _native

        if (fast := _native.encode_dicts(items, "builtins:dict")) is not None:
            inbox.send({"Yield": {"row": idx, "read": [idx]}}, fast)
            items.clear()
            return
    records = kind is dict or hasattr(items[0], "__dataclass_fields__")
    columns = codec.columns(items) if records else {"value": items}
    tag = {b"fg.type": codec.type_tag(kind).encode()}
    hints = typing.get_type_hints(kind) if dataclasses.is_dataclass(kind) else {}
    declared = {n: codec.declared(h, n) for n, h in hints.items()}
    inbox.reply({"Yield": {"row": idx, "read": [idx]}}, columns, tag, declared)
    items.clear()


def run_loop(inbox: Inbox, body: pa.RecordBatch) -> None:
    spec = json.loads(body.column("spec")[0].as_py())
    members = spec["members"]
    n = len(members)
    sinks: list[list[tuple[collections.deque, list[str]]]] = [[] for _ in range(n)]
    outs: list[list] = [[] for _ in range(n)]
    done = [False] * n
    active = [False] * n
    gens: list = [None] * n

    single_sink: list[collections.deque | None] = [None] * n

    def step(i: int) -> bool:
        if done[i] or active[i]:
            return False
        active[i] = True
        try:
            row = next(gens[i])
        except StopIteration:
            done[i] = True
            active[i] = False
            return False
        except BaseException:
            active[i] = False
            raise
        active[i] = False
        out = outs[i]
        out.append(row)
        sq = single_sink[i]
        if sq is not None:
            sq.append(row)
        else:
            for q, cols in sinks[i]:
                q.append(_project(row, cols) if cols else row)
        if len(out) >= BATCH:
            _flush(inbox, i, out)
        return True

    for i, m in enumerate(members):
        o = load_op(m["entry"])
        if o.is_class or not o.yields or inspect.isasyncgenfunction(o.fn):
            raise RuntimeError(f"co-located loop requires sync generator op, got {m['entry']}")
        raw_args = base64.b64decode(m["args"])
        arg_batch = pa.ipc.open_stream(raw_args).read_next_batch()
        cols = inbox.columns(arg_batch)
        cols.pop("__fg_seed", None)
        cols.pop("__fg_rank", None)
        kwargs = {k: v[0] for k, v in cols.items() if v}
        for s in m["streams"]:
            pipe = _Pipe(s["from"], s["columns"], step)
            sinks[s["from"]].append((pipe.q, s["columns"]))
            kwargs[s["param"]] = pipe
        seed_all(m["seed"])
        gens[i] = o.fn(**kwargs)

    for i in range(n):
        if len(sinks[i]) == 1 and not sinks[i][0][1]:
            single_sink[i] = sinks[i][0][0]

    progress = True
    while progress:
        progress = False
        for i in range(n):
            while not done[i] and step(i):
                progress = True

    for i in range(n):
        if outs[i]:
            _flush(inbox, i, outs[i])
    inbox.reply({"Return": {"row": 0, "read": []}}, {"value": [None]})
