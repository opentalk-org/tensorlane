import asyncio
import random

import pyarrow as pa
from test_worker_loop import serve

from fieldgraph import codec, link, worker
from fieldgraph.link import END

SRC = """
import dataclasses, random, typing
import fieldgraph as fg
@dataclasses.dataclass
class State:
    n: int
def twice(xs: typing.Iterator[int]): return [sum(xs), max(xs)]
def train(xs: typing.Iterator[int], state: State = None):
    n = state.n if state else 0
    for x in xs:
        n += x
        yield {"draw": random.random()}
        yield State(n)
        yield {"after": n}
train = fg.op(train, resume="state")
class Acc:
    def __init__(self, state: State = None): self.n = state.n if state else 0
    def add(self, k): self.n += k; return State(self.n) if k else None
acc = fg.op(Acc, resume="state")
"""


def inputs(*passes):
    return [
        ({"Input": {"param": "xs", "pass": i, "end": True}}, codec.encode({"value": v}))
        for i, v in enumerate(passes)
    ]


def test_each_iter_opens_a_pass(module):
    (got,) = serve(module(SRC), ("twice", {}, *inputs([1, 2], [3, 4])))
    assert got[:3] == [({"Pass": {"param": "xs"}}, None)] * 2 + [
        ({"Return": {"row": 0, "read": [3]}}, [[3, 4]])
    ]


def checkpoints(got):
    return [worker.state_value(b[0]["state"]) for m, b in got if "Checkpoint" in m]


def kinds(got):
    return [next(iter(x)) if isinstance(x, dict) else x for x, _ in got]


def test_checkpoint_is_the_last_yield_of_the_resume_type(module):
    m = module(SRC)
    (got,) = serve(m, ("train", {}, *inputs([1, 2])))
    assert kinds(got) == ["Pass", "Yield", "Checkpoint", "Yield", "Checkpoint", "Yield", "Return", "Mark"], (
        "a resume-type yield is state only, never a row"
    )
    assert checkpoints(got) == [m.State(1), m.State(3)], "a later dict yield does not replace it"
    reads = [next(iter(x.values()))["read"] for x, _ in got if {"Yield", "Checkpoint"} & set(x)]
    # rows consumed when each was sent (N-chain R6); the last yield went out after the end was read
    assert reads == [[1], [1], [2], [2], [3]], "an end read counts as one more read"
    yields = [b for x, b in got if "Yield" in x]
    assert yields[1] == [
        {"draw": None, "after": 1},
        {"draw": yields[1][1]["draw"], "after": None},
    ]
    sent, calls = (
        [],
        [
            ({"ActorCall": {"seq": i, "method": "add"}}, codec.encode({"k": [k]}))
            for i, k in enumerate((2, 0))
        ],
    )
    msgs = iter(
        [
            ({"Init": {"instance": "0b" * 16, "entry": f"{m.__name__}:acc", "seed": 3}}, None),
            *calls,
            (END, None),
            None,
        ]
    )
    asyncio.run(
        worker.serve_stream(lambda: next(msgs), lambda m, b=None: sent.append((m, b)))
    )  # an actor: its resume-type reply too
    assert kinds(sent) == ["Return", "Checkpoint", "Stats", "Return", "Stats", "Mark"], (
        "Stats ends each call (R10)"
    )


def test_worker_reseeds_at_each_closed_link(module):
    m = module(SRC)
    (fresh,) = serve(m, ("train", {}, *inputs([1, 2])), seed=5)
    draws = [r["draw"] for r in records(fresh) if r.get("draw") is not None]
    state = link.state_bytes(m.State(1))
    seed = link.link_seed("0" * 32, state)  # a restart after link 0 resumes its state after the reseed
    assert draws == [random.Random(5).random(), random.Random(seed).random()]
    (again,) = serve(m, ("train", {"__fg_resume": [state]}, *inputs([2])), seed=seed)
    assert [r for r in records(again) if r.get("draw")] == [{"draw": draws[1]}]
    assert checkpoints(again) == checkpoints(fresh)[1:], (
        "the restart draws and checkpoints as a fresh run did"
    )


def records(reply) -> list[dict]:
    """The dict records a reply's batches carry."""
    out = []
    for _, batch in reply:
        out += [r for r in batch or () if isinstance(r, dict)]
    return out


def test_a_stream_sends_its_yields_before_it_waits_for_more_input(module):
    # A live (follow) input may not come for long: yields held for a batch never showed up.
    m = module(
        "import typing\ndef double(xs: typing.Iterator[int]):\n    for x in xs:\n        yield {'y': 2 * x}\n"
    )
    sent, seen = [], []

    def msgs():
        yield {"Call": call(m, "double", ["xs"])}, codec.encode({})
        yield {"Input": {"param": "xs", "pass": 0, "end": False}}, codec.encode({"value": [1, 2]})
        seen.extend(yielded(sent))  # the worker waits for more input here
        yield {"Input": {"param": "xs", "pass": 0, "end": True}}, codec.encode({"value": [3]})
        yield None

    it = msgs()
    asyncio.run(worker.serve_stream(lambda: next(it), lambda m, b=None: sent.append((m, b))))
    assert seen == [{"y": 2}, {"y": 4}], "the first batch's yields went out before the wait"
    assert [r["y"] for r in yielded(sent)] == [2, 4, 6]


def yielded(sent) -> list[dict]:
    """The records of the `Yield` replies sent so far."""
    out = []
    for m, b in sent:
        out += codec.decode(b) if "Yield" in m else []
    return out


def test_a_slow_source_sends_each_yield_held_past_the_hold_time(module):
    # A never-ending source yielding a row per tick held its rows until 1024 of them.
    m = module(
        "import time\ndef ticks():\n    for i in range(3):\n        yield {'i': i}\n        time.sleep(0.1)\n"
    )
    (got,) = serve(m, ("ticks", {}))
    batches = [b for msg, b in got if "Yield" in msg]
    assert batches == [[{"i": 0}], [{"i": 1}], [{"i": 2}]], "one batch per tick, not one at the end"


def test_a_quick_source_sends_its_yields_in_one_batch(module):
    # Each Yield reply is a fragment whose _id run every later commit probes: 1024 per reply was
    # quadratic (200k rows of a stream took 6.6 s, 1.0 s at one reply per 64k).
    m = module("def many():\n    for i in range(5000):\n        yield {'i': i}\n")
    (got,) = serve(m, ("many", {}))
    assert [len(b) for msg, b in got if "Yield" in msg] == [5000]
    big = module("def big():\n    for i in range(10):\n        yield {'b': bytes(1 << 20)}\n")
    (got,) = serve(big, ("big", {}))
    assert [len(b) for msg, b in got if "Yield" in msg] == [4, 4, 2], "a batch also closes at YIELD_BYTES"


def test_a_per_row_call_over_a_stream_answers_each_row_in_a_batch(module):
    # A row op taking a stream (`below(t.x, s)`) answered `Return`s, which the node's row path refused.
    m = module("import typing\ndef below(x, xs: typing.Iterator[int]):\n    return sum(v < x for v in xs)\n")
    (got,) = serve(m, ("below", {"x": [2, 3]}, *inputs([1, 2, 3], [1, 2, 3])))
    assert [b for msg, b in got if msg == "Batch"] == [[1, 2]]
    assert not [msg for msg, _ in got if "Return" in msg]


def test_a_yielded_record_is_typed_by_its_dataclass_annotations(module):
    # A `dict[str, int]` field is a map, whatever keys each row has; it was inferred as a struct.
    m = module(
        "import dataclasses\n@dataclasses.dataclass\nclass Sums:\n    by_key: dict[str, int]\n"
        "def sums():\n    yield Sums({'a': 1})\n"
    )
    sent = []
    msgs = iter([({"Call": call(m, "sums", [])}, codec.encode({})), None])
    asyncio.run(worker.serve_stream(lambda: next(msgs), lambda msg, b=None: sent.append((msg, b))))
    [batch] = [b for msg, b in sent if "Yield" in msg]
    assert pa.types.is_map(batch.schema.field("by_key").type), batch.schema


def call(m, name: str, streams: list[str]) -> dict:
    meta = {"op_key": "07" * 16, "seed": 1, "lang": "python", "instance": None, "method": None, "tmpdir": ""}
    return {**meta, "call_key": "0" * 32, "entry": f"{m.__name__}:{name}", "streams": streams, "batch": False}


def test_a_stream_call_ends_saying_whether_it_read_its_end(module):
    # A generator returning None sent no Return: the node kept its last checkpoint's read, never
    # counted the end it read, and an append then hit instead of continuing the chain.
    m = module(
        SRC
        + "def first(xs: typing.Iterator[int]):\n    for x in xs:\n        yield {'x': x}\n        return\n"
    )
    (done,) = serve(m, ("train", {}, *inputs([1, 2])))
    (early,) = serve(m, ("first", {}, *inputs([1, 2])))

    def ended(got):
        return [x["Return"]["read"] for x, _ in got if "Return" in x]

    assert ended(done) == [[3]], "it read its 2 rows and its end"
    assert ended(early) == [[1]], "it stopped before its end"
