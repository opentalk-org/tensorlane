import asyncio
import json
import random
import subprocess
import sys

import numpy as np
from conftest import KEYS, WIRE

from fieldgraph import codec, walker, worker

SRC = """
import asyncio, random, typing
import fieldgraph as fg
def double(x): return x * 2
def explode(x): yield from range(x)
def total(xs: typing.Iterator[int]): return sum(xs)
def fail(x): raise ValueError(f"x is {x}")
class Odd(Exception):
    def __init__(self, a, b): super().__init__(a, b)
    __str__ = None
def odd(x): raise Odd(x, x)
async def slow(x): await asyncio.sleep(0); print("out", x); return x
draw = fg.op(lambda x: [random.random()] * len(x), name="draw", batch=fg.Batch())
"""
END = ({"Mark": "End"}, None)


def serve(m, *calls, seed=1):
    """Serves `(name, args, *stream messages)` calls concurrently; returns their replies' values."""
    meta = {"op_key": "07" * 16, "seed": seed, "lang": "python"}
    msgs = [iter([worker.encode({"Call": {**meta, "call_key": f"{i:032x}", "entry": f"{m.__name__}:{name}"}},
                                codec.encode(args)), *rest]) for i, (name, args, *rest) in enumerate(calls)]  # fmt: skip
    sent = [[] for _ in calls]
    streams = iter([(lambda c=c: next(c), s.append) for c, s in zip(msgs, sent, strict=True)])
    asyncio.run(worker.serve(lambda: next(streams, None)))
    return [[(m, b and [r["value"] for r in codec.decode(b)]) for m, b in map(worker.decode, s)] for s in sent]  # fmt: skip


def test_one_call_stream_per_op_shape(module):
    rows = [worker.encode("Batch", codec.encode({"value": [1, 2]})), worker.encode(END[0])]
    got = serve(module(SRC), ("double", {"x": [1, 2]}), ("explode", {"x": [3]}), ("total", {}, *rows))
    assert got == [[("Batch", [2, 4]), END], [("Batch", [0, 1, 2]), END], [("Batch", [3]), END]]


def test_exceptions_cross_with_type_message_and_traceback(module, capfd):
    batch = codec.encode({"x": [1, None]})
    for line in (WIRE / "messages.jsonl").read_text().splitlines():  # golden metas of fg-model wire.rs
        meta = json.loads(line)
        data = worker.encode(meta, batch if meta == "Batch" or {"Call", "Rows"} & set(meta) else None)
        assert data[4 : 4 + len(line)] == line.encode() and len(data) >= 64
        assert worker.decode(data)[0] == meta
    assert worker.decode(worker.encode("Batch", batch))[1].equals(batch)
    m = module(SRC)
    ((err, _),), ((odd, _),) = serve(m, ("fail", {"x": [3]}), ("odd", {"x": [1]}))
    e, o = err["Error"], odd["Error"]
    assert (e["type_name"], e["message"]) == ("ValueError", "x is 3") and "raise ValueError" in e["traceback"]
    assert o["type_name"] == f"{m.__name__}.Odd" and "Odd" in o["message"], "an unprintable one: text"
    assert isinstance(worker.remote_error(**e), ValueError)
    assert isinstance(worker.remote_error(**o), RuntimeError)
    code = "from fieldgraph import worker; worker.detach_stdin(); import sys; print(repr(sys.stdin.read()))"
    out = subprocess.run([sys.executable, "-c", code], input=b"data", capture_output=True, check=True)
    assert out.stdout == b"''\n"
    capfd.readouterr()
    serve(m, ("slow", {"x": [0]}), ("slow", {"x": [1]}))
    marks = [line for line in capfd.readouterr().out.splitlines() if line.startswith("\x1ffg")]
    assert sorted(marks) == sorted(f"\x1ffg {i:032x} {e}" for i in (0, 1) for e in ("start", "end"))


def test_worker_seeds_generators_from_the_call_seed(module, tmp_path, monkeypatch):
    assert all(walker.seed(bytes.fromhex(x["seed"]["key"])) == x["seed_value"] for x in KEYS if "seed" in x)
    (tmp_path / "torch.py").write_text("seeds = []\nclass Tensor: ...\ndef manual_seed(s):\n    seeds.append(s)\n")  # fmt: skip
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setattr(sys, "meta_path", list(sys.meta_path))
    worker.seed_all(seed := 2**40 + 7)
    assert "torch" not in sys.modules, "seeded only once imported"
    drawn = random.random(), np.random.random()
    random.seed(seed), np.random.seed(seed % 2**32)
    assert drawn == (random.random(), np.random.random())
    assert __import__("torch").seeds == [seed], "a module imported later is seeded at import"
    m = module(SRC)
    ((_, values), _) = serve(m, (m.draw.entry.split(":")[1], {"x": [1, 2, 3]}), seed=seed)[0]
    assert values == [random.Random(seed).random()] * 3, "a Batch call takes its first row's seed"
