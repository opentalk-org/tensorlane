import asyncio
import json
import os
import random
import subprocess
import sys
import tempfile

import numpy as np
from conftest import KEYS, WIRE

from fieldgraph import codec, link, walker, worker

SRC = """
import asyncio, random, typing
import fieldgraph as fg
def double(x): return x * 2
def explode(x): yield from range(x)
def total(xs: typing.Iterator[int]): return sum(xs)
def fail(x): raise ValueError(f"x is {x}")
def picky(x):
    if x == 2: raise ValueError("two")
    return random.random()
class Odd(Exception):
    def __init__(self, a, b): super().__init__(a, b)
    __str__ = None
def odd(x): raise Odd(x, x)
async def slow(x): await asyncio.sleep(0); print("out", x); return x
draw = fg.op(lambda x: [random.random()] * len(x), name="draw", batch=fg.Batch())
"""
END = ({"Mark": "End"}, None)


def serve(m, *calls, seed=1, tmp=""):
    """Serves `(name, args, *stream messages)` calls concurrently; returns their replies but Stats.
    With `tmp`, call `i` runs with TMPDIR `<tmp>/<i>`."""
    meta = {
        "op_key": "07" * 16,
        "seed": seed,
        "lang": "python",
        "instance": None,
        "method": None,
        "tmpdir": "",
    }
    msgs = [
        iter(
            [
                (
                    {
                        "Call": {
                            **meta,
                            "call_key": f"{i:032x}",
                            "entry": f"{m.__name__}:{name}",
                            "streams": ["xs"] * bool(rest),
                            "batch": getattr(getattr(m, name, None), "batch", None) is not None,
                            "tmpdir": tmp and f"{tmp}/{i}",
                        }
                    },
                    codec.encode(args),
                ),
                *rest,
                None,
            ]
        )
        for i, (name, args, *rest) in enumerate(calls)
    ]
    sent = [[] for _ in calls]
    streams = iter(
        [
            (lambda c=c: next(c), lambda m, b=None, s=s: s.append((m, b)))
            for c, s in zip(msgs, sent, strict=True)
        ]
    )
    asyncio.run(worker.serve(lambda: next(streams, None)))
    replies = []
    for s in sent:
        replies.append([(m, b and values(b)) for m, b in s])
    assert all("Error" in r[-1][0] or (r[-1] == END and "Stats" in r[-2][0]) for r in replies)
    out = []
    for r in replies:
        out.append([x for x in r if "Stats" not in x[0]])
    return out


def values(batch) -> list:
    """A reply batch's values; a failed row stays whole, a parent's yield is `(parent, value)`."""
    tag = lambda r: (r["__fg_row"], r["value"]) if "__fg_row" in r else r.get("value", r)
    return [r if "__fg_error" in r else tag(r) for r in codec.decode(batch)]


def test_a_call_of_parents_sends_their_yields_together(module):
    # One message for the yields of many parents (not one per parent); a parent yielding nothing
    # ends when a later one yields.
    got = serve(module(SRC), ("explode", {"x": [2, 0, 3], "__fg_seed": [1, 2, 3]}))[0]
    assert got == [({"Yield": {"row": 0, "read": []}}, [(0, 0), (0, 1), (2, 0), (2, 1), (2, 2)]), END]


def test_one_call_stream_per_op_shape(module):
    rows = [
        ({"Input": {"param": "xs", "pass": 0, "end": e}}, codec.encode({"value": v}))
        for v, e in (([1, 2], False), ([4], True))
    ]
    got = serve(module(SRC), ("double", {"x": [1, 2]}), ("explode", {"x": [3]}), ("total", {}, *rows))
    assert got[:2] == [[("Batch", [2, 4]), END], [({"Yield": {"row": 0, "read": []}}, [0, 1, 2]), END]]
    assert got[2] == [({"Pass": {"param": "xs"}}, None), ({"Return": {"row": 0, "read": [4]}}, [7]), END]


def test_exceptions_cross_with_type_message_and_traceback(module, capfd):
    for line in (WIRE / "messages.jsonl").read_text().splitlines():  # golden metas of fg-model wire.rs
        assert link.meta_json(json.loads(line)) == line, "a meta as the native CallStream parses it"
    assert link.meta_json({"é": 1}) == '{"é":1}'
    m = module(SRC)
    ((err, _),), ((odd, _),) = serve(m, ("fail", {"x": [3]}), ("odd", {"x": [1]}))
    e, o = err["Error"], odd["Error"]
    assert (e["type_name"], e["message"]) == ("ValueError", "x is 3") and "raise ValueError" in e["traceback"]
    assert o["type_name"] == f"{m.__name__}.Odd" and "Odd" in o["message"], "an unprintable one: text"
    assert isinstance(worker.remote_error(**e), ValueError) and isinstance(
        worker.remote_error(**o), RuntimeError
    )
    code = "from fieldgraph import worker; worker.detach_stdin(); import sys; print(repr(sys.stdin.read()))"
    assert (
        subprocess.run([sys.executable, "-c", code], input=b"data", capture_output=True, check=True).stdout
        == b"''\n"
    )
    capfd.readouterr()
    serve(m, ("slow", {"x": [0]}), ("slow", {"x": [1]}))
    marks = [line for line in capfd.readouterr().out.splitlines() if line.startswith("\x1ffg")]
    want = []
    for i in (0, 1):
        want += [f"\x1ffg {i:032x} start", f"\x1ffg {i:032x} end"]
    assert sorted(marks) == sorted(want)


def test_worker_seeds_generators_from_the_call_seed(module, tmp_path, monkeypatch):
    assert all(walker.seed(bytes.fromhex(x["seed"]["key"])) == x["seed_value"] for x in KEYS if "seed" in x)
    (tmp_path / "torch.py").write_text(
        "seeds = []\nclass Tensor: ...\ndef manual_seed(s):\n    seeds.append(s)\n"
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setattr(sys, "meta_path", list(sys.meta_path))
    monkeypatch.delitem(sys.modules, "torch", raising=False)  # another test may have imported the real one
    monkeypatch.setattr(link, "SEEDS", [s for s in link.SEEDS if s is not link._PENDING.get("torch")])
    monkeypatch.delitem(link._PENDING, "torch", raising=False)  # and seeded it
    worker.seed_all(seed := 2**40 + 7)
    assert "torch" not in sys.modules, "seeded only once imported"
    drawn = random.random(), np.random.random()
    random.seed(seed), np.random.seed(seed % 2**32)
    assert drawn == (random.random(), np.random.random())
    assert __import__("torch").seeds == [seed], "a module imported later is seeded at import"
    m = module(SRC)
    ((_, values), _) = serve(m, (m.draw.entry.split(":")[1], {"x": [1, 2, 3]}), seed=seed)[0]
    assert values == [random.Random(seed).random()] * 3, "a Batch call takes its first row's seed"


def test_random_and_numpy_are_seeded_only_once_a_row_draws(monkeypatch):
    # Seeding costs more than a small row, and numpy is always imported: a row that draws pays nothing.
    seeded = []
    monkeypatch.setattr(random, "seed", lambda *a, **k: seeded.append(a))
    monkeypatch.setattr(random.Random, "seed", lambda self, *a, **k: seeded.append(a))
    monkeypatch.setattr(np.random, "seed", lambda *a, **k: seeded.append(a))
    for s in range(100):
        worker.seed_all(s)
    assert seeded == [], "no row drew"
    monkeypatch.undo()
    worker.seed_all(2**40 + 7)
    assert np.random.random() == np.random.RandomState(7).random()
    worker.seed_all(2**40 + 7)
    assert np.random.mtrand._rand.random() == np.random.RandomState(7).random(), "used as an object"
    worker.seed_all(7)
    drawn = random.random(), random.randrange(10**9), random.choice(range(100)), random.randbytes(4)
    r = random.Random(7)
    assert drawn == (r.random(), r.randrange(10**9), r.choice(range(100)), r.randbytes(4))
    worker.seed_all(7)
    assert random.getstate() == random.Random(7).getstate()


def test_a_call_over_rows_seeds_each_row_and_fails_rows_alone(module):
    ((batch, rows), end) = serve(module(SRC), ("picky", {"x": [1, 2, 1], "__fg_seed": [5, 6, 5]}))[0]
    assert (batch, end) == ("Batch", END)
    assert rows[0]["value"] == rows[2]["value"] == random.Random(5).random(), "each row seeded on its own"
    assert rows[1]["value"] is None and json.loads(rows[1]["__fg_error"])["message"] == "two"
    assert (rows[0]["__fg_error"], rows[2]["__fg_error"]) == (None, None)


def test_concurrent_calls_each_keep_their_own_tmpdir(module, tmp_path):
    m = module(
        "import asyncio, tempfile\n"
        "import fieldgraph as fg\n"
        "seen, made = [], []\n"
        "async def where(x):\n"
        "    seen.append(tempfile.gettempdir())\n"
        "    while len(seen) < 2 or len(made) < x:  # both run; call 1 makes its dir after call 0 did\n"
        "        await asyncio.sleep(0)\n"
        "    made.append(tempfile.mkdtemp())\n"
        "    return made[-1]\n"
        "where = fg.op(where, concurrency=2)  # both calls run at once\n"
    )
    (tmp_path / "0").mkdir(), (tmp_path / "1").mkdir()  # the node makes each call's directory
    before = (os.environ.get("TMPDIR"), tempfile.tempdir, tempfile.gettempdir())
    got = serve(m, ("where", {"x": [0]}), ("where", {"x": [1]}), tmp=str(tmp_path))
    assert sorted(m.seen) == [f"{tmp_path}/0", f"{tmp_path}/1"]
    for i, reply in enumerate(got):
        assert reply[0][1][0].startswith(f"{tmp_path}/{i}/"), "a call's temp files go in its own TMPDIR"
    assert (os.environ.get("TMPDIR"), tempfile.tempdir, tempfile.gettempdir()) == before, (
        "no process-wide change"
    )


def test_sync_calls_each_get_a_thread_so_none_waits_for_a_blocked_one(module):
    # A `by=` call keeps up to 64 bucket calls open on one process, each blocked in its reads:
    # on asyncio's default pool (at most 32 threads) the later ones never started.
    m = module(
        "import threading, typing\nmet = threading.Barrier(40, timeout=10)\n"
        "def meet(xs: typing.Iterator[int]):\n    met.wait()\n    return sum(xs)\n"
    )
    row = lambda i: ({"Input": {"param": "xs", "pass": 0, "end": True}}, codec.encode({"value": [i]}))
    got = serve(m, *[("meet", {}, row(i)) for i in range(40)])
    assert [reply[-2][1] for reply in got] == [[i] for i in range(40)], "all 40 met while blocked"


def test_a_row_running_long_sends_the_rows_before_it_first(module):
    # Every 25 ms the rows finished so far go ahead: the node commits them while a row runs. Past
    # 200 ms the running row gives up the rows after it (`Gave`), which it never starts.
    m = module("import time\ndef nap(x):\n    if x == 2:\n        time.sleep(0.3)\n    return x\n")
    seeds = {"__fg_seed": [1, 2, 3]}
    got = serve(m, ("nap", {"x": [1, 2, 3], **seeds}))[0]
    assert got == [("Batch", [1]), ({"Gave": 2}, None), ("Batch", [2]), END]
    assert serve(m, ("nap", {"x": [1, 3], "__fg_seed": [1, 3]}))[0] == [("Batch", [1, 3]), END], (
        "quick rows: one reply"
    )


def test_a_call_of_constants_only_returns_its_value(module):
    # A value reading no table (`fg.op(seven)()`) is a chain call: its return is the value.
    m = module("def seven():\n    return 7\n")
    assert serve(m, ("seven", {}))[0][0] == ({"Return": {"row": 0, "read": []}}, [7])


def test_blob_streaming_read_ahead_grows_and_seek_resets(tmp_path):
    from fieldgraph.blob import MAX_AHEAD, READ_AHEAD, Blob

    data, fetches = bytes(range(256)) * (8 * 1024 * 4), []  # 8 MiB

    def fetch(_h, _at, start, end):
        fetches.append(end - start)
        return data[start:end], len(data)

    b = Blob.at(str(tmp_path), "h", None, "f.bin", fetch)
    with b.open("rb") as h:
        while h.read(READ_AHEAD):
            pass
    assert fetches[0] == READ_AHEAD and max(fetches) > READ_AHEAD and max(fetches) <= MAX_AHEAD
    fetches.clear()
    with b.open("rb") as h:
        h.seek(4 << 20)
        h.read(16)
    assert fetches == [READ_AHEAD], "a random seek stays within READ_AHEAD"
