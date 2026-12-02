import time

import pytest

import fieldgraph as fg
from fieldgraph import codec


class Counter:
    def __init__(self, start: int = 0):
        self.n = start

    def add(self, k, *, times=1):
        self.n += k * times
        return self.n

    @staticmethod
    def zero(x):
        return 0

    @classmethod
    def make(cls, a):
        return a

    def _hidden(self): ...


class Gen(Counter):
    def walk(self):
        yield 1


class Stops(Counter):
    def stop(self): ...


class Enters(Counter):
    def __enter__(self): ...


def plain(x):
    return x


@pytest.fixture
def p():
    p, p.calls, reply = fg.Project("p", None), [], codec.encode({"value": [7]})
    future = type("F", (), {"result": lambda self, timeout=None: reply})()
    p._conn._rt = type(
        "Rt",
        (),
        {
            "actor_call": lambda self, *a: p.calls.append(a) or future,
            "actor_stop": lambda self, n: p.calls.append(("stop", n)),
        },
    )()
    return p


def test_actor_definition_rules(p):
    bad = {
        TypeError: [fg.op(plain)],
        ValueError: [fg.op(Gen), fg.op(Stops), fg.op(Enters), fg.op(Counter, batch=fg.Batch())],
    }
    for error, ops in bad.items():
        for op in ops:
            pytest.raises(error, p.actor, "a", op)
    a = p.actor("c", fg.op(Counter))
    [pytest.raises(AttributeError, getattr, a, name) for name in ("nope", "_hidden", "n")]
    a.stop()
    assert p.calls == [], "stopping an unopened actor is a no-op"
    pytest.raises(TypeError, a.add, 1, 2), pytest.raises(TypeError, a.zero)
    future = a.add(2, times=3)
    (name, ir, method, args, idle, blobs, workers) = p.calls[0]
    assert (name, method, idle, args.to_pylist()) == ("c", "add", 600, [{"k": 2, "times": 3}]), (
        "bound without self"
    )
    assert (
        b'"Actor":"c"' in ir and len(blobs) == 1 and workers == [] and future.result() == 7 == future.result()
    )
    assert a.zero(1) and a.make(2)
    deadline = time.monotonic() + 5  # a batch goes 1 ms after its first call
    while len(p.calls) < 3 and time.monotonic() < deadline:
        time.sleep(0.001)
    assert [c[3].schema.names for c in p.calls[1:]] == [["x"], ["a"]]
    with a:
        pass
    assert p.calls[-1] == ("stop", "c")
