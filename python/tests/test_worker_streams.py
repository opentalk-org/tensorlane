import random

from test_worker_loop import serve

from fieldgraph import codec, worker
from fieldgraph.link import encode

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
"""


def inputs(*passes):
    return [encode({"Input": {"param": "xs", "pass": i, "end": True}}, codec.encode({"value": v})) for i, v in enumerate(passes)]  # fmt: skip


def test_each_iter_opens_a_pass(module):
    (got,) = serve(module(SRC), ("twice", {}, *inputs([1, 2], [3, 4])))
    assert got[:3] == [({"Pass": {"param": "xs"}}, None)] * 2 + [({"Return": {"row": 0}}, [[3, 4]])]


def checkpoints(got):
    return [worker.state_value(b[0]["state"]) for m, b in got if "Checkpoint" in m]


def test_checkpoint_is_the_last_yield_of_the_resume_type(module):
    m = module(SRC)
    (got,) = serve(m, ("train", {}, *inputs([1, 2])))
    kinds = [next(iter(x)) if isinstance(x, dict) else x for x, _ in got]
    assert kinds == ["Pass", "Yield", "Yield", "Checkpoint", "Yield", "Yield", "Checkpoint", "Yield", "Mark"]
    assert checkpoints(got) == [m.State(1), m.State(3)], "a later dict yield does not replace it"
    yields = [b for x, b in got if "Yield" in x]
    assert yields[1] == [{"n": 1}] and yields[2] == [{"draw": None, "after": 1}, {"draw": yields[2][1]["draw"], "after": None}]  # fmt: skip


def test_worker_reseeds_at_each_closed_link(module):
    m = module(SRC)
    (fresh,) = serve(m, ("train", {}, *inputs([1, 2])), seed=5)
    draws = [r["draw"] for _, b in fresh if b for r in b if isinstance(r, dict) and r.get("draw") is not None]
    state = worker.state_bytes(m.State(1))
    seed = worker.link_seed("0" * 32, state)  # a restart after link 0 resumes its state after the reseed
    assert draws == [random.Random(5).random(), random.Random(seed).random()]
    (again,) = serve(m, ("train", {"__fg_resume": [state]}, *inputs([2])), seed=seed)
    assert [r for _, b in again if b for r in b if isinstance(r, dict) and r.get("draw")] == [{"draw": draws[1]}]  # fmt: skip
    assert checkpoints(again) == checkpoints(fresh)[1:], (
        "the restart draws and checkpoints as a fresh run did"
    )
