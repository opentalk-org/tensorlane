"""A cleanup rule may only take results the code no longer has."""
import json

import tensorlane as tl

from scenarios.regressions import values
from sdk_project import pipeline
from sdk_retry import invoke


def considered(repo):
    """The executions a cleanup weighs."""
    invoke(repo, "gc", "--config", "set", json.dumps({"mode": "ttl", "ttl": 3600}))
    changes = invoke(repo, "gc", "--dry-run")
    changes = changes if isinstance(changes, list) else [changes]
    return {c["Candidate"]["execution"] for c in changes if "Candidate" in c}


def test_a_cleanup_leaves_kept_results_and_loop_iterations_alone(repo):
    def flow(k):
        pipeline(repo, f"""
from "leaf.py" import scale, double
let t = [1, 2]
let m = scale(t.value, k = {k})
let start = [5]
let ramp = loop(max_iters = 3) {{
  let state = [...start, ...next_val]
  let next_val = double(state.value)
  return next_val
}}
""", "def scale(x: int, k: int) -> int: return x * k\ndef double(x: int) -> int: return x * 2")

    flow(10)
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    assert considered(repo) == set()
    # The kept result now stands for the new code: nothing is left over.
    flow(20)
    assert invoke(repo, "run", "flow.tlane:m", "--cache", "KEEP flow.tlane:m")["status"] == "succeeded"
    assert values(repo, "m") == [10, 20]
    assert considered(repo) == set()
    # Without KEEP the old result is left over, and only that one.
    flow(30)
    assert invoke(repo, "run", "flow.tlane:m")["status"] == "succeeded"
    assert values(repo, "m") == [30, 60]
    assert len(considered(repo)) == 1


def test_a_cleanup_leaves_tables_that_the_last_run_did_not_select(repo):
    def flow(more="", k=1):
        pipeline(repo, f"""
from "leaf.py" import scale
let t = [1, 2]
let m = scale(t.value, k = {k})
let other = scale(t.value, k = 5)
{more}
""", "def scale(x: int, k: int) -> int: return x * k")

    flow()
    first = invoke(repo, "run", "flow.tlane")["commit"]
    # A reader of an older version, then a run that does not select it.
    past = f'let earlier = m@"{first}"\nlet old = scale(earlier.value, k = 7)'
    flow(past)
    assert invoke(repo, "run", "flow.tlane:old")["status"] == "succeeded"
    assert considered(repo) == set()
    assert invoke(repo, "run", "flow.tlane:other")["status"] == "succeeded"
    assert considered(repo) == set()
    # A kept result, then a run that does not touch it.
    flow(past, k=2)
    keep = ("--cache", "KEEP flow.tlane:m")
    assert invoke(repo, "run", "flow.tlane:m", *keep)["status"] == "succeeded"
    assert invoke(repo, "run", "flow.tlane:other")["status"] == "succeeded"
    assert values(repo, "m") == [1, 2]
    assert considered(repo) == set()
    # Only code without `old` leaves it over.
    flow(k=2)
    assert invoke(repo, "run", "flow.tlane:other")["status"] == "succeeded"
    assert len(considered(repo)) == 1


def test_a_data_edit_leaves_what_a_cleanup_considers(repo):
    def flow(k):
        pipeline(repo, f"""
from "leaf.py" import scale
external rows: {{ key id: int }}
let m = scale(rows.id, k = {k})
""", "def scale(x: int, k: int) -> int: return x * k")

    flow(3)
    invoke(repo, "check", "--update-lock")
    tl.connect(repo).table("flow.tlane:rows").append([{"id": 1}, {"id": 2}])
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    flow(2)
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    left = considered(repo)
    assert len(left) == 1
    # An edit commits data, not code: the older `m` stays left over.
    tl.connect(repo).table("flow.tlane:rows").append([{"id": 3}])
    assert considered(repo) == left


def test_large_values_of_two_versions_go_with_the_second(repo):
    def run(shift, weight):
        """The first bytes of `m`, read anew whenever `weight` is."""
        pipeline(repo, f"""
from "leaf.py" import clip, weigh
let t = [1, 2]
let m = clip(t.value, shift = {shift})
let sizes = weigh(m, weight = {weight})
""", """
def clip(x: int, shift: int) -> bytes: return bytes([(x + shift) % 2]) * 100_000
def weigh(b: bytes, weight: int) -> int: return weight * sum(b)
""")
        assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
        return [size // weight for size in values(repo, "sizes")]

    def drop():
        changes = invoke(repo, "gc", "--drop", "flow.tlane:m")
        changes = changes if isinstance(changes, list) else [changes]
        done = next(c["Collection"] for c in changes if "Collection" in c)
        assert not done["protected"]
        return done["reclaimable_bytes"]

    # The versions hold the same two values in another order.
    assert run(0, 1) == [100_000, 0]
    assert run(1, 1) == [0, 100_000]
    assert drop() < 100_000
    # The first version still has both, though the other gave them up.
    assert run(0, 2) == [100_000, 0]
    assert drop() >= 200_000
    # Both come back whole.
    assert run(1, 3) == [0, 100_000]
    assert run(0, 4) == [100_000, 0]
