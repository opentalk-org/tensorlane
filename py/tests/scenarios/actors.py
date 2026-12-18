"""Read the actual commit and the state journal behind each actor proof."""
from contextlib import closing
import json
import os
import sqlite3

import pytest
import tensorlane as tl
from sdk_project import pipeline


def journals(store, commit):
    objects = {
        os.getxattr(p, "user.tl_key").decode(): p
        for p in (store / "objects").iterdir() if p.is_file()
    }
    uri = (store / "catalog/catalog.sqlite").as_uri()
    with closing(sqlite3.connect(uri + "?mode=ro", uri=True)) as db:
        def read(table, key):
            row = db.execute(f"SELECT body FROM {table} WHERE id=?", [key]).fetchone()
            assert row, (table, key)
            return json.loads(row[0])

        manifest = read("commits", commit)
        assert manifest["header"]["id"] == commit
        for entry in read("pages", manifest["nodes"])["Leaf"].values():
            node = read("pages", entry)["node"]
            proof = read("completions", node["execution"])["proof"]
            coverage = proof["coverage"]
            order = db.execute("SELECT body FROM pages WHERE id=?", [coverage["order"]]).fetchone()
            if order is None:
                continue
            record = json.loads(order[0])
            assert record["actor"] and record["scopes"] == coverage["completed"]
            loc = read("locations", record["states"])
            path = objects[loc["key"]]
            assert path.is_file()
            assert os.getxattr(path, "user.tl_version").decode() == loc["etag"]
            with path.open("rb") as stream:
                stream.seek(loc["offset"])
                data = stream.read(loc["len"])
            assert len(data) == record["bytes"] == loc["len"]
            states = [json.loads(line) for line in data.splitlines()]
            assert len(states) == record["scopes"] + 1
            yield record["actor"], states


def assert_counter(store, commit):
    (_, states), = journals(store, commit)
    # Position zero follows the initial constructor state.
    assert states[0] == {"counter": 3}
    assert list(enumerate(states[1:])) == [
        (0, {"counter": 4}), (1, {"counter": 6}), (2, {"counter": 9}),
    ]


def test_actor_pages_and_equal_constructors(repo):
    from sdk_retry import invoke

    pipeline(repo, """
from "leaf.py" import Count
deterministic actor a = Count(base=3)
deterministic actor b = Count(base=3)
let many = [""" + ",".join(["1"] * 2053) + """]
let small = [1,2,3]
let left = a(many.value)
let right = b(small.value)
""", """
class Count:
    def __init__(self, base: int):
        self.counter = base

    def __call__(self, x: int) -> int:
        self.counter += x
        return self.counter
""")
    args = ("run", "flow.tlane", "left", "right")
    cold = invoke(repo, *args)
    assert cold["status"] == "succeeded"
    expected = [list(range(3, 2057)), [3, 4, 6, 9]]
    data = list(journals(repo / ".tensorlane", cold["commit"]))
    assert len({actor for actor, _ in data}) == len(data) == 2
    assert sorted([[s["counter"] for s in log] for _, log in data]) == expected
    for target, values in zip(("left", "right"), expected, strict=True):
        rows = invoke(repo, "sql", f'select value from "flow.tlane:{target}" order by _pos')
        assert [row["value"] for row in rows] == values[1:]
    hit = invoke(repo, *args)
    assert (hit["leases"], hit["completed_rows"]) == (0, 0)
    assert hit["git_sha"] != cold["git_sha"]
    assert sorted(journals(repo / ".tensorlane", hit["commit"])) == sorted(data)


@pytest.mark.parametrize("deterministic", [False, True])
def test_actor_state_recorded_calls_and_deterministic_cache(repo, deterministic):
    prefix = "deterministic " if deterministic else ""
    pipeline(repo, f"""
from "leaf.py" import Counter
{prefix}actor counter = Counter(base=3)
let data = [1,2,3]
let totals = counter(data.value)
tune totals {{ concurrency = 1 }}
""", """
class Counter:
    def __init__(self, base: int):
        self.counter = base

    def __call__(self, x: int) -> int:
        self.counter += x
        return self.counter
""")
    client = tl.open(f"{repo}:flow.tlane:totals")
    job = client.run()
    assert job["status"] == "succeeded"
    scores = client.sql('select value from "flow.tlane:totals" order by _pos')
    assert scores == [{"value": 4}, {"value": 6}, {"value": 9}]
    assert_counter(repo / ".tensorlane", job["commit"])
    plan = client.plan()
    assert ("NonDeterministicActor" in json.dumps(plan)) == (not deterministic)
    assert any("Actor" in stage["work"] for stage in plan["stages"]) == (not deterministic)
    rerun = client.run()
    assert rerun["completed_rows"] == (0 if deterministic else 3)
    assert_counter(repo / ".tensorlane", rerun["commit"])


def test_changed_deterministic_actor_replays_prefix_instead_of_skipping_cached_rows(repo):
    pipeline(repo, """
from "leaf.py" import Sum
type Entry {
  key id: str
  amount: int
}
deterministic actor total = Sum(base=0)
external entries: Entry
let sums = total(entries.amount)
""", """
class Sum:
    def __init__(self, base: int):
        self.counter = base

    def __call__(self, amount: int) -> int:
        self.counter += amount
        return self.counter
""")
    table = tl.open(f"{repo}:flow.tlane:entries")
    sums = tl.open(f"{repo}:flow.tlane:sums")
    table.append({"id": "a", "amount": 4})
    sums.run()
    table.append({"id": "b", "amount": 9})
    sums.run()
    assert sums.sql('select value from "flow.tlane:sums" order by _pos') == [
        {"value": 4}, {"value": 13}]
