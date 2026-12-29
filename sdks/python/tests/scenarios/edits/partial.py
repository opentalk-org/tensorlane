"""A row that raises after an edit or a REFRESH costs only that row, as in a first run."""
import threading

import pytest
import tensorlane as tl

from scenarios.workers.waits import service
from sdk_project import kill_isolated_host, pipeline
from sdk_retry import invoke, rejected

BLOCK = 2048
FLOW = """
from "leaf.py" import double, inc
external src: { key id: int, x: int }
let a = double(src.x)
let c = inc(a.value)
"""


class Calls:
    """The calls of `double` since the last look, and the values that raise."""

    def __init__(self, repo, count):
        self.repo, self.bad, self.seen, self.lock = repo, set(), [], threading.Lock()
        pipeline(repo, FLOW, service(self.answer) + f"""
def double(x: int) -> int:
    if x % {BLOCK} < 32 and ask(str(x)) == "raise":
        raise ValueError(f"bad {{x}}")
    return 2 * x

def inc(x: int) -> int:
    return x + 1
""")
        self.table = tl.connect(repo).table("flow.tlane:src")
        self.rows = {}
        self.edit(range(count), 0)
        assert self.run("run", "flow.tlane")[0]["status"] == "succeeded"

    def answer(self, x):
        with self.lock:
            self.seen.append(int(x))
        return "raise" if int(x) in self.bad else "ok"

    def edit(self, ids, add):
        new = {i: i + add for i in ids}
        write = self.table.upsert if self.rows else self.table.append
        write([dict(id=i, x=x) for i, x in new.items()])
        self.rows.update(new)

    def run(self, *args, status=0):
        self.seen.clear()
        return invoke(self.repo, *args, status=status), sorted(self.seen)

    def check(self):
        for name, value in (("a", lambda x: 2 * x), ("c", lambda x: 2 * x + 1)):
            got = invoke(self.repo, "sql", f'SELECT value FROM "flow.tlane:{name}" ORDER BY _pos')
            assert [row["value"] for row in got] == [value(x) for x in self.rows.values()], name
        done, seen = self.run("run", "flow.tlane")
        assert (done["leases"], seen) == (0, [])


ADD = 1000 * BLOCK


@pytest.mark.parametrize("ids, bad", [
    (range(5, 15), [7]),
    (range(20, 30), [23]),  # an append
    ([5], [5]),
    # One change in each of three blocks: the first, middle and last one fails.
    ([b * BLOCK + i for b in range(3) for i in (5, 6)], [6]),
    ([b * BLOCK + i for b in range(3) for i in (5, 6)], [BLOCK + 5, BLOCK + 6]),
    ([b * BLOCK + i for b in range(3) for i in (5, 6)], [5, 2 * BLOCK + 6]),
    # Appended rows that fill the last block and start new ones.
    (range(20, 3 * BLOCK), [23]),
    (range(20, 3 * BLOCK), [BLOCK + 5]),
    (range(20, 3 * BLOCK), [2 * BLOCK + 5]),
    # Every row changes, and only the finished block is worth keeping.
    (range(BLOCK + 1), [BLOCK]),
], ids=["rows", "append", "only row", "first block", "whole block", "outer blocks",
        "first new", "middle new", "last new", "all rows"])
def test_a_failing_row_of_an_edit_keeps_the_others(repo, ids, bad):
    count = BLOCK + 1 if ids == range(BLOCK + 1) else 20 if min(ids) == 20 or max(ids) < 20 else 3 * BLOCK
    calls = Calls(repo, count)
    calls.edit(ids, ADD)
    calls.bad = {ADD + i for i in bad}
    failed, seen = calls.run("run", "flow.tlane", status=3)
    assert (failed["status"], failed["failed_rows"]) == ("partial", len(bad))
    assert seen == [ADD + i for i in ids if (ADD + i) % BLOCK < 32]
    query = f"SELECT message FROM errors WHERE job = '{failed['run_id']}'"
    assert len(invoke(repo, "sql", query)) == len(bad)
    kill_isolated_host(repo)
    again, seen = calls.run("retry", "--only-errors", status=3)
    assert (again["status"], seen) == ("partial", sorted(calls.bad))
    calls.bad, expected = set(), sorted(calls.bad)
    assert calls.run("retry", "--only-errors")[1] == expected
    calls.check()


@pytest.mark.parametrize("where, tried", [("", 20), (" WHERE _pos < 10", 10)])
def test_a_failing_row_of_a_refresh_keeps_the_others(repo, where, tried):
    calls = Calls(repo, 20)
    calls.bad = {7}
    failed, seen = calls.run("run", "flow.tlane", "--cache", "REFRESH flow.tlane:a" + where, status=3)
    assert (failed["status"], failed["failed_rows"], seen) == ("partial", 1, list(range(tried)))
    calls.bad = set()
    assert calls.run("retry", "--only-errors")[1] == [7]
    calls.check()
    # The retry still completes the REFRESH, which can be undone.
    assert calls.run("run", "flow.tlane", "--cache", "UNREFRESH flow.tlane:a")[1] == []
    calls.check()


def test_a_retry_selects_some_failed_rows_of_an_edit(repo):
    calls = Calls(repo, 20)
    calls.edit(range(5, 15), ADD)
    calls.bad = {ADD + 7, ADD + 9}
    calls.run("run", "flow.tlane", status=3)
    calls.bad = set()
    again, seen = calls.run("retry", "--filter", f"message LIKE '%bad {ADD + 7}%'", status=3)
    assert (again["failed_rows"], seen) == (1, [ADD + 7])
    again, seen = calls.run("retry", "--filter", f"x = {ADD + 9}")
    assert (again["status"], seen) == ("succeeded", [ADD + 9])
    calls.check()


def test_a_retry_leaves_out_a_failed_row_of_another_block(repo):
    calls = Calls(repo, 3 * BLOCK)
    calls.edit([b * BLOCK + i for b in range(3) for i in (5, 6)], ADD)
    calls.bad = {ADD + 5, ADD + 2 * BLOCK + 6}
    calls.run("run", "flow.tlane", status=3)
    calls.bad = set()
    first, last = ADD + 5, ADD + 2 * BLOCK + 6
    again, seen = calls.run("retry", "--filter", f"message LIKE '%bad {last}%'", status=3)
    assert (again["failed_rows"], seen) == (1, [last])
    again, seen = calls.run("retry", "--filter", f"message LIKE '%bad {first}%'")
    assert (again["status"], seen) == ("succeeded", [first])
    calls.check()


def test_a_failing_refresh_of_one_call_leaves_other_tables(repo):
    bad = set()
    pipeline(repo, '''
from "leaf.py" import count, slow
external src: { key id: int, x: int }
let one = count()
let other = slow(src.x)
''', service(lambda name: "raise" if name in bad else "ok") + '''
import time

def count() -> int:
    if ask("one") == "raise":
        raise ValueError("bad one")
    return 1

def slow(x: int) -> int:
    time.sleep(0.3)
    return x
''')
    tl.connect(repo).table("flow.tlane:src").append([dict(id=1, x=1)])
    invoke(repo, "run", "flow.tlane:one")
    bad.add("one")
    failed = invoke(repo, "run", "flow.tlane", "--cache", "REFRESH flow.tlane:one", status=3)
    assert (failed["status"], failed["failed_rows"]) == ("partial", 1)
    bad.clear()
    done = invoke(repo, "retry", "--only-errors")
    assert (done["status"], done["leases"]) == ("succeeded", 1)
    assert invoke(repo, "run", "flow.tlane")["leases"] == 0


def test_another_edit_after_a_failed_one_uses_none_of_its_rows(repo):
    calls = Calls(repo, 20)
    calls.edit(range(5, 10), ADD)
    calls.bad = {ADD + 7}
    calls.run("run", "flow.tlane", status=3)
    calls.edit([7, 8], 2 * ADD)
    rejected(repo, "retry", "--only-errors")
    done, seen = calls.run("run", "flow.tlane")
    assert done["status"] == "succeeded" and {2 * ADD + 7, 2 * ADD + 8} <= set(seen)
    calls.check()
