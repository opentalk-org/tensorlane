"""What an operation waits for: a stop decision, an actor's last call, a
temporary table that comes out different."""
import socket
import subprocess
import threading
import time

import tensorlane as tl

from scenarios.cache.identity import rows
from sdk_project import pipeline
from sdk_retry import invoke
from scenarios.loop_nesting import refuse_nested_loops


def service(answer):
    """Answers one line per call. Returns the code of `ask`."""
    server = socket.create_server(("127.0.0.1", 0))

    def reply(client):
        with client:
            client.sendall(str(answer(client.makefile().readline().strip())).encode())

    def accept():
        while True:
            threading.Thread(target=reply, args=server.accept()[:1], daemon=True).start()

    threading.Thread(target=accept, daemon=True).start()
    return f"""
import socket

def ask(what: str) -> str:
    with socket.create_connection(("127.0.0.1", {server.getsockname()[1]})) as peer:
        peer.sendall(what.encode() + b"\\n")
        return peer.makefile().read()
"""


def test_a_nested_loop_waits_for_the_outer_stop_decision(repo):
    # Its recorded iterations were planned ahead without any wait. The actor
    # made a call after the stop. Loops inside loops are refused now.
    called, decided = [], threading.Event()

    def answer(what):
        if what.startswith("call"):
            called.append(what)
        else:
            decided.wait(1.5)
        return "ok"

    code = service(answer) + """
class Service:
    def __init__(self) -> None:
        self.calls = 0

    def __call__(self, xs: list[int]) -> int:
        self.calls += 1
        ask(f"call {self.calls}")
        return self.calls

def review(x: int) -> int:
    ask("review")
    return x
"""
    for limit in (4, 2):
        called.clear()
        refuse_nested_loops(repo, f"""
from "leaf.py" import Service, review
actor service = Service()
let zero = [0]
let out = loop(max_iters = 8) until reviewed.value >= {limit} {{
  let state = [...zero, ...deep]
  let deep = loop(max_iters = 1) {{
    let v = service(state.value group all)
    return v
  }}
  let reviewed = review(deep.value)
  return deep
}}
""", code)
        assert not called


def test_a_temporary_actor_call_before_a_temporary_chain(repo):
    # Each of the two waited for the other: "incomplete execution graph".
    pipeline(repo, """
from "leaf.py" import plus, Acc
deterministic actor acc = Acc(start = 1)
let a = [1, 4]
temp let first = acc(a.value)
temp let p = plus(a.value, k = 1)
temp let q = plus(p.value, k = 1)
let out = acc(q.value)
""", """
def plus(x: int, k: int) -> int:
    return x + k

class Acc:
    def __init__(self, start: int) -> None:
        self.total = start

    def __call__(self, x: int) -> int:
        self.total = self.total * 10 + x
        return self.total
""")
    assert invoke(repo, "run", "flow.tlane:out")["status"] == "succeeded"
    assert rows(repo, "out") == [1143, 11436]


def test_retries_follow_a_temporary_table_that_differs_each_time(repo):
    # `s` was finished from the rows of the first attempt. After a second one
    # with other rows had failed, every retry answered `PlanStale`.
    number, fails, finished = [30], [True], threading.Event()

    def answer(what):
        if what == "draw":
            return number[0]
        if what == "double":
            if number[0] == 31:
                finished.wait(5)
            return "ok"
        if number[0] == 30:
            finished.wait(3)
        return "raise" if fails[0] else "ok"

    pipeline(repo, """
from "leaf.py" import draw, double, total
temp let t = draw()
let s = double(t.value)
let w = total(t.value group all)
""", service(answer) + """
def draw() -> int:
    return int(ask("draw"))

def double(x: int) -> int:
    ask("double")
    return x * 2

def total(xs: list[int]) -> int:
    if ask("total") == "raise":
        raise ValueError("not yet")
    return sum(xs)
""")
    first = invoke(repo, "run", "flow.tlane", status=1)
    assert first["completed_rows"] >= 1, first
    number[0] = 31
    assert invoke(repo, "retry", status=1)["status"] == "failed"
    number[0], fails[0] = 32, False
    finished.set()
    assert invoke(repo, "retry")["status"] == "succeeded"
    assert (rows(repo, "s"), rows(repo, "w")) == ([64], [32])


def test_a_refresh_of_a_temporary_table_reaches_its_readers(repo):
    # "temporary output has no live subscriber"
    number = [1]
    pipeline(repo, """
from "leaf.py" import draw, total
let src = [{ id: 1, k: 1 }, { id: 2, k: 1 }, { id: 3, k: 2 }]
temp let drawn = draw(src.id)
let all = total(drawn.value group by src.k)
""", service(lambda _: number[0]) + """
def draw(x: int) -> int:
    return x + 100 * int(ask("draw"))

def total(xs: list[int]) -> int:
    return sum(xs)
""")
    for turn, cache, expected in [(1, [], 1), (2, ["REFRESH flow.tlane:drawn"], 2), (3, [], 2)]:
        number[0] = turn
        done = invoke(repo, "run", "flow.tlane", *(["--cache", *cache] if cache else []))
        assert done["status"] == "succeeded", done
        assert rows(repo, "all") == [3 + 200 * expected, 3 + 100 * expected]


def test_errors_only_after_a_failure_that_nothing_needs(repo):
    # The empty refresh runs `mid` again and it fails, yet `out` stays valid.
    # A plain retry said so, one with --only-errors answered `PlanStale`.
    down = [False]
    pipeline(repo, """
from "leaf.py" import plus, check
let src = [{ x: 1 }, { x: 2 }]
let first = plus(src.x)
temp let mid = check(first.value)
let out = plus(mid.value)
""", service(lambda _: "down" if down[0] else "up") + """
def plus(x: int) -> int:
    return x + 1

def check(x: int) -> int:
    if ask("state") == "down":
        raise ValueError("service is down")
    return x
""")
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    down[0] = True
    refresh = ["--cache", "REFRESH flow.tlane:first WHERE _pos = 99"]
    invoke(repo, "run", "flow.tlane:out", *refresh, status=1)
    done = invoke(repo, "retry", "--only-errors")
    assert (done["status"], done["leases"]) == ("succeeded", 0), done
    assert rows(repo, "out") == [3, 4]


def follows(repo, expected):
    end, found = time.monotonic() + 30, None
    while time.monotonic() < end:
        try:
            found = rows(repo, "out")
        except AssertionError:
            pass  # `out` is out of date.
        if found == expected:
            return
        time.sleep(0.1)
    raise AssertionError(f"expected {expected}, found {found}")


def test_a_continuous_run_misses_no_edit(repo):
    # An edit made while a run was active counted as already seen, and a new
    # untracked file stopped every later run. Neither showed an error.
    entered, release = threading.Event(), threading.Event()

    def answer(what):
        if what == "2":
            entered.set()
            release.wait(30)
        return what

    pipeline(repo, """
from "leaf.py" import slow
external src: { key id: int, x: int }
let out = slow(src.x)
""", service(answer) + """
def slow(x: int) -> int:
    return int(ask(str(x))) * 10
""")
    table = tl.connect(repo).table("flow.tlane:src")

    def add(x):
        table.append([{"id": x, "x": x}])

    add(1)
    assert invoke(repo, "run", "flow.tlane:out")["status"] == "succeeded"
    invoke(repo, "run", "flow.tlane:out", "--continuous", "--debounce", "50")
    add(2)
    assert entered.wait(30)
    add(3)
    release.set()
    follows(repo, [10, 20, 30])
    (repo / "note.txt").write_text("new")
    add(4)
    follows(repo, [10, 20, 30, 40])


def test_a_continuous_run_from_a_clean_checkout_follows_its_changes(repo):
    # It proposed the commit it began with, which was refused in silence.
    flow = """
from "leaf.py" import size
external src: { key id: int, x: int }
external more: { key id: int, x: int }
let out = size(src.x)
"""
    leaf = "def size(x: int) -> int:\n    return x * 10\n"
    pipeline(repo, flow, leaf)
    git = ("git", "-c", "user.name=t", "-c", "user.email=t@localhost", "-C", repo)
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-qm", "flow"], check=True)

    def add(table, x):
        tl.connect(repo).table(f"flow.tlane:{table}").append([{"id": x, "x": x}])

    add("src", 1)
    invoke(repo, "run", "flow.tlane:out")
    invoke(repo, "run", "flow.tlane:out", "--continuous", "--debounce", "50")
    (repo / "note.txt").write_text("new")
    add("src", 2)
    follows(repo, [10, 20])
    (repo / "leaf.py").write_text(leaf.replace("10", "100"))
    add("src", 3)
    follows(repo, [100, 200, 300])
    # A table that the code reads only since the last edit.
    (repo / "flow.tlane").write_text(flow.replace("size(src.x)", "size(more.x)"))
    add("more", 7)
    follows(repo, [700])


def test_a_continuous_run_of_one_column_follows_edits(repo):
    # A column matched no table, so the runner watched nothing.
    pipeline(repo, """
from "leaf.py" import size
external src: { key id: int, x: int }
let out = src extend { value = size(out.x) }
""", "def size(x: int) -> int:\n    return x * 10\n")
    table = tl.connect(repo).table("flow.tlane:src")
    table.append([{"id": 1, "x": 1}])
    invoke(repo, "run", "flow.tlane:out.value")
    invoke(repo, "run", "flow.tlane:out.value", "--continuous", "--debounce", "50")
    table.append([{"id": 2, "x": 2}])
    follows(repo, [10, 20])
