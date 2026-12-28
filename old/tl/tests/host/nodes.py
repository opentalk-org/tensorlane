"""Use a rendezvous to verify independent generators really overlap on separate nodes."""
import json
import os
import socket
import subprocess
import time
from contextlib import contextmanager

from hosted import worker
from nodes_retry import keep_answers, keep_groups, recover_edits, recover_rows
from nodes_sql import partitioned_sql


def actor_chain(client, project, branch):
    (project.checkout / "running.py").write_text(
        "class Counter:\n"
        "    def __init__(self, base: int):\n        self.value = base\n"
        "    def __call__(self, delta: int) -> int:\n"
        "        self.value += delta\n        return self.value\n"
    )
    (project.checkout / "running.tlane").write_text(
        'from "running.py" import Counter\n'
        'deterministic actor counter = Counter(base=3)\n'
        'let first = [8, 2, 5]\nlet second = [4, 6]\n'
        'let start = counter(first.value)\nlet end = counter(second.value)\n'
        'tune start { profile = "source" }\ntune end { profile = "consumer" }\n'
    )
    client("check", "--update-lock", "--codegen")
    run = *branch, "run", "running.tlane:end", "--json"
    project.succeeded(json.loads(client(*run)))
    writes = project.wire.cut("joined actor generations")
    assert sum(r["method"] == "PUT" and "/actors/states" in r["path"] for r in writes) == 2
    for label, expected in (("start", [11, 13, 18]), ("end", [22, 28])):
        sql = f'SELECT value FROM "running.tlane:{label}" ORDER BY _pos'
        assert [r["value"] for r in json.loads(client(*branch, "sql", sql, "--json"))] == expected
        assert project.wire.cut("joined actor " + label)
    project.succeeded(json.loads(client(*run)), hit=True)
    assert not project.wire.cut("cached actor chain")


def actor_loop(client, project, branch):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.bind(("127.0.0.1", 0))
        (project.checkout / "series.py").write_text(f"""
import socket

class Counter:
    def __init__(self, base: int):
        self.counter = base

    def __call__(self, n: int) -> int:
        self.counter += n
        if self.counter == 52:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
                probe.bind({gate.getsockname()!r})
        return self.counter
""")
        (project.checkout / "series.tlane").write_text("""
from "series.py" import Counter
deterministic actor counter = Counter(base=3)
let result = loop(max_iters=8) until second.value >= 40 {
    let inc = [2]
    let first = counter(inc.value)
    let second = counter(first.value)
    return (first, second)
}
tune result { keep_checkpoints = 2 }
""")
        client("check", "--update-lock", "--codegen")
        run = *branch, "run", "series.tlane", "result.first", "result.second", "--json"
        failed = json.loads(client(*run, fail=True))
        assert failed["status"] == "failed", failed
        writes = project.wire.cut("joined loop rollback")
        assert sum(r["method"] == "PUT" and "/actors/states" in r["path"] for r in writes) == 2
    retry = json.loads(client(*branch, "retry", failed["run_id"], "--json"))
    project.succeeded(retry)
    transfers = project.wire.cut("joined loop resumed at iteration three")
    assert sum(r["method"] == "GET" for r in transfers) == 3
    assert sum(r["method"] == "PUT" for r in transfers) == 3
    for port, expected in (("first", 26), ("second", 52)):
        sql = f'SELECT value FROM "series.tlane:result.{port}"'
        assert json.loads(client(*branch, "sql", sql, "--json")) == [{"value": expected}]
        assert project.wire.cut("joined loop " + port)
    project.succeeded(json.loads(client(*run)), hit=True)
    assert not project.wire.cut("joined cached loop")


def output_ports(client, project, branch):
    (project.checkout / "partition.py").write_text(
        "from collections.abc import Iterator\n"
        "def split(n: int) -> tuple[list[int], list[int]]:\n"
        "    return list(range(n)), [10+n]\n"
        "def repeat(n: int) -> Iterator[int]:\n"
        "    for _ in range(n):\n        yield n\n"
        "def total(values: Iterator[int]) -> int:\n    return sum(values)\n"
    )
    (project.checkout / "partition.tlane").write_text(
        'from "partition.py" import split, repeat, total\n'
        'let input = [2, 0, 3]\nlet (parts, sizes) = split(input.value)\n'
        'let expanded = repeat(input.value)\nlet tally = total(expanded.value group all)\n'
    )
    client("check", "--update-lock", "--codegen")
    for name in ("parts", "tally"):
        run = *branch, "run", "partition.tlane:" + name, "--json"
        project.succeeded(json.loads(client(*run)))
        requests = project.wire.cut("joined output " + name)
        assert sum(r["method"] == "PUT" for r in requests) == (3 if name == "parts" else 2)
        project.succeeded(json.loads(client(*run)), hit=True)
        assert not project.wire.cut("joined cached " + name)
    for name, expected in {
        "parts": [0, 1, 0, 1, 2], "sizes": [12, 10, 13],
        "expanded": [2, 2, 3, 3, 3], "tally": [13],
    }.items():
        sql = f'SELECT value FROM "partition.tlane:{name}" ORDER BY _pos'
        assert [r["value"] for r in json.loads(client(*branch, "sql", sql, "--json"))] == expected
        assert project.wire.cut("joined port " + name)


def live_edge(client, project, branch):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(12)
        (project.checkout / "stream.py").write_text(f"""
from collections.abc import Iterator
import socket

def begin() -> Iterator[int]:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(15)
        gate.sendto(b"producer", {control.getsockname()!r})
        yield 7
        assert gate.recv(4) == b"go"
        yield 11

def observe(n: int) -> int:
    if n == 7:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
            gate.sendto(b"consumer", {control.getsockname()!r})
    return 2 * n
""")
        (project.checkout / "stream.tlane").write_text("""
from "stream.py" import begin, observe
temp let feed = begin()
let result = observe(feed.value)
tune feed { profile = "source" }
tune result { profile = "consumer" }
""")
        client("check", "--update-lock", "--codegen")
        run = *branch, "run", "stream.tlane:result", "--json"
        ident = json.loads(client(*run, "--detach"))["run_id"]
        waiting = dict(control.recvfrom(16) for _ in range(2))
        assert set(waiting) == {b"producer", b"consumer"}
        assert not project.wire.cut("joined live first output")
        control.sendto(b"go", waiting[b"producer"])
        project.succeeded(json.loads(client(*branch, "wait", ident, "--json")))
        assert [r["method"] for r in project.wire.cut("joined live result")] == ["PUT", "HEAD"]
        sql = 'SELECT value FROM "stream.tlane:result" ORDER BY _pos'
        assert json.loads(client(*branch, "sql", sql, "--json")) == [{"value": 14}, {"value": 22}]
        assert project.wire.cut("joined live rows")
        project.succeeded(json.loads(client(*run)), hit=True)
        assert not project.wire.cut("joined cached live result")


def temporary(client, project, branch):
    (project.checkout / "producer.py").write_text(
        "from collections.abc import Iterator\n"
        "def generate() -> Iterator[int]:\n    yield from range(10, 2061)\n"
        "def increment(n: int) -> int:\n    return n + 1\n"
    )
    (project.checkout / "producer.tlane").write_text(
        'from "producer.py" import generate, increment\n'
        'temp let scratch = generate()\nlet final = increment(scratch.value)\n'
        'tune scratch { profile = "source" }\ntune final { profile = "consumer" }\n'
    )
    client("check", "--update-lock", "--codegen")
    run = *branch, "run", "producer.tlane:final", "--json"
    status = json.loads(client(*run))
    project.succeeded(status)
    assert status["leases"] == 2, status
    requests = project.wire.cut("joined temporary edge")
    # Both blocks of the stored result share one object; the edge is never stored.
    assert [r["method"] for r in requests] == ["PUT", "HEAD"]
    sql = 'SELECT _pos, value FROM "producer.tlane:final" WHERE _pos >= 2047 ORDER BY _pos'
    rows = json.loads(client(*branch, "sql", sql, "--json"))
    assert rows == [{"_pos": i, "value": i + 11} for i in range(2047, 2051)]
    assert len(project.wire.cut("joined temporary result")) == 1  # adjacent blocks: one window
    project.succeeded(json.loads(client(*run)), hit=True)
    assert not project.wire.cut("joined cached temporary result")


def scale(tl, home, node, n):
    deadline = time.monotonic() + 10
    while True:
        ready = subprocess.run([tl, "node", "--scale", f"ops={n}"], **home, capture_output=True, timeout=10)
        if ready.returncode == 0:
            return
        assert node.poll() is None and time.monotonic() < deadline, ready.stderr
        assert b"no local node running" in ready.stdout + ready.stderr, ready.stderr
        time.sleep(0.05)


@contextmanager
def spare(client, tl, first, name, labels):
    path = first["cwd"].with_name(name)
    path.mkdir(exist_ok=True)
    home = dict(cwd=path, env=dict(first["env"], HOME=str(path), TMPDIR=str(path), TL_NODE_LABELS=labels))
    if "TL_PEER_RELAY" in os.environ:
        home["env"]["TL_PEER_RELAY"] = "1"
    with worker(client, tl, home) as node:
        scale(tl, home, node, 1)
        yield node, home


def replace_lost(client, tl, first, project, branch, second):
    """Kill the only eligible node mid-call. The isolated lease replays on a node scaled up later."""
    node, home = second
    scale(tl, home, node, 0)
    with spare(client, tl, first, "third", "cpu,test,second") as (lost, _), \
            socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(40)
        (project.checkout / "lost.py").write_text(f"""
import socket

def hold(n: int) -> int:
    if n == 1:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
            gate.settimeout(30)
            gate.sendto(b"held", {control.getsockname()!r})
            assert gate.recv(4) == b"go"
    return n + 10
""")
        (project.checkout / "lost.tlane").write_text(
            'from "lost.py" import hold\nlet data = [1, 2, 3]\nlet held = hold(data.value)\n'
            'tune held { profile = "source" }\n'
        )
        client("check", "--update-lock", "--codegen")
        project.succeeded(json.loads(client(*branch, "run", "lost.tlane:data", "--json")))
        project.wire.cut("replay input")
        run = *branch, "run", "lost.tlane:held", "--json"
        ident = json.loads(client(*run, "--detach"))["run_id"]
        assert control.recvfrom(4)[0] == b"held"
        lost.kill()
        lost.wait(timeout=10)
        status = json.loads(client(*branch, "status", ident, "--json"))
        assert status["status"] in ("queued", "running"), status
        scale(tl, home, node, 1)
        data, gate = control.recvfrom(4)
        assert data == b"held"
        control.sendto(b"go", gate)
        done = json.loads(client(*branch, "wait", ident, "--json"))
        project.succeeded(done)
        assert done["leases"] == 1, done
        # Each attempt reads its input once: the lost node before it died, then
        # the replacement. The output is written exactly once, by the replacement.
        writes = project.wire.cut("replayed lease")
        assert [r["method"] for r in writes] == ["GET", "GET", "PUT", "HEAD"], writes
        query = 'SELECT value FROM "lost.tlane:held" ORDER BY _pos'
        assert json.loads(client(*branch, "sql", query, "--json")) == [{"value": v} for v in (11, 12, 13)]
        assert project.wire.cut("replayed result")
        project.succeeded(json.loads(client(*run)), hit=True)
        assert not project.wire.cut("cached replayed lease")


def independent(client, tl, first, project, branch):
    recover_edits(client, project, branch)
    keep_groups(client, project, branch)
    keep_answers(client, project, branch)
    with spare(client, tl, first, "second", "cpu,test,second") as (node, home), \
            socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(8)
        (project.checkout / "gates.py").write_text(f"""
import socket
from collections.abc import Iterator

def generate(n: int) -> Iterator[int]:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.settimeout(12)
        gate.sendto(bytes([n]), {control.getsockname()!r})
        assert gate.recv(4) == b"go"
    yield n

def series() -> Iterator[int]:
    yield from range(2051)

def large() -> Iterator[int]:
    for k in range(32770):
        yield (k + 1) % 32768
""")
        (project.checkout / "gates.tlane").write_text(
            'from "gates.py" import generate, series, large\nlet many = series()\nlet wide = large()\nlet a = generate(37)\nlet b = generate(41)\n'
            'let groups = sql`SELECT value AS v FROM ${many} GROUP BY value HAVING COUNT(*) = 1 ORDER BY value`\n'
            'let triple = sql`SELECT value * 3 AS v FROM ${many}`\n'
            'let tail = sql`SELECT value AS v FROM ${many} WHERE value >= 2047`\n'
            'tune a { persist = "store" }\ntune b { persist = "store" }\nlet joined = [...a, ...b]\n'
        )
        client("check", "--update-lock", "--codegen")
        run = *branch, "run", "gates.tlane:joined", "--json"
        ident = json.loads(client(*run, "--detach"))["run_id"]
        peers = dict(control.recvfrom(4) for _ in range(2))
        assert set(peers) == {bytes([37]), bytes([41])}
        status = json.loads(client(*branch, "status", ident, "--workers", "--json"))
        assert list(status["workers"].values()) == [1, 1], status
        for peer in peers.values():
            control.sendto(b"go", peer)
        project.succeeded(json.loads(client(*branch, "wait", ident, "--json")))
        transfers = project.wire.cut("joined independent nodes")
        # Mutual TLS supplies one input and the local worker supplies the other.
        assert all(r["method"] != "GET" for r in transfers), transfers
        writes = [r for r in transfers if r["method"] == "PUT"]
        assert len(writes) >= 2 and all(r["query"] and r["status"] == 200 for r in writes)
        query = 'SELECT value FROM "gates.tlane:joined" ORDER BY _pos'
        assert json.loads(client(*branch, "sql", query, "--json")) == [{"value": 37}, {"value": 41}]
        assert project.wire.cut("joined union")
        placements = f"""
            SELECT w.id, w.leases, SUM(c.rows_out) AS n
            FROM workers w JOIN calls c ON w.job=c.job AND w.id=c.worker
            WHERE w.job='{ident}' GROUP BY w.id, w.leases
        """
        workers = json.loads(client(*branch, "sql", placements, "--json"))
        assert {w["id"] for w in workers} == set(status["workers"]), workers
        assert sum(w["leases"] for w in workers) == 3 and sum(w["n"] for w in workers) == 4, workers
        live = "SELECT id FROM workers WHERE job IS NULL AND available BETWEEN 0 AND slots"
        inventory = json.loads(client(*branch, "sql", live, "--json"))
        assert {w["id"] for w in inventory} >= set(status["workers"]), inventory
        assert not project.wire.cut("joined worker assignments")
        cached = json.loads(client(*run))
        project.succeeded(cached, hit=True)
        assert not project.wire.cut("cached union on two nodes")
        partitioned_sql(client, project, branch, cached["commit"], (first["env"]["HOME"], home["env"]["HOME"]))
        temporary(client, project, branch)
        live_edge(client, project, branch)
        from r2.ready import exercise as ready_order
        ready_order(client, project, branch)
        output_ports(client, project, branch)
        actor_chain(client, project, branch)
        actor_loop(client, project, branch)
        recover_rows(client, project, branch)
        replace_lost(client, tl, first, project, branch, (node, home))
        from r2.ready import producer_loss
        producer_loss(client, project, branch, lambda: spare(client, tl, first, "fourth", "cpu,test,second"),
                      lambda n: scale(tl, home, node, n))
        subprocess.run([tl, "node", "--drain"], **home, check=True, timeout=10)
        assert node.wait(timeout=10) == 0
