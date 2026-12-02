"""Faults against "equal to fresh" (docs/tests.md, "Behaviour categories"): a store request that
fails or stalls, a process killed at a random point, and concurrent clients."""

import concurrent.futures
import json
import os
import signal
import threading
import time
import uuid
from pathlib import Path

import pytest
from conftest import S3, Cluster, s3_kind, start_script, wait_until
from hypothesis import given
from hypothesis import strategies as st
from programs import Program, Projects, Stage, bounded, go, oracle, programs, rows, snapshot

import fieldgraph as fg

TRIALS = 12  # requests faulted per test, evenly spread: each test fits one 120 s command
PERIODIC = ("_coordinator.lock", "/_catalog/")
COLUMNS = Program(
    tuple((f"r{i}", i) for i in range(6)), (Stage("row", -1, 2, 1), Stage("batch", 0, 3, 0)), (), 3
)
# c1 = 2x + 1 gives 1, 0, 2, 1, 0, 2 children (c1 mod 3): every expansion shape, never all empty.
SHAPED = Program(
    COLUMNS.rows, (Stage("row", -1, 2, 1), Stage("batch", 0, 1, 0)), ("expand", "stream", "view"), 3
)


class Faulty:
    """Wraps the moto S3 app: per project name in the path, counts GETs and PUTs of a window and
    fails or stalls the `at`th (`503` once, `outage`: every request fails for 3 s, `stall`: holds 2 s)."""

    def __init__(self, s3: S3):
        self.app, s3.server.app = s3.server.app, self
        self.lock, self.states = threading.Lock(), {}

    def __call__(self, environ, start_response):
        kind = s3_kind(environ["REQUEST_METHOD"], environ.get("QUERY_STRING", ""))
        path = environ["PATH_INFO"]
        action = None
        with self.lock:
            state = next((s for name, s in self.states.items() if f"/{name}/" in path), None)
            if state is not None:
                if state["log"] is not None and kind in "GP" and not any(s in path for s in PERIODIC):
                    state["log"].append(f"{kind} {path}")
                    if len(state["log"]) - 1 == state["at"]:
                        if state["how"] == "outage":
                            state["down"] = time.monotonic() + 3
                        elif state["how"] == "503":
                            action = "503"
                        elif state["how"] == "stall":
                            action = "stall"
                if action is None and time.monotonic() < state["down"]:
                    action = "500"
        if action == "503":
            return self.fail(start_response, "503 Slow Down", "SlowDown")
        if action == "500":
            return self.fail(start_response, "500 Internal Server Error", "InternalError")
        if action == "stall":
            time.sleep(2)  # the store's latency, not a wait for a condition
        return self.app(environ, start_response)

    @staticmethod
    def fail(start_response, status: str, code: str):
        start_response(status, [("Content-Type", "application/xml")])
        return [f"<Error><Code>{code}</Code><Message>injected</Message></Error>".encode()]


@pytest.mark.parametrize("how", ["503", "outage", "stall"])
@pytest.mark.parametrize("prog", [COLUMNS, SHAPED], ids=["columns", "shapes"])
def test_a_fault_at_every_store_write_recovers_to_fresh(p, mode, s3, tmp_path, monkeypatch, prog, how):
    store = s3.bucket(f"f{uuid.uuid4().hex[:8]}") + "/root"
    cluster = None
    if mode == "cluster":
        monkeypatch.setenv("FG_CA", str(tmp_path / "s3c" / "server" / ".fieldgraph/server/ca.pem"))
        cluster = Cluster(tmp_path / "s3c", store=store)
    faults = Faulty(s3)

    def trial(at: int) -> tuple[object, list[str], str]:
        name = f"p{uuid.uuid4().hex[:8]}"
        q = (
            fg.project(name, cluster=cluster.clients)
            if cluster
            else fg.project(name, store=f"{store}/{name}")
        )
        state = {"log": [], "at": at, "how": how, "down": 0.0}
        with faults.lock:
            faults.states[name] = state
        try:
            try:
                ns = go(q, prog, wait=20)
                status = "succeeded"
            except AssertionError as e:
                ns, status = None, str(e)
            with faults.lock:
                log, state["log"], state["down"] = list(state["log"]), None, 0.0
            if status != "succeeded":
                ns = go(q, prog)  # the healed store: a rerun recovers
            return snapshot(q, prog, ns), log, status
        finally:
            q._conn.close()
            with faults.lock:
                faults.states.pop(name, None)

    try:
        fresh, requests, _ = trial(-1)
        assert fresh == oracle(prog), "the fault-free run"
        problems, started = [], time.monotonic()
        ats = list(range(0, len(requests), -(-len(requests) // TRIALS)))
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(trial, ats))
        for at, (got, _, status) in zip(ats, results):
            request = requests[at]
            if got != fresh:
                problems.append(f"{how} at request {at} ({request}, first run {status}): {got}")
            if how != "outage" and status != "succeeded":
                problems.append(f"{how} at request {at} ({request}) is not absorbed: {status}")
        assert not problems, (
            f"{len(requests)} requests, {time.monotonic() - started:.0f} s; fresh {fresh}\n"
            + "\n".join(problems)
        )
    finally:
        if cluster:
            cluster.close()


# ── kills ───────────────────────────────────────────────────────────────────────

VICTIMS = {"embed": ["client", "worker"], "cluster": ["client", "worker", "node-a", "server"]}


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return Path(f"/proc/{pid}/stat").read_text().split()[2] != "Z"


def pids(ctl: str) -> set[int]:
    log = Path(ctl, "log")
    return {int(line.split()[1]) for line in log.read_text().splitlines()} if log.exists() else set()


@pytest.mark.parametrize("extras", [(), ("expand", "stream")], ids=["columns", "shapes"])
def test_killing_any_process_at_any_point_recovers(p, request, tmp_path, extras):
    projects = Projects(request)

    @bounded(4)
    @given(
        prog=programs("row", extras, max_rows=5),
        victim=st.sampled_from(VICTIMS[projects.mode]),
        at=st.integers(0, 4),
    )
    def check(prog, victim, at):
        name, store = projects.place()  # the client opens it first: in embed mode it hosts the store
        ctl, open_line = projects.ctl(), projects.open_line(name, store)
        hold = prog.rows[at % len(prog.rows)][1]
        tag = prog.stages[0].kind if prog.stages else extras[0]
        Path(ctl, "hold").write_text(f"{tag}:{hold}")
        code = "\n".join(["import fieldgraph as fg", "from programs import *", f"ctl = {ctl!r}", open_line])
        code += "\n" + "\n".join([*prog.script(), prog.run_line()])
        env = {"PYTHONPATH": str(Path(__file__).parent)}
        client = start_script(code, tmp_path / f"client-{uuid.uuid4().hex[:6]}", env)
        try:
            wait_until(lambda: Path(ctl, "held").exists() or client.poll() is not None, deadline=60)
            assert client.poll() is None, f"the client ended before the kill point: {client.stderr.read()}"
            q, _ = projects.open(name, store)
            before = set(rows(q, "SELECT _id, x FROM t ORDER BY _pos"))
            if victim == "client":
                client.kill()
            elif victim == "worker":
                os.kill(int(Path(ctl, "held").read_text()), signal.SIGKILL)
            else:
                projects.cluster.restart(victim)
            Path(ctl, "gate").touch()
            client.communicate(timeout=90)
            again, _ = projects.open(name, store)  # reopening: the next opener hosts a local store
            assert before <= set(rows(again, "SELECT _id, x FROM t ORDER BY _pos")), "committed rows survive"
            assert snapshot(again, prog, go(again, prog, ctl)) == oracle(prog)
        finally:
            Path(ctl, "gate").touch()
            for pid in [client.pid, *pids(ctl)]:
                if pid != os.getpid() and alive(pid):
                    os.kill(pid, signal.SIGKILL)

    check()


# ── concurrent clients ──────────────────────────────────────────────────────────

INITIAL = [(f"k{i}", 0) for i in range(3)]
CLIENT = """
import json, os, time
import fieldgraph as fg
from programs import affine
{open_line}
t = p.table("t")
t["y"] = fg.op(affine)(t.x, 2, 1, "")
end = time.monotonic() + 60
while not os.path.exists({gate!r}) and time.monotonic() < end:
    time.sleep(0.005)
out = []
for op in {ops!r}:
    try:
        if op[0] == "append":
            t.append([{{"id": op[1], "x": op[2]}}])
        elif op[0] == "update":
            t.update(op[1], x=op[2])
        elif op[0] == "delete":
            t.delete(op[1])
        else:
            assert p.run(t.y).wait(60).status == "succeeded"
        ok = True
    except Exception:
        ok = False
    seen = [[r["_id"], r["x"]] for r in p.sql("SELECT _id, x FROM t ORDER BY _pos").to_pylist()]
    out.append([ok, seen])
print(json.dumps(out))
"""


def replay(order: list[tuple[int, tuple]]) -> tuple[list[bool], list[list]]:
    """Outcomes and the state after each op of one serial order."""
    state, oks, states = dict(INITIAL), [], []
    for _, op in order:
        ok = (op[0] == "append") != (op[1] in state) if op[0] != "run" else True
        if ok and op[0] in ("append", "update"):
            state[op[1]] = op[2]
        elif ok and op[0] == "delete":
            del state[op[1]]
        oks.append(ok)
        states.append([[k, v] for k, v in state.items()])
    return oks, states


def merges(lists: list[list]):
    if not any(lists):
        yield []
        return
    for i, rest in enumerate(lists):
        if rest:
            for tail in merges([*lists[:i], rest[1:], *lists[i + 1 :]]):
                yield [rest[0], *tail]


def serializable(ops: list[list[tuple]], logs: list[list], final: list[list]) -> bool:
    tagged = []
    for c, client in enumerate(ops):
        tagged.append([(c, op) for op in client])
    for order in merges(tagged):
        oks, states = replay(order)
        if states[-1] != final:
            continue
        nexts = [len(order)] * len(order)
        for k, (c, _) in enumerate(order):
            later = [j for j in range(k + 1, len(order)) if order[j][0] == c]
            nexts[k] = later[0] if later else len(order)
        seen, good = [iter(log) for log in logs], True
        for k, ((c, _), ok) in enumerate(zip(order, oks)):
            got_ok, got_state = next(seen[c])
            good = good and got_ok == ok and got_state in states[k : nexts[k]]
        if good:
            return True
    return False


ids = st.sampled_from([f"k{i}" for i in range(5)])
client_ops = st.lists(
    st.one_of(
        st.tuples(st.just("append"), ids, st.integers(1, 99)),
        st.tuples(st.just("update"), ids, st.integers(1, 99)),
        st.tuples(st.just("delete"), ids),
        st.tuples(st.just("run")),
    ),
    min_size=1,
    max_size=3,
)


def test_concurrent_clients_are_serializable(p, request, tmp_path):
    projects = Projects(request)

    @bounded(4)
    @given(ops=st.lists(client_ops, min_size=2, max_size=3))
    def check(ops):
        q, store = projects.new()
        t = q.table("t", [{"id": i, "x": x} for i, x in INITIAL])
        t["y"] = fg.op(__import__("programs").affine)(t.x, 2, 1, "")
        assert q.run(t.y).wait(60).status == "succeeded"
        gate, env = tmp_path / f"gate-{uuid.uuid4().hex[:6]}", {"PYTHONPATH": str(Path(__file__).parent)}
        line = projects.open_line(q.name, store)
        procs = [
            start_script(
                CLIENT.format(open_line=line, gate=str(gate), ops=c), tmp_path / f"c{n}-{gate.name}", env
            )
            for n, c in enumerate(ops)
        ]
        try:
            gate.touch()
            outs = [proc.communicate(timeout=90) for proc in procs]
        finally:
            for proc in procs:
                if proc.poll() is None:
                    proc.kill()
        assert all(proc.returncode == 0 for proc in procs), [err[-2000:] for _, err in outs]
        logs = [json.loads(out) for out, _ in outs]
        final = [list(r) for r in rows(q, "SELECT _id, x FROM t ORDER BY _pos")]
        assert serializable(ops, logs, final), f"no serial order gives {final} and the reads {logs}"
        assert q.run(t.y).wait(60).status == "succeeded"
        assert rows(q, "SELECT _id, y FROM t ORDER BY _pos") == [(i, (2 * x + 1) % 997) for i, x in final]

    check()
