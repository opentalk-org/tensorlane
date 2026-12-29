"""One worker per lease, including many small frames and failed shutdown."""
import json
import socket

import pytest

from sdk_project import pipeline, repo
from sdk_retry import invoke


def test_row_sessions_span_pages_but_never_assignments(repo):
    import tensorlane as tl

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(4)
        pipeline(repo, """
from "leaf.py" import expand, increment
external rows: { key id:int, x:int }
let pairs = expand(rows.x)
let out = increment(pairs.value, @batch<=8)
""", f"""
import json, os, socket
seen = set()

def observe(op:str, xs:list[int])->None:
    seen.add(op)
    assert len(seen) == 1
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
        link.sendto(json.dumps([op, os.getpid(), xs]).encode(), {witness.getsockname()!r})

def expand(x:int)->list[int]:
    observe("expand", [x])
    return [x, x + 100]

def increment(xs:list[int])->list[int]:
    observe("increment", xs)
    return [x + 7 for x in xs]
""")
        rows = tl.connect(repo).table("flow.tlane:rows")
        for i in range(9):
            rows.append([{"id": i, "x": i % 4}])

        def run(shift):
            status = invoke(repo, "run", "flow.tlane:out")
            assert status["leases"] == 2 and status["completed_rows"] == 36, status
            observed = {"expand": [], "increment": []}
            processes = {key: set() for key in observed}
            while sum(map(len, observed.values())) < 27:
                op, pid, xs = json.loads(witness.recv(4096))
                processes[op].add(pid)
                observed[op].extend(xs)
            inputs = [i % 4 for i in range(9)]
            nested = [x + extra for x in inputs for extra in (0, 100 + shift - 7)]
            assert observed == {"expand": inputs, "increment": nested}
            result = invoke(repo, "sql", 'select value from "flow.tlane:out" order by _pos')
            assert result == [{"value": x + shift} for x in nested]
            assert invoke(repo, "run", "flow.tlane:out")["leases"] == 0
            witness.setblocking(False)
            with pytest.raises(BlockingIOError):
                witness.recv(1)
            witness.settimeout(4)
            assert all(len(pids) == 1 for pids in processes.values()), processes
            assert processes["expand"].isdisjoint(processes["increment"])
            return set.union(*processes.values())

        first = run(7)
        # Change the outputs of both operators. Neither session may cross
        # a lease boundary even though both still use the same import root.
        code = (repo / "leaf.py").read_text()
        pipeline(repo, (repo / "flow.tlane").read_text(),
                 code.replace("x + 100", "x + 101").replace("x + 7", "x + 8"))
        assert first.isdisjoint(run(8))


@pytest.mark.parametrize("kind", ["cancel", "exit", "ok"])
@pytest.mark.parametrize("shape", ["map", "expand"])
def test_worker_exit_precedes_publication(repo, shape, kind):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.bind(("127.0.0.1", 0))
        gate.settimeout(6)
        body, result = ("int", "x * 2") if shape == "map" else ("list[int]", "[x * 2]")
        pipeline(repo, """
from "leaf.py" import emit, finish
let data = [1, 2, 3]
let expanded = emit(data.value)
let out = finish(expanded.value)
""", f"""
import atexit, os, socket

def emit(x:int)->list[int]:
    return [x]

def hold():
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
        link.settimeout(12)
        link.sendto(b"exiting", {gate.getsockname()!r})
        if link.recv(8) != b"ok":
            os._exit(17)

def finish(x:int)->{body}:
    if x == 3:
        atexit.register(hold)
    return {result}
""")
        rid = invoke(repo, "run", "flow.tlane:out", "--detach")["run_id"]
        signal, peer = gate.recvfrom(1024)
        assert signal == b"exiting"
        try:
            assert invoke(repo, "branch") == []
            before = invoke(repo, "status", rid, "--workers")
            assert sum(before["workers"].values()) > 0
            if kind == "cancel":
                assert invoke(repo, "cancel", rid)["cancelled"]
        finally:
            if kind != "cancel":
                gate.sendto(kind.encode(), peer)
        done = invoke(repo, "wait", rid, status=int(kind != "ok"))
        assert done == invoke(repo, "status", rid)
        if kind == "ok":
            assert done["status"] == "succeeded"
            query = 'select value from "flow.tlane:out" order by _pos'
            assert invoke(repo, "sql", query) == [{"value": i} for i in [2, 4, 6]]
            assert invoke(repo, "run", "flow.tlane:out")["leases"] == 0
        else:
            assert done["status"] == ("cancelled" if kind == "cancel" else "failed")
            assert invoke(repo, "branch") == []
            if kind == "exit":
                assert "worker process failed" in done["error"], done
