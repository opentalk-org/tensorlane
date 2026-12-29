"""A live-fed 1->1 map keeps the rows that succeeded when some rows raise.

The producer and the map run in one run, so the map consumes the producer's
stream before its table is sealed (docs/requirements.md: `partial` for
unresolved row failures with committed siblings)."""
import socket

from sdk_project import kill_isolated_host, pipeline, repo
from sdk_retry import invoke


def test_streamed_map_keeps_successes_and_retries_only_failed_rows(repo):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(5)
        pipeline(repo, """
from "leaf.py" import produce, score
let data = produce(6)
let result = score(data.value)
""", f"""
import os
import socket
from typing import Iterator

def produce(n: int) -> Iterator[int]:
    for i in range(n):
        yield i

def score(x: int) -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as report:
        report.sendto(bytes([x]), {witness.getsockname()!r})
    if x in (1, 3) and not os.path.exists({str(repo / "healed")!r}):
        raise ValueError(f"bad row {{x}}")
    return x * 10
""")
        target = "flow.tlane:result"
        branch = invoke(repo, "branch")
        first = invoke(repo, "run", target, status=3)
        assert first["status"] == "partial", first
        assert first["failed_rows"] == 2 and first["completed_rows"] == 6 + 4, first
        assert sorted(witness.recv(1)[0] for _ in range(6)) == list(range(6))
        assert invoke(repo, "branch") == branch, "only success moves the branch"
        errors = invoke(repo, "sql", f"SELECT message, traceback FROM errors WHERE job = '{first['run_id']}'")
        assert sorted(e["message"] for e in errors) == ["ValueError: bad row 1", "ValueError: bad row 3"]
        assert all("leaf.py:" in e["traceback"] for e in errors)

        kill_isolated_host(repo)
        (repo / "healed").touch()
        done = invoke(repo, "retry", "--only-errors")
        assert done["status"] == "succeeded", done
        # Only the two failed rows run again; the four successes were retained.
        assert sorted(witness.recv(1)[0] for _ in range(2)) == [1, 3]
        rows = invoke(repo, "sql", f'SELECT value FROM "{target}" ORDER BY _pos')
        assert rows == [{"value": i * 10} for i in range(6)]
        witness.setblocking(False)
        try:
            extra = witness.recv(1)
        except BlockingIOError:
            extra = None
        assert extra is None, f"unexpected recomputation of row {extra!r}"
