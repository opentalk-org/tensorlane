"""Hosted joined-worker + Moto R2 verification of cold-start Auto pilot sampling."""
import json
import socket
import threading

PILOT_PY = """
from collections.abc import Iterator
from pathlib import Path
import os
import socket

CHUNK = 1_572_864
STANDALONE = 4_250_000  # > 4 MiB PACKED so each promoted blob uploads as a <= 16 MiB standalone PUT

def make_blob(x: int) -> Path:
    path = Path(os.environ["TMPDIR"]) / f"pilot_{x}.bin"
    path.write_bytes(bytes([65 + (x % 26)]) + x.to_bytes(4, "little") + b"\\0" * (CHUNK - 5))
    return path

def make_standalone(x: int) -> Path:
    path = Path(os.environ["TMPDIR"]) / f"pilot_big_{x}.bin"
    path.write_bytes(bytes([65 + (x % 26)]) + x.to_bytes(4, "little") + b"\\0" * (STANDALONE - 5))
    return path

def sum_blobs(xs: Iterator[Path]) -> int:
    total = 0
    for p in xs:
        assert p.stat().st_size in (CHUNK, STANDALONE)
        with p.open("rb") as f:
            total += f.read(1)[0]
    return total

def sum_fail_once(xs: Iterator[Path]) -> int:
    total = 0
    for p in xs:
        assert p.stat().st_size == CHUNK
        with p.open("rb") as f:
            total += f.read(1)[0]
    with socket.create_connection(("127.0.0.1", __FAIL_ONCE_PORT__), timeout=5) as s:
        if s.recv(1) == b"F":
            raise RuntimeError("injected hosted consumer crash")
    return total
"""

CHEAP_CFG = json.dumps({
    "mode": "break_even",
    "min_break_even": 1,
    "gc_pricing": {
        "storage_usd_per_gb_day": 500,
        "worker_usd_per_s": 0.0001,
        "expected_reuses": 0,
        "retention_days": 1,
        "min_break_even": 1,
    },
})

EXPENSIVE_CFG = json.dumps({
    "mode": "break_even",
    "min_break_even": 1,
    "gc_pricing": {
        "storage_usd_per_gb_day": 0.01,
        "worker_usd_per_s": 10000,
        "expected_reuses": 2,
        "retention_days": 1,
        "min_break_even": 1,
    },
})


def _expected_sum(n):
    return sum(65 + (i % 26) for i in range(n))


def exercise(client, fixture, branch, scale):
    """Run cold-start pilot drop, small-job blob promotion, and retry on hosted R2."""
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.bind(("127.0.0.1", 0))
    srv.listen(2)
    port = srv.getsockname()[1]

    def _serve():
        try:
            for reply in (b"F", b"O"):
                conn, _ = srv.accept()
                with conn:
                    conn.sendall(reply)
        finally:
            srv.close()

    thread = threading.Thread(target=_serve, daemon=True)
    thread.start()

    scale(2)
    try:
        store = branch[:2]
        client(*store, "gc", "--config", "set", CHEAP_CFG)
        (fixture.checkout / "pilot.py").write_text(PILOT_PY.replace("__FAIL_ONCE_PORT__", str(port)))
        xs64 = "[" + ", ".join(str(i) for i in range(64)) + "]"
        xs12 = "[" + ", ".join(str(i) for i in range(12)) + "]"
        (fixture.checkout / "pilot.tlane").write_text(
            'from "pilot.py" import make_blob, make_standalone, sum_blobs, sum_fail_once\n'
            f"let xs64 = {xs64}\n"
            "let payload64 = make_blob(xs64.value)\n"
            "let answer64 = sum_blobs(payload64.value group all)\n"
            f"let xs12 = {xs12}\n"
            "let payload12 = make_standalone(xs12.value)\n"
            "let answer12 = sum_blobs(payload12.value group all)\n"
            "let retry_payload = make_blob(xs64.value)\n"
            "let retry_answer = sum_fail_once(retry_payload.value group all)\n"
        )
        client("check", "--update-lock", "--codegen")

        # 1. Cold-start 64x1.5 MiB auto stage drops mid-job with 0 R2 PUTs for the intermediate.
        fixture.wire.cut("pilot setup")
        res = json.loads(client(*branch, "run", "pilot.tlane:answer64", "--json"))
        fixture.succeeded(res)
        reqs = fixture.wire.cut("hosted cold-start pilot drop")
        puts = [r for r in reqs if r["method"] == "PUT"]
        # Only the tiny literal `xs64` + tiny scalar `answer64` tables are uploaded; zero /blobs/ PUTs!
        assert all("/blobs/" not in r["path"] for r in puts), puts
        assert len(puts) == 2, puts
        ans = json.loads(client(*branch, "sql", 'SELECT value FROM "pilot.tlane:answer64"', "--json"))
        assert ans == [{"value": _expected_sum(64)}], ans
        fixture.wire.cut("pilot answer64 read")

        err = client(*branch, "sql", 'SELECT value FROM "pilot.tlane:payload64"', "--json", fail=True)
        assert b"was not stored" in err and b"store" in err, err

        # 2. Cold-start 12x4.25 MiB (< 32 rows, < 64 MiB) conservatively stores and promotes pilot blobs to R2.
        res12 = json.loads(client(*branch, "run", "pilot.tlane:answer12", "--json"))
        fixture.succeeded(res12)
        reqs12 = fixture.wire.cut("hosted cold-start pilot store")
        assert sum(1 for r in reqs12 if "/blobs/" in r["path"] and r["method"] == "PUT") == 12, reqs12
        stored12 = json.loads(
            client(*branch, "sql", 'SELECT count(*) AS n FROM "pilot.tlane:payload12"', "--json")
        )
        assert stored12 == [{"n": 12}], stored12
        fixture.wire.cut("pilot payload12 read")

        # 3. Consumer crash after cold-start drop -> linked `tl retry` succeeds with 0 PlanStale & 0 blob PUTs.
        failed = json.loads(client(*branch, "run", "pilot.tlane:retry_answer", "--json", fail=True))
        assert failed.get("status") == "failed", failed
        reqs_fail = fixture.wire.cut("hosted pilot failed attempt")
        assert all("/blobs/" not in r["path"] for r in reqs_fail if r["method"] == "PUT"), reqs_fail

        # Flip pricing to expensive before retry; frozen `auto_drops` must keep retry deterministic.
        client(*store, "gc", "--config", "set", EXPENSIVE_CFG)
        retried = json.loads(client(*branch, "retry", failed["run_id"], "--json"))
        fixture.succeeded(retried)
        reqs_retry = fixture.wire.cut("hosted pilot retry")
        assert all("/blobs/" not in r["path"] for r in reqs_retry if r["method"] == "PUT"), reqs_retry
        ans_retry = json.loads(client(*branch, "sql", 'SELECT value FROM "pilot.tlane:retry_answer"', "--json"))
        assert ans_retry == [{"value": _expected_sum(64)}], ans_retry
        fixture.wire.cut("pilot retry read")
        thread.join(timeout=5)
    finally:
        scale(1)
