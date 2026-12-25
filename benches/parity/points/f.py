"""F: parallelism. One and four workers against a single process and a four-process script on
the same four cores, plus the blocked-upload independence case (requirements.md:287 step 3)."""

from .base import Point, add
from .common import flow

LEAF = '''def heavy(x: int, salt: int) -> int:
    h = x + salt
    for _ in range(640):
        h = (h * 1103515245 + 12345) & 0xFFFFFFFF
    return h
'''


def workers(id, n):
    body = ('from "ops/gen.py" import numbers\nfrom "ops/leaf.py" import heavy\n'
            "store let input = numbers(40000)\nlet out = heavy(input.value, salt = {salt})\n"
            f"tune * {{ replicas = {n} }}\n")
    return Point(id=id, family="F", title=f"~100 us/row map over 40k rows, {n} worker(s) vs {n} process(es)",
                 files=flow(body, {"ops/leaf.py": LEAF}), deps=False, seeds=["flow.tlane:input"],
                 target="flow.tlane:out", table="flow.tlane:out", columns={"value": "num"},
                 py_setup=("f", "setup", {}), py_job=("f", "heavy", {"processes": n}), min_pairs=4, max_pairs=8)


add(workers("F1", 1), workers("F2", 4))


INDEPENDENT = '''import numpy as np


def big(n: int, salt: int) -> bytes:
    return np.full(n, salt % 251, np.uint8).tobytes()


def size(data: bytes) -> int:
    return len(data)


def numbers(n: int, salt: int) -> list[int]:
    return list(range(salt, salt + n))


def shift(x: int, salt: int) -> int:
    return x + salt
'''

HELD = 5 << 20  # A's 8 MiB value is held; B's and D's small tables are not


def held_upload(lab, p, salt):
    """requirements.md:287 step 3: hold A's upload open; B and D must finish and a status request
    must return before A is released. The run is detached and followed by its own ID."""
    import time

    import tlproj
    project = lab.project
    lab.stub.faults(hold={"min_bytes": HELD})
    start = time.perf_counter()
    facts = {"a_held": False}
    try:
        submitted, _ = project.cli("run", "flow.tlane", "--detach", store=True)
        run_id = submitted["run_id"]
        # Release within the documented outage budget (requirements.md:166: 15 s retry plus
        # 5 s in flight); a longer hold would rightly fail the run.
        deadline = start + 15
        while time.perf_counter() < deadline:
            held = lab.stub.stats()["held"]
            status, status_s = project.cli("status", run_id, store=True)
            if status.get("status") not in (None, "running", "pending", "queued"):
                break  # finished or failed before the check could hold A
            facts["last_status"] = {k: status.get(k) for k in ("status", "completed_rows", "leases")}
            facts["held_bytes"] = held
            # Only success advances the branch, so "B and D finished" is read from status: b and
            # d complete 1,000 rows each (both salted, so neither is cached) while A is held.
            if held and status.get("completed_rows", 0) >= 2000:
                facts.update(a_held=True, status_s=status_s, d_ready_s=time.perf_counter() - start)
                break
            time.sleep(0.1)
    finally:
        lab.stub.faults()
    result, _ = project.cli("wait", run_id, store=True)
    if result.get("status") != "succeeded":
        raise tlproj.RunFailed(f"held run: {result}")
    return {**result, "facts": facts}, time.perf_counter() - start


def independent(records, row):
    facts = row.get("facts") or {}
    if not facts.get("a_held"):
        return [f"B and D did not finish with a status reply while A's upload was held (15 s): {facts}"]
    return []


add(Point(id="F3", family="F", title="A's upload held: B and D finish and status returns before A is released",
          files=flow('from "ops/ind.py" import big, size, numbers, shift\n'
                     f"store let a = big({8 << 20}, salt = {{salt}})\nlet c = size(a.value)\n"
                     "store let b = numbers(1000, salt = {salt})\nlet d = shift(b.value, salt = {salt})\n",
                     {"ops/ind.py": INDEPENDENT}),
          deps=True, target="flow.tlane", action=held_upload, check=independent, min_pairs=3, max_pairs=3,
          budget_source="docs/requirements.md:208,287"))
