"""J: feature cost checks. Request and latency assertions taken from the docs, not Python races:
blob descriptor passthrough, watchers, missing-secret rejection, retries, warm runs after a host
restart and repeated reads of one table."""

import time

import tlproj
from .base import MIB, Point, add
from .common import flow

BLOBS = '''from collections.abc import Iterator
from pathlib import Path
import tempfile

from ops._types import Kept


def files(n: int, size: int) -> Iterator[Path]:
    root = Path(tempfile.mkdtemp())
    for i in range(n):
        path = root / str(i)
        path.write_bytes(bytes([i % 251]) * size)
        yield path


def keep(f: Path, salt: int) -> Kept:
    return Kept(data=f, tag=salt)
'''

LEAF = '''import urllib.request


def shift(x: int, salt: int) -> int:
    return x + salt


def flaky(x: int, salt: int) -> int:
    """Row 0 probes the stub with HEAD; the stub answers the first two with 503 (a real transient
    remote failure, set per trial by the hook), so only retries can complete it."""
    if x == 0:
        request = urllib.request.Request("{stub}/pybench", method="HEAD")
        urllib.request.urlopen(request).close()
    return x + salt


def tagged(x: int, token: str) -> int:
    return x + len(token)


def numbers(n: int) -> list[int]:
    return list(range(n))
'''

HEAD = 'from "ops/leaf.py" import shift, flaky, tagged, numbers\n'
SIMPLE = flow(HEAD + "store let input = numbers(1000)\nlet out = shift(input.value, salt = {salt})\n",
              {"ops/leaf.py": LEAF})


def no_blob_payload(records, row):
    moved = [r for r in records if "/blobs/" in r["key"] and r["method"] in ("GET", "PUT", "POST")]
    return [f"{len(moved)} blob payload requests: {[r['op'] for r in moved][:5]}"] if moved else []


def status_watch(lab, p, salt):
    start = time.perf_counter()
    for _ in range(10):
        lab.project.cli("status", store=True)
    return {}, time.perf_counter() - start


def missing_secret(lab, p, salt):
    start = time.perf_counter()
    try:
        lab.project.run("flow.tlane:out")
    except tlproj.RunFailed as error:
        if "secret" not in str(error).lower():
            raise
        wall = time.perf_counter() - start
        return {"status": "rejected", "facts": {"names_secret": "SECRET_ABSENT" in str(error)}}, wall
    raise RuntimeError("a run with a missing secret succeeded")


def under(seconds):
    return lambda records, row: [] if row["elapsed"] < seconds else [f"took {row['elapsed']:.2f}s >= {seconds}s"]


def same_table(lab, p, salt):
    start = time.perf_counter()
    lab.project.sql('SELECT value FROM "flow.tlane:out"')
    return {}, time.perf_counter() - start


def check(id, title, **extra):
    extra.setdefault("files", SIMPLE)
    extra.setdefault("seeds", ["flow.tlane:out"])
    return Point(id=id, family="J", title=title, deps=False, target="flow.tlane:out", min_pairs=5, max_pairs=5,
                 **extra)


add(
    check("J1", "blob descriptor passthrough: 0 payload GET/PUT (4 x 8 MiB)",
          files=flow('type Kept { data: blob, tag: int }\nfrom "ops/blobs.py" import files, keep\n'
                     "store let input = files(4, 8388608)\nlet out = keep(input.value, salt = {salt})\n",
                     {"ops/blobs.py": BLOBS}),
          seeds=["flow.tlane:input"], check=no_blob_payload, budget_source="docs/requirements.md:140"),
    check("J2", "10 status reads by a watcher: 0 store requests", mode="warm", action=status_watch, budget={},
          budget_source="docs/requirements.md:176"),
    check("J3", "missing secret rejected before dispatch in < 1 s",
          files=flow(HEAD + 'let token = secret("SECRET_ABSENT")\nstore let input = numbers(10)\n'
                     "let out = tagged(input.value, token = token)\n", {"ops/leaf.py": LEAF}),
          seeds=[], mode="warm", action=missing_secret, check=under(1.0), budget={},
          budget_source="docs/requirements.md:165"),
    check("J4", "retries=3 recovers two transient failures",
          files=flow(HEAD + "store let input = numbers(1000)\nlet out = flaky(input.value, salt = {salt})\n"
                     "tune flaky { retries = 3 }\n", {"ops/leaf.py": LEAF}),
          seeds=["flow.tlane:input"], check=lambda records, row: [] if sum(
              1 for r in records if r["method"] == "HEAD") == 3 else ["expected 2 failed + 1 successful probe"],
          hook=lambda lab, p, salt: (lab.project.write(p.files(salt)),
                                     lab.stub.faults(slowdown={"method": "HEAD", "every": 1, "count": 2}))),
    check("J5", "warm run after a host restart: 0 requests", mode="warm", budget={},
          hook=lambda lab, p, salt: lab.project.stop(), budget_source="docs/requirements.md:250 run.warm"),
    check("J6", "read of an unchanged table by a warm host", mode="warm", action=same_table, budget={"GET": 1},
          budget_source="docs/requirements.md:251 table.same"),
)
