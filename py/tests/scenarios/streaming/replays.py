"""Failed attempts that kept much output, and files that must arrive unchanged."""
import socket
import threading
from contextlib import contextmanager

import tensorlane as tl

from scenarios.cache.identity import rows
from sdk_project import pipeline
from sdk_retry import invoke

FAILS = """
import socket

def fails(name: str) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.settimeout(20)
        s.sendto(name.encode(), ("127.0.0.1", PORT))
        return s.recv(9) == b"fail"
"""


@contextmanager
def fail_once():
    """Answers every name with `fail` the first time and `pass` afterwards."""
    server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    server.bind(("127.0.0.1", 0))
    seen = set()

    def serve():
        while (message := server.recvfrom(99))[0] != b"stop":
            server.sendto(b"pass" if message[0] in seen else b"fail", message[1])
            seen.add(message[0])

    thread = threading.Thread(target=serve)
    thread.start()
    try:
        yield FAILS.replace("PORT", str(server.getsockname()[1]))
    finally:
        server.sendto(b"stop", server.getsockname())
        thread.join()
        server.close()


def test_retry_after_much_verified_output(repo):
    # One limit bounded what an attempt kept and a smaller one what a retry
    # would read back.
    with fail_once() as fails:
        pipeline(repo, """
from "leaf.py" import make, tiny
let large = make(18000, bad = 17500)
let long = tiny(68000, bad = 67000)
""", """
from collections.abc import Iterator
""" + fails + """
def make(n: int, bad: int) -> Iterator[str]:
    for i in range(n):
        if i == bad and fails("make"):
            raise ValueError("boom")
        yield f"{i:06d}" * 700

def tiny(n: int, bad: int) -> Iterator[int]:
    for i in range(n):
        if i == bad and fails("tiny"):
            raise ValueError("boom")
        yield i
""")
        for table, count in (("large", 18000), ("long", 68000)):
            failed = invoke(repo, "run", f"flow.tlane:{table}", status=1)
            assert "ValueError: boom" in failed["error"], failed
            assert invoke(repo, "retry")["status"] == "succeeded"
            found = rows(repo, table, "count(DISTINCT value) AS a, count(*) AS b", order="")
            assert found == [(count, count)]


def test_generator_actor_restarts_from_its_last_state(repo):
    with fail_once() as fails:
        pipeline(repo, """
from "leaf.py" import Early, Late
let n = [1, 2, 3]
deterministic actor a = Early(start = 0)
deterministic actor b = Late(start = 0)
let early = a(n.value)
let late = b(n.value)
tune * { retries = 3 }
""", """
from collections.abc import Iterator
""" + fails + """
class Early:
    def __init__(self, start: int):
        self.total = start

    def __call__(self, x: int) -> Iterator[int]:
        self.total += x
        if x == 2 and fails("early"):
            raise ValueError("boom")
        yield self.total

class Late:
    def __init__(self, start: int):
        self.total = start

    def __call__(self, x: int) -> Iterator[int]:
        self.total += x
        yield self.total
        if x == 2 and fails("late"):
            raise ValueError("boom")
        yield -self.total
""")
        invoke(repo, "run", "flow.tlane")
        assert rows(repo, "early") == [1, 3, 6]
        assert rows(repo, "late") == [1, -1, 3, -3, 6, -6]


def test_generator_that_hangs_after_a_row_is_tried_again(repo):
    # A raise at the same point was retried, a deadline failed the run.
    with fail_once() as fails:
        pipeline(repo, """
from "leaf.py" import pages
let docs = [1, 2, 3]
let out = pages(docs.value)
tune out { retries = 2, timeout = 2s }
""", """
from collections.abc import Iterator
import time
""" + fails + """
def pages(doc: int) -> Iterator[int]:
    yield doc
    if doc == 2 and fails("pages"):
        time.sleep(30)
    yield doc * 10
""")
        invoke(repo, "run", "flow.tlane")
        assert rows(repo, "out") == [1, 10, 2, 20, 3, 30]


def test_archives_and_mixed_sizes_reach_the_reader(repo):
    # A returned `.tar` file arrived as a directory, and one group could not
    # hold both inline and stored values.
    pipeline(repo, """
from "leaf.py" import pack, kind, sizes
external clips: { key id: int, g: int, audio: blob }
let packs = pack(clips.id)
let kinds = kind(packs.value)
let by_group = sizes(clips.audio group by clips.g)
""", """
import tarfile
import tempfile
from pathlib import Path

def pack(n: int) -> Path:
    root = Path(tempfile.mkdtemp())
    (root / "src").mkdir()
    (root / "src" / "a.txt").write_text(str(n))
    out = root / "bundle.tar"
    with tarfile.open(out, "w", format=tarfile.GNU_FORMAT) as archive:
        archive.add(root / "src", arcname=".")
    return out

def kind(path: Path) -> str:
    return "file" if path.is_file() else "directory"

def sizes(clips: list[Path]) -> list[int]:
    return [len(clip.read_bytes()) for clip in clips]
""")
    clips = tl.connect(repo).table("flow.tlane:clips")
    clips.append([{"id": 1, "g": 1, "audio": b"abc"}])
    clips.append([{"id": 2, "g": 1, "audio": b"x" * 65_537}])
    invoke(repo, "run", "flow.tlane")
    assert rows(repo, "kinds") == ["file", "file"]
    assert rows(repo, "by_group") == [3, 65_537]


def test_linked_retry_reads_only_appended_rows(repo):
    # The retry kept the finished call, but not which of its rows were new.
    with fail_once() as fails:
        pipeline(repo, """
from "leaf.py" import clean, score
external src: { key id: int, v: int }
let cleaned = clean(src.v)
let scored = score(cleaned.value)
""", fails + """
def clean(v: int) -> int:
    return v + 1

def score(v: int) -> int:
    if v > 1000 and fails(str(v)):
        raise ValueError("boom")
    return v * 10
""")
        source = tl.connect(repo).table("flow.tlane:src")
        source.append([{"id": i, "v": i} for i in range(300)])
        invoke(repo, "run", "flow.tlane:scored")
        source.append([{"id": 1000, "v": 1000}])
        assert "ValueError: boom" in invoke(repo, "run", "flow.tlane:scored", status=3)["error"]
        assert invoke(repo, "retry")["completed_rows"] == 1
        assert rows(repo, "scored") == [(i + 1) * 10 for i in [*range(300), 1000]]


def test_a_retry_keeps_a_finished_actor_and_its_reader(repo):
    # The finished actor was planned again, which contradicted its finished
    # reader, so no retry could start.
    with fail_once() as fails:
        pipeline(repo, """
from "leaf.py" import Count, inc, flaky
let n = [1, 2, 3]
actor count = Count()
let counted = count(n.value)
let read = inc(counted.value)
let other = flaky(n.value)
""", fails + """
class Count:
    def __init__(self):
        self.total = 0

    def __call__(self, x: int) -> int:
        self.total += x
        return self.total

def inc(x: int) -> int:
    print("inc", flush=True)
    return x + 1

def flaky(x: int) -> int:
    if x == 2 and fails("flaky"):
        raise ValueError("boom")
    return x
""")
        assert "boom" in invoke(repo, "run", "flow.tlane", status=3)["error"]
        result = invoke(repo, "retry")
        assert result["status"] == "succeeded"
        lines = invoke(repo, "sql", f"SELECT count(*) AS n FROM logs WHERE job = '{result['run_id']}'")
        assert lines == [{"n": 0}]
        assert rows(repo, "read") == [2, 4, 7]


def test_a_retry_repeats_a_temporary_table_for_its_failed_reader(repo):
    # A reader that had finished pinned the rows that the retry makes again.
    # Later it computed everything again, although those rows were equal.
    with fail_once() as fails:
        pipeline(repo, """
from "leaf.py" import inc, total, double, half, Sum
external src: { key id: int, x: int }
actor acc = Sum()
temp let live = inc(src.x)
let done = total(live.value group all)
let part = half(live.value)
let below = half(part.value)
let state = acc(live.value)
let late = double(live.value)
""", "import time\n" + fails + """
def inc(x: int) -> int:
    return x + 1

def total(xs: list[int]) -> int:
    return sum(xs)

def half(x: int) -> int:
    return x // 2

class Sum:
    def __init__(self) -> None:
        self.total = 0

    def __call__(self, x: int) -> int:
        self.total += x
        return self.total

def double(x: int) -> int:
    if x == 41:
        time.sleep(4)
        if fails("double"):
            raise ValueError("boom")
    return 2 * x
""")
        tl.connect(repo).table("flow.tlane:src").append([{"id": i, "x": i} for i in range(41)])
        failed = invoke(repo, "run", "flow.tlane", status=1)
        # The finished reader is what made the retry fail.
        assert (failed["status"], failed["completed_rows"]) == ("failed", 165), failed
        retried = invoke(repo, "retry")
        assert retried["status"] == "succeeded"
        calls = invoke(repo, "sql", f"SELECT sum(rows_out) AS n FROM calls WHERE job = '{retried['run_id']}'")
        assert calls == [{"n": 82}]
        assert rows(repo, "done") == [sum(range(1, 42))]
        assert rows(repo, "late") == [2 * x for x in range(1, 42)]
