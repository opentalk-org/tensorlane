"""Attempts of calls that read an iterator repeat everything read before."""
import socket
import threading

from sdk_project import pipeline
from sdk_retry import invoke


def test_an_iterator_call_is_repeated_after_its_timeout(repo):
    # A stalled call never told which rows it had read, so its retries were
    # skipped. The next attempt reads them all again.
    server = socket.create_server(("127.0.0.1", 0))
    pipeline(repo, """
from "leaf.py" import total, running, Total, Steps
deterministic actor whole = Total(start = 10)
deterministic actor steps = Steps(start = 10)
let numbers = [1, 2, 3]
let sums = total(numbers.value group all)
let sides = running(numbers.value group all)
let state = whole(numbers.value group all)
let states = steps(numbers.value group all)
tune total { retries = 2, timeout = 2s }
tune running { retries = 2, timeout = 2s }
tune whole { retries = 2, timeout = 2s }
tune steps { retries = 2, timeout = 2s }
""", f"""
import socket, time
from typing import Iterator

def stall(name: bytes) -> None:
    with socket.create_connection(("127.0.0.1", {server.getsockname()[1]})) as peer:
        peer.sendall(name)
        if peer.recv(1) == b"n":
            time.sleep(30)

def total(xs: Iterator[int]) -> int:
    result = sum(xs)
    stall(b"t")
    return result

def running(xs: Iterator[int]) -> Iterator[int]:
    result = 0
    for x in xs:
        result += x
        yield result
    stall(b"r")

class Total:
    def __init__(self, start: int) -> None:
        self.total = start

    def __call__(self, xs: Iterator[int]) -> int:
        self.total += sum(xs)
        stall(b"w")
        return self.total

class Steps:
    def __init__(self, start: int) -> None:
        self.total = start

    def __call__(self, xs: list[int]) -> Iterator[int]:
        for x in xs:
            self.total += x
            yield self.total
        stall(b"s")
""")
    calls = []

    def answer():
        while True:
            client, _ = server.accept()
            with client:
                name = client.recv(1)
                calls.append(name)
                client.sendall(b"n" if calls.count(name) == 1 else b"y")

    threading.Thread(target=answer, daemon=True).start()
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    assert sorted(calls) == [b"r", b"r", b"s", b"s", b"t", b"t", b"w", b"w"]
    for name, expected in {"state": [16], "states": [11, 13, 16]}.items():
        rows = invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}" ORDER BY _pos')
        assert [row["value"] for row in rows] == expected, name
    for name, expected in (("sums", [6]), ("sides", [1, 3, 6])):
        rows = invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}" ORDER BY _pos')
        assert [row["value"] for row in rows] == expected


def test_an_iterator_call_is_repeated_after_it_failed_sooner(repo):
    # An attempt that failed at an earlier item than the one before it used up
    # the remaining attempts, and hid the error of the function.
    server = socket.create_server(("127.0.0.1", 0))
    pipeline(repo, """
from "leaf.py" import total, running
let numbers = [1, 2, 3, 4, 5, 6]
let sums = total(numbers.value group all)
let sides = running(numbers.value group all)
tune total { retries = 4 }
tune running { retries = 4 }
""", f"""
import socket
from typing import Iterator

def visit(name: str, x: int) -> None:
    with socket.create_connection(("127.0.0.1", {server.getsockname()[1]})) as peer:
        peer.sendall(f"{{name}}{{x}}".encode())
        if peer.recv(1) == b"n":
            raise ValueError(f"boom {{x}}")

def total(xs: Iterator[int]) -> int:
    result = 0
    for x in xs:
        visit("t", x)
        result += x
    return result

def running(xs: Iterator[int]) -> Iterator[int]:
    result = 0
    for x in xs:
        visit("r", x)
        result += x
        yield result
""")
    # The item at which each attempt fails.
    plans = {"t": [5, 2, 4], "r": [5, 2, 4]}

    def answer():
        while True:
            client, _ = server.accept()
            with client:
                name, *item = client.recv(9).decode()
                failed = plans[name][:1] == [int("".join(item))]
                if failed:
                    plans[name].pop(0)
                client.sendall(b"n" if failed else b"y")

    threading.Thread(target=answer, daemon=True).start()
    assert invoke(repo, "run", "flow.tlane")["status"] == "succeeded"
    assert plans == {"t": [], "r": []}
    for name, expected in (("sums", [21]), ("sides", [1, 3, 6, 10, 15, 21])):
        rows = invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}" ORDER BY _pos')
        assert [row["value"] for row in rows] == expected


def test_an_iterator_call_is_repeated_after_many_live_pages(repo):
    # A live producer sends about one page per row. Reading more than 64 pages
    # used up all attempts.
    server = socket.create_server(("127.0.0.1", 0))
    pipeline(repo, """
from "leaf.py" import feed, total
let count = [200]
let numbers = feed(count.value)
let answer = total(numbers.value group all)
tune feed { cpu = 0.25, ram = 512MB, disk = 1GB }
tune total { retries = 2, cpu = 0.25, ram = 512MB, disk = 1GB }
""", f"""
import socket, time
from typing import Iterator

def feed(count: int) -> Iterator[int]:
    for i in range(count):
        time.sleep(0.02)
        yield i

def total(xs: Iterator[int]) -> int:
    result = sum(xs)
    with socket.create_connection(("127.0.0.1", {server.getsockname()[1]})) as peer:
        if peer.recv(1) == b"n":
            raise ValueError("boom")
    return result
""")
    calls = []

    def answer():
        while True:
            client, _ = server.accept()
            with client:
                calls.append(1)
                client.sendall(b"n" if len(calls) == 1 else b"y")

    threading.Thread(target=answer, daemon=True).start()
    run = invoke(repo, "run", "flow.tlane")
    assert (run["status"], len(calls)) == ("succeeded", 2), run
    assert invoke(repo, "sql", 'SELECT value FROM "flow.tlane:answer"') == [{"value": sum(range(200))}]


def test_calls_with_files_are_repeated(repo):
    # Every read or write of a file ended the attempts of a call, and one
    # stalled row failed the whole table.
    server = socket.create_server(("127.0.0.1", 0))
    pipeline(repo, """
from "leaf.py" import make, size, total, wait, flow, write, Total
deterministic actor whole = Total(start = 10)
let numbers = [1, 2]
let files = make(numbers.value)
let sums = total(files.value group all)
let streamed = flow(files.value group all)
let state = whole(files.value group all)
let rows = wait(files.value, name = "rows")
let alone = wait(files.value, name = "alone")
let copies = write(numbers.value group all)
let sizes = size(copies.value)
tune total { retries = 2 }
tune flow { retries = 2 }
tune whole { retries = 2 }
tune write { retries = 2 }
tune rows { retries = 2, timeout = 3s }
tune alone { timeout = 3s }
""", f"""
import socket, tempfile, time
from pathlib import Path
from typing import Iterator

def first(name: str) -> bool:
    with socket.create_connection(("127.0.0.1", {server.getsockname()[1]})) as peer:
        peer.sendall(name[:1].encode())
        return peer.recv(1) == b"n"

def fail(name: str) -> None:
    if first(name):
        raise ValueError(name)

def make(x: int) -> Path:
    path = Path(tempfile.mkdtemp()) / f"{{x}}.bin"
    path.write_bytes(bytes(70000 * x))
    return path

def size(file: Path) -> int:
    return len(file.read_bytes())

def total(files: list[Path]) -> int:
    result = sum(map(size, files))
    fail("total")
    return result

def flow(files: Iterator[Path]) -> int:
    result = sum(map(size, files))
    fail("flow")
    return result

def wait(file: Path, name: str) -> int:
    n = size(file)
    if n == 140000 and first(name):
        time.sleep(100)
    return n

def write(xs: Iterator[int]) -> Iterator[Path]:
    for x in xs:
        yield make(x)
    fail("copies")

class Total:
    def __init__(self, start: int) -> None:
        self.total = start

    def __call__(self, files: list[Path]) -> int:
        self.total += sum(map(size, files))
        fail("whole")
        return self.total
""")
    calls = []

    def answer():
        while True:
            client, _ = server.accept()
            with client:
                name = client.recv(1)
                calls.append(name)
                client.sendall(b"n" if calls.count(name) == 1 else b"y")

    threading.Thread(target=answer, daemon=True).start()
    expected = {
        "sums": [210000],
        "streamed": [210000],
        "state": [210010],
        "rows": [70000, 140000],
        "sizes": [70000, 140000],
    }
    for name, values in expected.items():
        run = invoke(repo, "run", f"flow.tlane:{name}")
        assert run["status"] == "succeeded", (name, run)
        rows = invoke(repo, "sql", f'SELECT value FROM "flow.tlane:{name}" ORDER BY _pos')
        assert [row["value"] for row in rows] == values, name
    run = invoke(repo, "run", "flow.tlane:alone", status=3)
    assert (run["status"], run["completed_rows"]) == ("partial", 1), run
    assert sorted(calls) == [b"a", b"c", b"c", b"f", b"f", b"r", b"r", b"t", b"t", b"w", b"w"]
