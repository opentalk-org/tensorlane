"""One value must reach each branch and the next open consumer before release."""
from concurrent.futures import ThreadPoolExecutor
import socket

import pytest

from sdk_project import pipeline, repo
from sdk_retry import invoke


@pytest.mark.parametrize("join, width", [
    pytest.param(False, 0, id="False"),
    pytest.param(True, 0, id="True"),
    # A large source assignment takes longer to release. Its diagnostic must
    # win even if an interrupted downstream reader can shut down first.
    pytest.param(True, 2048, id="wide"),
])
def test_fanout_descendants_and_one_slot_retry(repo, join, width):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(4)
        if join:
            names = ("answer",)
            values = ", ".join(map(str, range(width)))
            language = f"""
from "leaf.py" import numbers, double, shift, pair
temp let inputs = numbers({values})
temp let left = double(inputs.value)
temp let right = shift(inputs.value)
let answer = pair(left.value, right.value group all)
"""
            observed = {b"source", b"pair 14 10"}
        else:
            names = ("answer", "sum_odds")
            language = """
from "leaf.py" import numbers, pair, total
let inputs = numbers()
let odds = sql`SELECT value FROM ${inputs} WHERE value % 2 = 1`
let answer = pair(inputs.value, inputs.value group all)
let sum_odds = total(odds.value group all)
"""
            observed = {b"source", b"pair 7 7", b"odd 7"}
        parameters = ", ".join(f"_x{i}: int" for i in range(width))
        pipeline(repo, language, f"""
from collections.abc import Iterator
import socket

def signal(message):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as link:
        link.settimeout(12)
        link.sendto(message.encode(), {control.getsockname()!r})
        if link.recv(8) != b"go":
            raise RuntimeError("controlled failure after live delivery")

def numbers({parameters}) -> Iterator[int]:
    yield {"_x7" if width else 7}
    signal("source")
    yield 8
    yield 9

def double(x: int) -> int:
    return x * 2

def shift(x: int) -> int:
    return x + 3

def pair(left: Iterator[int], right: Iterator[int]) -> int:
    a, b = next(left), next(right)
    signal(f"pair {{a}} {{b}}")
    return 3 * (a + sum(left)) + 5 * (b + sum(right))

def total(values: Iterator[int]) -> int:
    first = next(values)
    signal(f"odd {{first}}")
    return first + sum(values)
""")
        run = ("run", "flow.tlane", *names)
        first = invoke(repo, *run, "--detach")["run_id"]
        waiting = {}
        try:
            for _ in observed:
                try:
                    event, peer = control.recvfrom(32)
                except TimeoutError:
                    pytest.fail(str((waiting, invoke(repo, "status", first, "--workers"))))
                waiting[event] = peer
            assert set(waiting) == observed
            live = invoke(repo, "status", first, "--workers")
            assert live["leases"] == sum(live["workers"].values()) == 4
            assert invoke(repo, "branch") == []
        finally:
            for event, peer in waiting.items():
                control.sendto(b"fail" if event == b"source" else b"go", peer)
        failed = invoke(repo, "wait", first, status=1)
        assert failed["status"] == "failed"
        assert "controlled failure after live delivery" in failed["error"], failed["error"]
        assert invoke(repo, "branch") == []

        with ThreadPoolExecutor(1) as pool:
            retry = pool.submit(invoke, repo, "retry", first, "--workers", "1")
            remaining = set(observed)
            while remaining:
                try:
                    event, peer = control.recvfrom(32)
                except TimeoutError:
                    if retry.done():
                        retry.result()
                    pytest.fail(str((remaining, invoke(repo, "status", "--workers"))))
                assert event in remaining
                remaining.remove(event)
                status = invoke(repo, "status", "--workers")
                assert status["retry_of"] == first and sum(status["workers"].values()) == 1
                assert invoke(repo, "branch") == []
                control.sendto(b"go", peer)
            complete = retry.result()
    assert complete["status"] == "succeeded" and complete["leases"] == 4
    assert complete["completed_rows"] == (10 if join else 7)
    assert invoke(repo, "status", first) == failed
    answer = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:answer"')
    assert answer == [{"value": 309 if join else 192}]
    if not join:
        assert invoke(repo, "sql", 'SELECT value FROM "flow.tlane:sum_odds"') == [{"value": 16}]
    hot = invoke(repo, *run)
    assert hot["leases"] == hot["completed_rows"] == 0


@pytest.mark.parametrize('reverse', [False, True])
def test_unequal_temporary_branches_rejoin(repo, reverse):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as busy:
        busy.bind(("127.0.0.1", 0))
        arguments = "long.value, short.value" if reverse else "short.value, long.value"
        pipeline(repo, f"""
from "leaf.py" import numbers, double, shift, pair
temp let inputs = numbers()
temp let short = double(inputs.value)
temp let middle = shift(inputs.value)
temp let long = shift(middle.value)
let answer = pair({arguments} group all)
""", f"""
from collections.abc import Iterator
import socket

def numbers() -> Iterator[int]:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        try:
            gate.bind({busy.getsockname()!r})
        except OSError:
            raise RuntimeError("controlled source failure")
    yield from (7, 8, 9)

def double(x: int) -> int:
    return x * 2

def shift(x: int) -> int:
    return x + 3

def pair(a: Iterator[int], b: Iterator[int]) -> int:
    return 3 * sum(a) + 5 * sum(b)
""")
        run = ("run", "flow.tlane:answer")
        failed = invoke(repo, *run, status=1)
        assert failed["status"] == "failed" and "controlled source failure" in failed["error"]
        assert invoke(repo, "branch") == []
    done = invoke(repo, "retry", failed["run_id"], "--workers", "1")
    assert done["leases"] == 5 and done["completed_rows"] == 13
    assert invoke(repo, "sql", 'SELECT value FROM "flow.tlane:answer"') == [{"value": 366 if reverse else 354}]
    hit = invoke(repo, *run)
    assert hit["leases"] == hit["completed_rows"] == 0
