"""One joined async producer keeps canonical rows while publishing completions."""
import json
import socket
import threading


def exercise(client, project, branch):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(10)
        (project.checkout / "ready.py").write_text(f"""
from collections.abc import Iterator
import asyncio
import socket

control = {control.getsockname()!r}

async def step(x: int) -> int:
    loop = asyncio.get_running_loop()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.setblocking(False)
        await loop.sock_sendto(gate, bytes([x]), control)
        release = await asyncio.wait_for(loop.sock_recv(gate, 4), 20)
        assert release == b"go"
        return x + 5

def combine(items: Iterator[int]) -> int:
    number = 0
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        for item in items:
            gate.sendto(bytes([item]), control)
            number = number * 10 + item
    return number
""")
        (project.checkout / "ready.tlane").write_text("""
from "ready.py" import step, combine
let origin = [1,2,3,4]
let mapped = step(origin.value)
tune mapped {
    concurrency = 4
    profile = "source"
}
let consumed = combine(mapped.value group all, @order="ready")
tune consumed { profile = "consumer" }
""")
        client("check", "--update-lock", "--codegen")
        project.succeeded(json.loads(client(*branch, "run", "ready.tlane:origin", "--json")))
        project.wire.cut("closed async input")
        run = *branch, "run", "ready.tlane:consumed", "--json"
        ident = json.loads(client(*run, "--detach"))["run_id"]
        peers = dict(control.recvfrom(4) for _ in range(4))
        for value in (3, 1, 4, 2):
            control.sendto(b"go", peers[bytes([value])])
            assert control.recv(1) == bytes([value + 5])
        project.succeeded(json.loads(client(*branch, "wait", ident, "--json")))
        assert project.wire.cut("joined live completions")
        for table, expected in (("consumed", [8697]), ("mapped", [6, 7, 8, 9])):
            sql = f'SELECT value FROM "ready.tlane:{table}" ORDER BY _pos'
            assert [r["value"] for r in json.loads(client(*branch, "sql", sql, "--json"))] == expected
            assert project.wire.cut("joined order " + table)
        project.succeeded(json.loads(client(*run)), hit=True)
        assert not project.wire.cut("joined cached completions")


def producer_loss(client, project, branch, spare, scale_second):
    """A live consumer saw provisional rows when its producer node died. Nothing publishes until retry."""
    scale_second(0)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as control:
        control.bind(("127.0.0.1", 0))
        control.settimeout(30)
        (project.checkout / "loss.py").write_text(f"""
from collections.abc import Iterator
import asyncio
import socket

control = {control.getsockname()!r}

async def step(x: int) -> int:
    loop = asyncio.get_running_loop()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.setblocking(False)
        await loop.sock_sendto(gate, bytes([x]), control)
        assert await asyncio.wait_for(loop.sock_recv(gate, 4), 25) == b"go"
        return x + 5

def total(items: Iterator[int]) -> int:
    number = 0
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        for item in items:
            gate.sendto(bytes([item]), control)
            number += item
    return number
""")
        (project.checkout / "loss.tlane").write_text("""
from "loss.py" import step, total
let origin = [1,2,3,4]
let mapped = step(origin.value)
tune mapped {
    concurrency = 4
    profile = "source"
}
let consumed = total(mapped.value group all, @order="ready")
tune consumed { profile = "consumer" }
""")
        client("check", "--update-lock", "--codegen")
        # `ready.tlane:origin` already stored this literal. Value identity makes it a hit.
        project.succeeded(json.loads(client(*branch, "run", "loss.tlane:origin", "--json")), hit=True)
        assert not project.wire.cut("loss input")
        with spare() as (node, _):
            ident = json.loads(client(*branch, "run", "loss.tlane:consumed", "--json", "--detach"))["run_id"]
            gates = dict(control.recvfrom(4) for _ in range(4))
            for value in (3, 1):
                control.sendto(b"go", gates[bytes([value])])
                assert control.recv(1) == bytes([value + 5])
            node.kill()
            node.wait(timeout=10)
            failed = json.loads(client(*branch, "wait", ident, "--json", fail=True))
        # A failed run keeps verified progress under a failed ref (storage.md
        # publication), so it may report a commit. The branch must not see it.
        assert failed["status"] == "failed" and "heartbeat lost" in failed["error"], failed
        for table in ("consumed", "mapped"):
            client(*branch, "sql", f'SELECT value FROM "loss.tlane:{table}"', "--json", fail=True)
        scale_second(1)
        stop = threading.Event()

        def release():
            while not stop.is_set():
                try:
                    data, peer = control.recvfrom(4)
                except TimeoutError:
                    continue
                if data[0] <= 4:
                    control.sendto(b"go", peer)

        control.settimeout(0.2)
        helper = threading.Thread(target=release, daemon=True)
        helper.start()
        try:
            done = json.loads(client(*branch, "retry", ident, "--json"))
        finally:
            stop.set()
            helper.join(timeout=5)
        project.succeeded(done)
        assert project.wire.cut("retried live chain")
        for table, expected in (("consumed", [30]), ("mapped", [6, 7, 8, 9])):
            sql = f'SELECT value FROM "loss.tlane:{table}" ORDER BY _pos'
            assert [r["value"] for r in json.loads(client(*branch, "sql", sql, "--json"))] == expected
            assert project.wire.cut("retried " + table)
