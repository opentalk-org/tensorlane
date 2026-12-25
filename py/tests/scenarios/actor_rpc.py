"""Public client and real leased actor subprocess, no client imports."""
import asyncio
from concurrent.futures import Future
import socket
import time

import pytest
from actor_handles import Handle
import tensorlane as tl

from sdk_project import pipeline, repo, finish

CODE = """
import os
import socket

class Błąd(Exception):
    pass

class Counter:
    def __init__(self, base: int):
        self.counter = base

    def __call__(self, x: int) -> int:
        return self.add(x)

    def add(self, x: int) -> int:
        self.counter += x
        return self.counter

    async def current(self) -> int:
        return self.counter

    def wait(self, port: int, x: int) -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
            peer.settimeout(10)
            peer.sendto(b'ready', ('127.0.0.1', port))
            assert peer.recv(1) == b'+'
        return self.add(x)

    def reject(self) -> int:
        self.counter -= 1
        raise ValueError("unlucky")

    def refuse(self) -> int:
        raise Błąd("nie")

    def _hidden(self) -> int:
        return 42

    def crash(self) -> int:
        os._exit(73)
"""

SOURCE = """
from "leaf.py" import Counter
actor a = Counter(base=3)
actor b = Counter(base=4)
"""


def test_actor_rpc_fifo_and_error(repo):
    pipeline(repo, SOURCE, CODE)
    with Handle(repo, "flow.tlane:a") as a:
        for method in ("missing", "_hidden", "add"):  # the last one lacks its argument
            with pytest.raises(tl.TensorlaneError):
                a.actor.call(method)
        calls = [a.add(i) for i in range(1, 65)]
        assert all(isinstance(call, Future) for call in calls)
        assert [f.result(10) for f in reversed(calls)] == [3 + i*(i+1)//2 for i in range(64, 0, -1)]
        with pytest.raises(tl.ActorError, match="unlucky") as raised:
            a.reject().result(10)
        assert raised.value.type == "ValueError"
        # The name was read as plain ASCII, which ended the actor.
        with pytest.raises(tl.ActorError, match="nie"):
            a.refuse().result(10)
        value = a.current()
        assert value.result(10) == value.result(0) == 2082


def test_actor_rpc_timeout(repo):
    pipeline(repo, SOURCE, CODE)
    with Handle(repo, "b") as b, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.bind(("127.0.0.1", 0))
        gate.settimeout(10)
        blocked = b.wait(gate.getsockname()[1], 17)
        data, peer = gate.recvfrom(32)
        assert data == b"ready"
        after = b.add(4)
        with pytest.raises(TimeoutError):
            blocked.result(timeout=0)
        assert not blocked.cancel() and not after.done()
        gate.sendto(b"+", peer)
        assert after.result(10) == 25
        assert blocked.result(10) == 21


def test_actor_rpc_missing_and_death(repo):
    pipeline(repo, SOURCE, CODE)
    with pytest.raises(tl.TensorlaneError, match="unknown actor"):
        Handle(repo, "missing").add(1).result(10)
    with Handle(repo, "a") as a:
        assert a.add(4).result(10) == 7
        with pytest.raises(tl.ExecutionError) as failure:
            a.crash().result(10)
        assert failure.value.may_have_happened
        # What was answered before it is kept.
        assert a.current().result(10) == 7


def test_actor_rpc_temporary_method_only_handle(repo):
    pipeline(repo, SOURCE, CODE.replace("__call__", "invoke"))
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.bind(("127.0.0.1", 0))
        gate.settimeout(10)
        value = Handle(repo, "a").wait(gate.getsockname()[1], 13)
        data, peer = gate.recvfrom(32)
        assert data == b"ready"
        assert not value.done()
        gate.sendto(b"+", peer)
        assert value.result(10) == 16


def test_actor_rpc_callback_can_wait_for_next_call(repo):
    pipeline(repo, SOURCE, CODE)
    with Handle(repo, "a") as a, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.bind(("127.0.0.1", 0))
        gate.settimeout(10)
        value = a.wait(gate.getsockname()[1], 13)
        data, peer = gate.recvfrom(32)
        assert data == b"ready"
        complete = Future()

        def advance(future):
            try:
                complete.set_result(a.add(future.result()).result(2))
            except Exception as exc:
                complete.set_exception(exc)

        value.add_done_callback(advance)
        gate.sendto(b"+", peer)
        assert complete.result(10) == 32


def test_actor_rpc_sealed_replay_and_new_lifetime(repo):
    """The SDK can look up the same sealed call after a lost reply. A new
    lifetime, a changed request or an obsolete source cannot use the log."""
    import secrets
    from contextlib import contextmanager
    from actor_handles import Peer

    pipeline(repo, SOURCE, CODE)
    lifetime = secrets.token_hex(16).encode()

    @contextmanager
    def connect(resume):
        peer = Peer(repo, "a")
        try:
            peer.start(lifetime, resume)
            yield peer
        finally:
            peer.finish()
            peer.close()

    add = b'[0, "add", [7], {}]'
    with connect(False) as first:
        assert first.position == 0
        first.socket.sendall(b"S")
        first.send(b"C", add)
        assert first.receive() == (b"V", [0, 10])
        with pytest.raises(tl.TensorlaneError), connect(True):
            pytest.fail("two writers admitted")

    with connect(True) as restored:
        assert restored.position == 1
        restored.send(b"L", add)
        assert restored.receive() == (b"V", [0, 10])
        restored.socket.sendall(b"S")
        restored.send(b"C", b'[1, "current", [], {}]')
        assert restored.receive() == (b"V", [1, 10])
    with connect(True) as other:
        other.send(b"L", add.replace(b"[7]", b"[9]"))
        with pytest.raises((EOFError, OSError)):
            other.receive()
    with Handle(repo, "a") as fresh:
        assert fresh.current().result(10) == 3
    (repo / "leaf.py").write_text(CODE.replace("self.counter += x", "self.counter += 2*x"))
    with pytest.raises(tl.TensorlaneError), connect(True):
        pytest.fail("resumed with changed source")


def test_actor_rpc_kill_after_ack_and_restore(repo):
    import os
    from pathlib import Path
    import signal

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(10)
        pipeline(repo, SOURCE, CODE + f"""
    def process(self) -> int:
        return os.getpid()

    def state_dict(self):
        return {{"counter": self.counter}}

    def load_state_dict(self, data):
        self.counter = data["counter"]
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.sendto(str(self.counter).encode(), ("127.0.0.1", {witness.getsockname()[1]}))
""")
        with Handle(repo, "a") as actor:
            pid = actor.process().result(10)
            assert actor.add(29).result(10) == 32
            with pytest.raises(tl.ActorError):
                actor.reject().result(10)
            fd = os.pidfd_open(pid)
            try:
                assert b"tensorlane.worker" in Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
                signal.pidfd_send_signal(fd, signal.SIGKILL)
            finally:
                os.close(fd)
            # Once the owner has seen its worker end, the next call goes to another one.
            time.sleep(1)
            assert actor.process().result(10) != pid
            assert witness.recv(64) == b"31"
            assert actor.add(9).result(10) == 40


def test_actor_rpc_prior_reply_does_not_wait_on_blocked_call(repo):
    pipeline(repo, SOURCE, CODE)
    with Handle(repo, "b") as b, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.bind(("127.0.0.1", 0))
        gate.settimeout(10)
        first = b.wait(gate.getsockname()[1], 17)
        data, peer = gate.recvfrom(32)
        assert data == b"ready"
        after = b.wait(gate.getsockname()[1], 4)
        gate.sendto(b"+", peer)
        data, peer = gate.recvfrom(32)
        assert data == b"ready"
        assert first.result(2) == 21
        with pytest.raises(TimeoutError):
            after.result(timeout=0)
        gate.sendto(b"+", peer)
        assert after.result(2) == 25


def test_actor_rpc_cancel_ends_the_call_and_keeps_answered_ones(repo):
    pipeline(repo, SOURCE, CODE)

    async def scenario(gate):
        b, loop = tl.connect_async(repo).actor("b"), asyncio.get_running_loop()
        assert await b.call("add", 17) == 21
        held = asyncio.ensure_future(b.call("wait", gate.getsockname()[1], 4))
        assert await loop.run_in_executor(None, gate.recv, 32) == b"ready"
        held.cancel()
        with pytest.raises(asyncio.CancelledError):
            await asyncio.wait_for(held, 2)
        assert await asyncio.wait_for(b.call("current"), 10) == 21

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as gate:
        gate.bind(("127.0.0.1", 0))
        gate.settimeout(10)
        asyncio.run(scenario(gate))


def test_actor_rpc_peer_auth(repo):
    import json
    import secrets
    from actor_handles import Peer

    pipeline(repo, SOURCE, CODE)
    peer = Peer(repo, "a")
    try:
        peer.process.stdin.write(b"N" + secrets.token_hex(16).encode())
        peer.process.stdin.flush()
        target = json.loads(peer.process.stdout.readline())
        peer.socket.settimeout(10)
        peer.socket.connect(target["address"])
        peer.socket.sendall(b"x"*32)
        assert not peer.socket.recv(1)
        assert peer.process.wait(timeout=10) != 0
    finally:
        peer.interrupt()
        peer.close()


def test_actor_rpc_instance_methods(repo):
    pipeline(repo, SOURCE, CODE + """
    @staticmethod
    def static_update(x: int) -> int:
        return x

    @classmethod
    def class_update(cls, x: int) -> int:
        cls.total = x
        return x
""")
    with Handle(repo, "a") as a:
        for method in ("class_update", "static_update"):
            with pytest.raises(tl.TensorlaneError):
                a.actor.call(method, 15)
        assert a.add(1).result(10) == 4


@pytest.mark.parametrize("hook", [
    "def state_dict(self): return vars(self)",
    "def load_state_dict(self, data): vars(self).update(data)",
])
def test_actor_rpc_requires_complete_state_codec(repo, hook):
    pipeline(repo, SOURCE, CODE + "    " + hook + "\n")
    with Handle(repo, "a") as a, pytest.raises(tl.TensorlaneError, match="state_dict"):
        a.current().result(10)


def test_actor_rpc_lossless_data(repo):
    from datetime import datetime

    pipeline(repo, SOURCE, CODE + """
    def echo(self, payload):
        return payload

    def tuple_result(self):
        return {"nested": (1, 2)}
""")
    with Handle(repo, "a") as a:
        payload = [True, None, "✓", 0.125, {"key": [1, 2, 3]}]
        assert a.echo(payload).result(10) == payload
        for item in (b"bytes", datetime(2001, 1, 2), (1, 2), {1: "int", "1": "text"}, [payload, payload]):
            with pytest.raises(TypeError):
                a.echo({"nested": item}).result(10)
        with pytest.raises(tl.ActorError) as refused:
            a.tuple_result().result(10)
        assert refused.value.type == "TypeError"
        assert a.current().result(10) == 3


def test_actor_rpc_cancel_blocked_constructor(repo):
    async def scenario(witness):
        loop = asyncio.get_running_loop()
        first = asyncio.ensure_future(tl.connect_async(repo).actor("a").call("current"))
        data, peer = await loop.run_in_executor(None, witness.recvfrom, 32)
        assert data == b"ready"
        try:
            first.cancel()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(first, 2)
        finally:
            witness.sendto(b"+", peer)

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        witness.settimeout(10)
        pipeline(repo, SOURCE, CODE.replace("self.counter = base", f"""self.counter = base
        self.wait({witness.getsockname()[1]}, 1)"""))
        asyncio.run(scenario(witness))


@pytest.mark.parametrize("value", [
    b"NaN", b"-Infinity", b"Infinity", b"[1e309]", b'{"a":1,"a":2}',
])
def test_actor_rpc_peer_rejects_lossy_arguments(repo, value):
    import secrets
    from actor_handles import Peer

    pipeline(repo, SOURCE, CODE + """
    def record(self, payload, port):
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sender:
            sender.sendto(b"called", ("127.0.0.1", port))
        return 17
""")
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as witness:
        witness.bind(("127.0.0.1", 0))
        port = str(witness.getsockname()[1]).encode()
        peer = Peer(repo, "a")
        try:
            peer.socket.settimeout(10)
            peer.start(secrets.token_hex(16).encode(), False)
            peer.socket.sendall(b"S")
            peer.send(b"C", b'[0,"record",[' + value + b',' + port + b'],{}]')
            with pytest.raises(EOFError):
                peer.receive()
            assert peer.process.wait(timeout=10) != 0
            witness.setblocking(False)
            with pytest.raises(BlockingIOError):
                witness.recv(16)
        finally:
            peer.interrupt()
            peer.close()
