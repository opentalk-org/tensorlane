"""A changed head revokes a held actor without waiting for its reply."""

from contextlib import ExitStack
import os
import select
import socket
import time

import pytest
from actor_handles import Handle
import tensorlane as tl

from sdk_project import pipeline, repo

SOURCE = """
from "leaf.py" import Meter
actor counter = Meter()
external xs: { key id:int, value:int }
"""

CODE = """
import os
import socket

class Meter:
    def __init__(self):
        self.counter = 0

    def add(self, x: int) -> int:
        self.counter += x
        return self.counter

    def hold(self, port: int) -> int:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
            peer.settimeout(12)
            peer.sendto(str(os.getpid()).encode(), ("127.0.0.1", port))
            assert peer.recv(1) == b"+"
        return self.add(7)
"""


def test_moved_head_stops_held_actor_only(repo):
    pipeline(repo, SOURCE, CODE)
    table = tl.connect(repo).table("flow.tlane:xs")
    table.append({"id": 1, "value": 20})
    with ExitStack() as stack:
        def block(branch, seed):
            actor = stack.enter_context(Handle(repo, "counter", branch))
            assert actor.add(seed).result(10) == seed
            gate = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
            gate.bind(("127.0.0.1", 0))
            gate.settimeout(5)
            held = actor.hold(gate.getsockname()[1])
            data, peer = gate.recvfrom(32)
            worker = os.pidfd_open(int(data))
            stack.callback(os.close, worker)
            queued = actor.add(13)
            assert not held.done() and not queued.done()
            return worker, gate, peer, held, queued

        other, gate, peer, active, next_call = block("dev/stable", 31)
        moved, _, _, held, queued = block("main", 11)
        start = time.monotonic()
        table.append({"id": 2, "value": 41})
        stopped, _, _ = select.select([moved, other], [], [], max(0, 2 - (time.monotonic() - start)))
        assert stopped == [moved], "held worker survived movement or an unrelated actor was revoked"
        assert time.monotonic() - start < 2
        with pytest.raises(tl.PlanStale) as failure:
            held.result(5)
        assert failure.value.may_have_happened
        with pytest.raises(tl.PlanStale) as failure:
            queued.result(5)
        assert not failure.value.may_have_happened
        gate.sendto(b"+", peer)
        assert [f.result(5) for f in (active, next_call)] == [38, 51]
        with Handle(repo, "counter") as current:
            assert current.add(5).result(5) == 5
