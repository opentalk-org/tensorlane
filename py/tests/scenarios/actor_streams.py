"""An actor that yields values and takes a stream of them."""

from sdk_project import pipeline, repo, finish

STREAMS = """
from typing import AsyncIterator, Iterator

class Echo:
    def __init__(self):
        self.seen = 0

    def count(self, n: int) -> Iterator[int]:
        for value in range(n):
            self.seen += 1
            yield value
        if n == 3:
            raise ValueError("three")

    def total(self, values: Iterator[int]) -> int:
        return sum(values)

    async def double(self, values: AsyncIterator[int], first: int = 0) -> AsyncIterator[int]:
        async for value in values:
            self.seen += 1
            yield value * 2
            if value == first:
                return
"""


def test_actor_streams_values_both_ways(repo):
    import secrets
    from actor_handles import Peer

    pipeline(repo, 'from "leaf.py" import Echo\nactor a = Echo()\n', STREAMS)
    peer = Peer(repo, "a")
    lifetime = secrets.token_hex(16).encode()

    def answers(until=(b"V", b"E")):
        while True:
            tag, body = peer.receive()
            yield tag, body
            if tag in until:
                return
    try:
        peer.start(lifetime, False)
        peer.socket.sendall(b"S")
        peer.send(b"C", b'[0, "count", [2], {}]')
        assert list(answers()) == [(b"Y", [0, 0]), (b"Y", [0, 1]), (b"V", [0, None])]
        # What came before a failure was delivered, and the session goes on.
        peer.send(b"C", b'[1, "count", [3], {}]')
        *values, (tag, (_, kind, detail)) = answers()
        assert len(values) == 3 and (tag, kind) == (b"E", "ValueError") and "three" in detail
        # Each value is answered before the next one is sent.
        peer.send(b"N", b'[2, "double", [], {}, "values"]')
        for value in (4, 5):
            peer.send(b"I", b"[%d]" % value)
            assert peer.receive() == (b"Y", [2, value * 2])
        peer.send(b"Z", b"0")
        assert peer.receive() == (b"V", [2, None])
        # A method that has seen enough asks for no more, whatever follows.
        peer.send(b"N", b'[3, "double", [], {"first": 1}, "values"]')
        for value in (1, 2, 3):
            peer.send(b"I", b"[%d]" % value)
        assert list(answers((b"Q",)))[-1][0] == b"Q"
        peer.send(b"Z", b"0")
        assert peer.receive() == (b"V", [3, None])
        peer.send(b"N", b'[4, "total", [], {}, "values"]')
        peer.send(b"I", b"[20]")
        peer.send(b"I", b"[22]")
        peer.send(b"Z", b"0")
        assert peer.receive() == (b"V", [4, 42])
        peer.send(b"C", b'[5, "count", [1, 2], {}]')
        assert peer.receive()[0] == b"E"
    finally:
        peer.finish()
        peer.close()
