"""One authorized SDK lifetime survives reconnect over a different route."""
import os
from pathlib import Path
import subprocess

DRIVER = Path(__file__).resolve().parents[5] / "py/tests"


def exercise(client, project, tl, home):
    (project.checkout / "handle.py").write_text("""
class Counter:
    def __init__(self, base: int):
        self.counter = base

    def __call__(self, x: int) -> int:
        return self.add(x)

    def add(self, x: int) -> int:
        self.counter += x
        return self.counter
""")
    (project.checkout / "handle.tlane").write_text(
        'from "handle.py" import Counter\nactor service = Counter(base=3)\n'
    )
    client("check", "--update-lock", "--codegen")
    # The SDK calls an actor in the code its branch has.
    client("--store", "default:demo", "--branch", "exp/hosted", "run", "flow.tlane:input")
    project.wire.cut("publish the actor")
    subprocess.run([os.environ["TL_WORKER_PYTHON"], "-I", "-B", "-c", SDK, tl, str(DRIVER)],
                   **home, check=True, timeout=40)
    transfers = project.wire.cut("joined SDK actor over TCP and relay")
    assert all("/actors/service" in r["path"] for r in transfers)
    assert [r["method"] for r in transfers[:5]] == ["PUT", "HEAD", "GET", "PUT", "HEAD"]
    assert sum(r["method"] == "GET" for r in transfers) == 1


SDK = """
import os, secrets, sys
from tensorlane import connect
sys.path.insert(0, sys.argv[2])
from actor_handles import Peer

os.environ["TL_BIN"] = sys.argv[1]
name = "handle.tlane:service"
lifetime = secrets.token_hex(16).encode()
request = b'[0,"add",[7],{}]'
for resume in (False, True):
    if resume:
        os.environ["TL_PEER_RELAY"] = "1"
    peer = Peer(".", name, "--store", "default:demo", "--branch", "exp/hosted")
    try:
        peer.start(lifetime, resume)
        assert peer.position == int(resume)
        if resume:
            peer.send(b"L", request)
            assert peer.receive() == (b"V", [0, 10])
        peer.socket.sendall(b"S")
        peer.send(b"C", b'[1,"add",[2],{}]' if resume else request)
        assert peer.receive() == (b"V", [1, 12] if resume else [0, 10])
    finally:
        peer.finish()
        peer.close()
    assert peer.process.returncode == 0
counter = connect("default:demo", branch="exp/hosted").actor(name)
assert [counter.call("add", i) for i in [3, 5, 7]] == [6, 11, 18]
counter.close()
"""
