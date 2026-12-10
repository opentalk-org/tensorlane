"""Ops that workers run, with an `env=` too, and the `cpus` helper: this module imports only the
standard library, so it imports in any env (a test module imports pytest, which an env lacks)."""

import os
import sys
import time


def pid(x: int) -> int:
    return os.getpid()


def interpreter(x: int) -> str:
    return sys.executable


def six_version(x: int) -> str:
    import six

    return six.__version__


def gathered(x: int, gate: str, k: int) -> int:
    """This worker's pid once `k` workers called (20 s at most): a stage starts a worker only when
    its others are busy (docs/tests.md), so holding calls this way starts `k` of them."""
    open(os.path.join(gate, str(os.getpid())), "a").close()
    end = time.monotonic() + 20
    while len(os.listdir(gate)) < k and time.monotonic() < end:
        time.sleep(0.01)
    return os.getpid()


def cpus(p) -> int:
    """The node's effective CPUs (`fg.nodes.cpu`): an op with no profile has a worker slot per CPU."""
    end = time.monotonic() + 10
    while not (got := p.sql(None, "SELECT max(cpu) AS c FROM fg.nodes WHERE alive").to_pylist()[0]["c"]):
        assert time.monotonic() < end, "no live node in fg.nodes"
        time.sleep(0.02)
    return max(1, int(got))
