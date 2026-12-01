import asyncio
import os
import platform
import textwrap
import threading
import time

import numpy as np
import pytest
from conftest import run_script
from env_ops import cpus, gathered

import fieldgraph as fg


def double(x: int) -> int:
    return x * 2


def plus_one(x: int) -> int:
    return x + 1


def pid(x: int, salt: int) -> int:
    return os.getpid()


class Scaler:
    def __init__(self, factor: int, log: str):
        self.factor = factor
        with open(log, "a") as f:
            f.write(f"{os.getpid()}\n")

    def __call__(self, x: int) -> int:
        return x * self.factor


IN_FLIGHT = [0]


async def gauge(x: int) -> int:
    IN_FLIGHT[0] += 1
    await asyncio.sleep(0.05)
    peak = IN_FLIGHT[0]
    IN_FLIGHT[0] -= 1
    return peak


def total(a: int, pair: list, named: dict, **kw) -> int:
    return a + sum(pair) + named["k"] + kw["extra"]


def direct(x: int, y: int) -> int:
    return x + x + y + y + x


def make_array(x: int) -> np.ndarray:
    return np.full(4, x, dtype=np.float32)


def array_is_read_only_view(a: np.ndarray) -> bool:
    return isinstance(a, np.ndarray) and not a.flags.writeable


def make_tensor(x: int):
    import torch

    return torch.full((4,), float(x))


def tensor_sum(a) -> float:
    import torch

    return float(a.sum()) if isinstance(a, torch.Tensor) else -1.0


def draw(x: int) -> list[float]:
    import random

    import numpy
    import torch

    return [random.random(), float(numpy.random.random()), float(torch.rand(1))]


def other_draw(x: int) -> float:
    import random

    return random.random()


NOW = [0, 0]  # calls of `overlap` running in this process, and the peak


def overlap(x: int) -> int:
    NOW[0] += 1
    NOW[1] = max(NOW)
    time.sleep(0.002)  # another thread's call, if any, runs meanwhile
    NOW[0] -= 1
    return NOW[1]


def adder(k: int):
    def add(x: int) -> int:
        return x + k

    return add


ADD_TEN = adder(10)  # a closure a module name holds: workers import it by that name


def numbers(n: int) -> list[dict]:
    return [{"id": f"r{(i * 7919) % n}", "x": i} for i in range(n)]


def test_row_op_fills_its_column_in_table_order(p):
    t = p.table("t", numbers(1000))
    t["y"] = fg.op(double)(t.x)
    assert p.run(t.y).wait(10).status == "succeeded"
    assert p.get(t.y) == [2 * i for i in range(1000)]
    assert p.sql("SELECT y FROM t ORDER BY _pos").to_pylist() == [{"y": 2 * i} for i in range(1000)]


def test_class_op_loads_once_per_process_with_resolved_init(p, tmp_path):
    log = tmp_path / "init.log"
    t = p.table("t", numbers(50))
    t["y"] = fg.op(Scaler, init={"factor": 3, "log": str(log)})(t.x)
    assert p.run(t.y).wait(10).status == "succeeded"
    assert p.get(t.y) == [3 * i for i in range(50)]
    pids = log.read_text().split()
    assert len(pids) == len(set(pids))


def test_async_op_keeps_concurrency_calls_in_flight(p):
    t = p.table("t", numbers(40))
    t["peak"] = fg.op(gauge, concurrency=4)(t.x)
    assert p.run(t.peak).wait(10).status == "succeeded"
    assert max(p.get(t.peak)) == 4


def test_a_sync_op_runs_one_call_at_a_time_in_a_process(p):
    # The node keeps a second call open per worker (K2); the worker starts it when the first ends.
    p.worker("one", ops=[overlap], count=1)  # one process: every call queues on it
    t = p.table("t", numbers(600))
    t["peak"] = fg.op(overlap)(t.x)
    assert p.run(t.peak).wait(30).status == "succeeded"
    assert max(p.get(t.peak)) == 1


def test_container_and_keyword_arguments_bind_per_row(p):
    t = p.table("t", [{"id": str(i), "x": i, "y": 10 * i} for i in range(5)])
    t["nested"] = fg.op(total)(t.x, [t.x, t.y], {"k": t.y}, extra=t.x)
    t["direct"] = fg.op(direct)(t.x, t.y)
    assert p.run(t).wait(10).status == "succeeded"
    assert p.get(t.nested) == p.get(t.direct) == [23 * i for i in range(5)]
    for whole in (t, t.of(dict)):  # a Table binds per row only as `.of(a dataclass)`: its fields
        with pytest.raises(TypeError, match="argument 'x'"):
            fg.op(direct)(whole, t.y)


def test_unnamed_prerequisite_computes_inside_its_consumer(p):
    t = p.table("t", numbers(3))
    t["e"] = fg.op(plus_one)(fg.op(double)(t.x))
    assert p.run(t.e).wait(10).status == "succeeded"
    assert p.get(t.e) == [1, 3, 5]
    assert sorted(p.sql("SELECT * FROM t").to_arrow().column_names) == ["_id", "e", "id", "x"]
    [columns] = p.sql("SELECT columns FROM fg.tables WHERE name = 't'").to_pylist()
    assert sorted(c["name"] for c in columns["columns"]) == ["e", "id", "x"]


def test_worker_processes_are_reused_and_idle_ones_exit(p, tmp_path):
    t = p.table("t", numbers(20))
    (tmp_path / "gate").mkdir()  # the first job's calls wait for each other: every slot starts a worker
    t["a"] = fg.op(gathered)(t.x, str(tmp_path / "gate"), min(20, cpus(p)))
    assert p.run(t.a).wait(30).status == "succeeded"
    t["b"] = fg.op(pid)(t.x, 2)
    assert p.run(t.b).wait(10).status == "succeeded"
    assert set(p.get(t.b)) <= set(p.get(t.a))


def test_tensors_flow_between_ops_and_out_to_sql(p):
    torch = pytest.importorskip("torch")
    t = p.table("t", numbers(3))
    t["arr"] = fg.op(make_array)(t.x)
    t["viewed"] = fg.op(array_is_read_only_view)(t.arr)
    t["ten"] = fg.op(make_tensor)(t.x)
    t["summed"] = fg.op(tensor_sum)(t.ten)
    assert p.run(t).wait(60).status == "succeeded"  # two workers import torch: 1-4 s each under load
    assert p.get(t.viewed) == [True] * 3
    assert p.get(t.summed) == [0.0, 4.0, 8.0]
    assert all(isinstance(v, torch.Tensor) for v in p.get(t.ten))
    got = p.sql("SELECT arr, ten FROM t ORDER BY _pos").to_pylist()
    assert got == [{"arr": [float(i)] * 4, "ten": [float(i)] * 4} for i in range(3)]


def test_seeded_draws_repeat_and_ignore_other_ops(p):
    pytest.importorskip("torch")
    t = p.table("t", numbers(3))
    t["d"] = fg.op(draw)(t.x)
    assert p.run(t.d).wait(10).status == "succeeded"
    first = p.get(t.d)
    assert len({tuple(r) for r in first}) == 3
    p.drop("cache:draw")
    assert p.run(t.d).wait(10).status == "succeeded"
    assert p.get(t.d) == first
    t["n"] = fg.op(other_draw)(t.x)
    p.drop("cache:draw")
    assert p.run(t).wait(10).status == "succeeded"
    assert p.get(t.d) == first


NO_MEMFD = """\
import ctypes, struct
# seccomp: memfd_create (x86_64 nr 319) fails with ENOSYS, as in sandboxes without shared memory
prog = [(0x20, 0, 0, 0), (0x15, 0, 1, 319), (0x06, 0, 0, 0x00050000 | 38), (0x06, 0, 0, 0x7FFF0000)]
code = b"".join(struct.pack("HBBI", *f) for f in prog)
buf = ctypes.create_string_buffer(code)
fprog = struct.pack("HxxxxxxP", len(prog), ctypes.addressof(buf))
libc = ctypes.CDLL(None, use_errno=True)
assert libc.prctl(38, 1, 0, 0, 0) == 0 and libc.prctl(22, 2, ctypes.c_char_p(fprog), 0, 0) == 0
"""


@pytest.mark.embed_only
@pytest.mark.skipif(platform.machine() != "x86_64", reason="the seccomp filter names the x86_64 syscall")
def test_unix_socket_link_when_shared_memory_is_off(reopen, tmp_path):
    script = (
        NO_MEMFD
        + reopen
        + textwrap.dedent("""\
        def triple(x: int) -> int:
            return 3 * x

        t = p.table("t", [{"id": str(i), "x": i} for i in range(5)])
        t["y"] = fg.op(triple)(t.x)
        print(p.run(t.y).wait(60).status, p.get(t.y))
        """)
    )
    assert run_script(script, tmp_path).split("\n")[-2] == "succeeded [0, 3, 6, 9, 12]"


def test_closures_and_lambdas_ship_to_workers(p, reopen, tmp_path):
    t = p.table("t", [{"id": str(i), "x": i} for i in range(2)])
    t["a"] = fg.op(ADD_TEN)(t.x)
    assert p.run(t.a).wait(60).status == "succeeded" and p.get(t.a) == [10, 11]
    for i, unnamed in enumerate((adder(1), lambda x: x + 1)):  # no module-level name: pickled
        t[f"b{i}"] = fg.op(unnamed, name=f"b{i}")(t.x)
        assert p.run(t[f"b{i}"]).wait(60).status == "succeeded" and p.get(t[f"b{i}"]) == [1, 2]
    lock = threading.Lock()

    def locked(x: int) -> int:
        with lock:
            return x

    with pytest.raises(TypeError, match="closure variable 'lock'"):
        fg.op(locked)
    # A script's dataclass output reads back in the script; its unguarded top level that no op
    # reads (here a lookup that only works as `__main__`, like `sys.argv[1]`) never runs in a worker.
    script = reopen + textwrap.dedent("""\
        import dataclasses

        here = {"__main__": "the client"}[__name__]

        @dataclasses.dataclass
        class D:
            a: int

        def wrap(x: int) -> D:
            return D(x)

        t = p.table("s", [{"id": "1", "x": 1}])
        t["d"] = fg.op(wrap)(t.x)
        print(p.run(t.d).wait(60).status, p.get(t.d))
        """)
    assert run_script(script, tmp_path).split("\n")[-2] == "succeeded [D(a=1)]"


# Scripts whose top level a worker once ran again: workers get only what the ops reach, as the
# client had it, so a def under `if`, an argv value, a top-level `p.run` and a recursive
# `functools.cache` helper all work unguarded.
SCRIPTS = {
    "def_under_if": "if True:\n\n    def inc(x: int) -> int:\n        return x + 1\n",
    "argv_read_by_the_op": "import sys\n\nSTEP = int(sys.argv[1])\n\n\n"
    "def inc(x: int) -> int:\n    return x + STEP\n",
    "top_level_run": "def inc(x: int) -> int:\n    return x + 1\n\n\ndef show(job):\n    print(job.status)\n",
    "cached_helper": "import functools\n\n\n@functools.cache\ndef one(n: int) -> int:\n"
    "    return 1 if n < 1 else one(n - 1)\n\n\ndef inc(x: int) -> int:\n    return x + one(3)\n",
    "logger_and_enum": "import enum\nimport logging\n\nLOG = logging.getLogger('ops')\n\n\n"
    "class Step(enum.Enum):\n    ONE = 1\n\n\nSTEP = Step.ONE\n\n\n"
    "def inc(x: int) -> int:\n    LOG.debug('inc %s', x)\n    return x + STEP.value\n",
}


@pytest.mark.parametrize("label", SCRIPTS)
def test_a_script_ships_only_what_its_ops_reach(label, reopen, tmp_path):
    script = (
        reopen
        + SCRIPTS[label]
        + textwrap.dedent("""\
        t = p.table("t", [{"id": str(i), "x": i} for i in range(2)])
        t["y"] = fg.op(inc, retries=1)(t.x)
        job = p.run(t.y).wait(60)
        print(job.status, p.get(t.y))
        """)
    )
    assert run_script(script, tmp_path, args=["1"]).split("\n")[-2] == "succeeded [1, 2]"


def test_a_script_global_an_op_reads_keys_it_by_value(p, reopen, tmp_path):
    p.table("t", [{"id": str(i), "x": i} for i in range(2)])
    script = (
        reopen
        + SCRIPTS["argv_read_by_the_op"]
        + textwrap.dedent("""\
        t = p.table("t")
        t["y"] = fg.op(inc)(t.x)
        print(p.run(t.y).wait(60).status, p.get(t.y))
        STEP += 10  # a notebook cell rebinding it: the next run in this process recomputes
        print(p.run(t.y).wait(60).status, p.get(t.y))
        """)
    )
    runs = [run_script(script, tmp_path, args=[step]).split("\n")[-3:-1] for step in "121"]
    one = ["succeeded [1, 2]", "succeeded [11, 12]"]
    assert runs == [one, ["succeeded [2, 3]", "succeeded [12, 13]"], one], "argv 2 and a rebinding recompute"


def test_a_script_value_an_op_reaches_that_cannot_ship_fails_before_submit(p, reopen, tmp_path):
    script = reopen + textwrap.dedent("""\
        import threading

        LOCK = threading.Lock()


        def locked(x: int) -> int:
            with LOCK:
                return x


        t = p.table("t", [{"id": "a", "x": 1}])
        try:  # its key reads LOCK by value, so the definition fails
            t["y"] = fg.op(locked)(t.x)
            p.run(t.y)
        except TypeError as e:
            print("refused:", e)
        """)
    out = run_script(script, tmp_path)
    assert out.startswith("refused:") and "'LOCK'" in out, out
    assert p.sql("SELECT count(*) AS n FROM fg.jobs").to_pylist() == [{"n": 0}], "nothing was submitted"


def blas_wait(x: int) -> str:
    return os.environ.get("OPENBLAS_THREAD_TIMEOUT", "")


def test_idle_blas_threads_sleep_at_once_in_client_and_workers(p):
    # numpy's OpenBLAS threads otherwise spin ~0.3 CPU-s per process after pyarrow loads them
    assert os.environ.get("OPENBLAS_THREAD_TIMEOUT") == "4"
    t = p.table("t", numbers(3))
    t["w"] = fg.op(blas_wait)(t.x)
    assert p.run(t.w).wait(30).status == "succeeded"
    assert p.get(t.w) == ["4"] * 3
