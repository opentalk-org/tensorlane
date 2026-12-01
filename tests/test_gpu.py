"""CUDA tensors between ops by IPC (core-model §5 "GPU handles"). Skips with no CUDA device."""

import os
import signal

from conftest import requires_gpu, wait_until

import fieldgraph as fg

pytestmark = requires_gpu


def make(x: int):
    import torch

    return torch.full((1024,), float(x), device="cuda")


def where(a) -> str:
    return f"{a.device}:{a.is_cuda}"


def total(a) -> float:
    return float(a.sum())


def crash_once(a, marker: str) -> float:
    if not os.path.exists(marker):
        open(marker, "w").close()
        os.kill(os.getpid(), signal.SIGKILL)
    return float(a.sum())


def used() -> int:
    import torch

    torch.cuda.init()
    free, size = torch.cuda.mem_get_info()
    return size - free


def plain(x: int) -> int:
    return x


def busy(x: int) -> int:
    import torch

    a = torch.rand(512, 512, device="cuda")
    for _ in range(50):
        a = a @ a
    torch.cuda.synchronize()
    return x


def rows(n: int) -> list[dict]:
    return [{"id": str(i), "x": i} for i in range(n)]


def test_cuda_tensors_pass_between_local_ops_by_ipc(p):
    t = p.table("t", rows(8))
    t["a"] = fg.op(make)(t.x)
    t["w"] = fg.op(where)(t.a)
    p.table("u", rows(8))["s"] = fg.op(total)(fg.op(make, name="unstored")(t.x))
    assert p.run(t.w).wait(60).status == "succeeded"
    assert all(w.startswith("cuda") and w.endswith(":True") for w in p.get(t.w))
    [row] = p.sql("SELECT count(*) AS n FROM fg.calls WHERE op = 'unstored'").to_pylist()
    assert row["n"] == 8, "the unstored column was produced and consumed on the GPU"


def test_stored_and_remote_reads_get_one_host_copy(p):
    t = p.table("t", rows(4))
    t["a"] = fg.op(make)(t.x)
    t["s"] = fg.op(total)(t.a)
    assert p.run(t.s).wait(60).status == "succeeded"
    stored = [float(sum(v)) for v in p.get(t.a)]
    via_sql = [float(sum(r["a"])) for r in p.sql("SELECT a FROM t ORDER BY _pos").to_pylist()]
    assert stored == via_sql == p.get(t.s) == [1024.0 * i for i in range(4)]


def test_device_refs_release_and_never_leak(p, tmp_path):
    base = used()
    t = p.table("t", rows(16))
    t["a"] = fg.op(make)(t.x)
    t["s"] = fg.op(crash_once)(t.a, str(tmp_path / "crashed"))
    assert p.run(t.s).wait(120).status == "succeeded", "a crashed reader's retry succeeds"
    assert p.get(t.s) == [1024.0 * i for i in range(16)]
    wait_until(lambda: used() <= base + (64 << 20), 30)


def test_gpu_call_reports_gpu_seconds(p):
    t = p.table("t", rows(3))
    t["g"] = fg.op(busy)(t.x)
    t["c"] = fg.op(plain, name="cpu_only")(t.x)
    p.worker("gpu", ops=["busy"], gpu=1)
    assert p.run(t.g, t.c).wait(120).status == "succeeded"
    calls = p.sql("SELECT op, gpu_seconds, worker_s FROM fg.calls WHERE op IN ('busy', 'cpu_only')")
    for c in calls.to_pylist():
        match c["op"]:
            case "busy":
                assert 0 < c["gpu_seconds"] <= c["worker_s"]
            case _:
                assert c["gpu_seconds"] == 0
