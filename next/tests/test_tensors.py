"""Arrays and tensors as values: stored natively, read back as the same type, readable by
other tools, keyed by content (design section 8, reading contract; section 4, keys)."""

import mmap
import pathlib
import uuid

import duckdb
import lance
import numpy as np
import polars
import pyarrow as pa
import pytest
import torch

import fieldgraph as fg
from conftest import rows
from fieldgraph.cache.keys import value_hash
from fieldgraph.tables import codec

IDS = [{"id": "a", "n": 2}, {"id": "b", "n": 3}]


def _round_trip(values):
    f, arr = codec.encode("x", values, lambda paths, hashes: ["h"] * len(paths))
    return f, codec.decode(arr, f, lambda h: h)


def test_arrays_round_trip_without_pickle():
    values = [
        np.arange(6, dtype=np.float32).reshape(2, 3),
        None,
        np.arange(4, dtype=np.float32),
        np.array(7.5, dtype=np.float32),  # 0-d
    ]
    f, back = _round_trip(values)
    assert b"fg.pickle" not in (f.metadata or {})
    assert f.type.field("data").type == pa.list_(pa.float32())
    assert back[1] is None
    for want, got in zip([values[0], values[2], values[3]], [back[0], back[2], back[3]], strict=True):
        assert isinstance(got, np.ndarray) and got.dtype == want.dtype and got.shape == want.shape
        assert np.array_equal(got, want)
        assert not got.flags.writeable  # a view of the column buffer


def test_torch_tensors_come_back_as_tensors():
    values = [
        torch.arange(6, dtype=torch.float32).reshape(3, 2),
        torch.tensor([1.5, -2.0], dtype=torch.bfloat16),
        torch.tensor(0.25, requires_grad=True) * 2,
    ]
    for want in values:  # one column per dtype: a column holds one element type
        f, (got,) = _round_trip([want])
        assert b"fg.pickle" not in (f.metadata or {})
        assert isinstance(got, torch.Tensor) and got.dtype == want.dtype and got.shape == want.shape
        assert torch.equal(got, want.detach())
    f, _ = _round_trip(values[:2])
    assert b"fg.pickle" in f.metadata, "mixed element types in one column are pickled"
    bf16 = codec.encode("x", [values[1]], lambda paths, hashes: ["h"] * len(paths))[1]
    assert bf16.field("dtype").to_pylist() == ["torch.bfloat16"]


def test_pyarrow_arrays_and_numpy_scalars_keep_their_type():
    a, c = pa.array([1, 2, 3]), pa.chunked_array([[4, 5], [6]])
    f, back = _round_trip([a, None])
    assert back[0].equals(a) and back[1] is None
    _, back = _round_trip([c])
    assert isinstance(back[0], pa.ChunkedArray) and back[0].to_pylist() == [4, 5, 6]
    f, back = _round_trip([np.float32(1.5), np.float32(2.5)])
    assert f.type == pa.float32() and type(back[0]) is np.float32
    # Mixed with Python numbers, NumPy scalars are numbers.
    f, back = _round_trip([np.float32(1.5), 2.0])
    assert f.type == pa.float64() and back == [1.5, 2.0]


def test_contiguous_rows_are_built_over_their_own_memory():
    base = np.arange(12, dtype=np.float64)
    rows_ = [base[0:4], base[4:8], base[8:12]]  # back to back, as inputs passed on
    _, arr = codec.encode("x", rows_, lambda paths, hashes: ["h"] * len(paths))
    values = arr.field("data").values
    assert values.buffers()[1].address == base.__array_interface__["data"][0]
    scattered = [base[0:4], base[8:12]]
    _, arr = codec.encode("x", scattered, lambda paths, hashes: ["h"] * len(paths))
    assert arr.field("data").values.buffers()[1].address != base.__array_interface__["data"][0]
    assert codec.decode(arr, codec.encode("x", scattered, lambda paths, hashes: ["h"] * len(paths))[0], lambda h: h)[1].tolist() == [
        8.0,
        9.0,
        10.0,
        11.0,
    ]


def test_constant_arrays_hash_by_content_not_layout_or_device():
    c = np.arange(6, dtype=np.float32).reshape(2, 3)
    fortran = np.asfortranarray(c)
    assert not fortran.flags.c_contiguous
    assert value_hash(c) == value_hash(fortran) == value_hash(c.copy())
    assert value_hash(c) != value_hash(c.astype(np.float64))
    assert value_hash(c) != value_hash(c.reshape(3, 2))
    t = torch.arange(6, dtype=torch.float32).reshape(2, 3)
    assert value_hash(t) == value_hash(t.t().contiguous().t())  # strides differ, values not
    assert value_hash(t) != value_hash(c)  # a torch value is not a NumPy value


def test_memmap_offsets_match_the_kernels_map():
    from fieldgraph.tables import tensors

    path = pathlib.Path("/dev/shm") / f"fg-test-offsets-{uuid.uuid4().hex[:8]}"
    try:
        path.write_bytes(bytes(3 * mmap.ALLOCATIONGRANULARITY + 4096))
        m = np.memmap(
            path, dtype=np.float32, mode="r", offset=2 * mmap.ALLOCATIONGRANULARITY + 64, shape=(256,)
        )
        start, _, name, file_offset = tensors._numpy_share(m[10:])
        kernel = tensors._mapping_of(m.__array_interface__["data"][0], path)
        assert (start, name, file_offset) == (kernel[0], kernel[2], kernel[3])
        address = m[10:].__array_interface__["data"][0]
        assert file_offset + (address - start) == 2 * mmap.ALLOCATIONGRANULARITY + 64 + 40
    finally:
        path.unlink()


def _features(n: int) -> np.ndarray:
    return np.arange(n * 2, dtype=np.float32).reshape(n, 2)


def _norms(x: np.ndarray) -> float:
    assert isinstance(x, np.ndarray) and x.dtype == np.float32
    return float(np.linalg.norm(x))


def _tensor(n: int) -> torch.Tensor:
    return torch.full((n,), float(n), dtype=torch.float16)


def _tensor_sum(t: torch.Tensor) -> float:
    assert isinstance(t, torch.Tensor) and t.dtype == torch.float16
    return float(t.float().sum())


def test_tensor_columns_flow_between_ops_and_other_tools_read_them(p):
    t = p.table("items", IDS)
    t["feat"] = fg.op(_features)(t.n)
    t["norm"] = fg.op(_norms)(t.feat)
    t["half"] = fg.op(_tensor)(t.n)
    t["hsum"] = fg.op(_tensor_sum)(t.half)
    p.run(t.feat, t.norm, t.half, t.hsum).wait()
    got = rows(p, "SELECT _id, norm, hsum, feat.shape AS shape, feat.dtype AS dtype FROM items ORDER BY _pos")
    assert got == [
        {"_id": "a", "norm": pytest.approx(float(np.linalg.norm(_features(2)))), "hsum": 4.0,
         "shape": [2, 2], "dtype": "float32"},
        {"_id": "b", "norm": pytest.approx(float(np.linalg.norm(_features(3)))), "hsum": 9.0,
         "shape": [3, 2], "dtype": "float32"},
    ]  # fmt: skip
    store = pathlib.Path(p._runtime.store_uri.removeprefix("file://"))
    ds = lance.dataset(str(store / "tables" / "items.lance"))
    items = ds.to_table(columns=["_id", "feat"])
    assert items.schema.field("feat").type.field("data").type == pa.list_(pa.float32())
    via_duckdb = duckdb.sql("SELECT _id, feat.data FROM items ORDER BY _id").fetchall()
    assert via_duckdb[0] == ("a", [0.0, 1.0, 2.0, 3.0])
    assert polars.from_arrow(items)["feat"].struct.field("data").to_list()[1] == [float(i) for i in range(6)]


def _f_order(n: int) -> np.ndarray:
    return np.asfortranarray(_features(n))  # same values, other memory layout


def test_downstream_cells_hit_when_only_the_layout_changes(p, tmp_path):
    t = p.table("items", IDS)
    produce = fg.op(_features, name="produce")
    t["feat"] = produce(t.n)
    t["norm"] = fg.op(_norms)(t.feat)
    p.run(t.feat, t.norm).wait()
    produce2 = fg.op(_f_order, name="produce2")
    t["feat"] = produce2(t.n)
    t["norm"] = fg.op(_norms)(t.feat)  # reads produce2's values now
    job = p.run(t.feat, t.norm).wait()
    progress = {r["op"]: r for r in job.progress().to_pylist()}
    assert progress["produce2"]["done"] == 2
    assert progress["_norms"]["cached"] == 2 and progress["_norms"]["done"] == 0


# ── same-machine hand-off between worker processes (design section 6) ───────────────────

HANDOFF_OPS = """
import json, os
import numpy as np

LOG = {log!r}
N = 1 << 18  # 1 MB of float32 per row

def _note(**kw):
    with open(LOG, "a") as f:
        f.write(json.dumps({{"pid": os.getpid(), "host": os.environ.get("FG_HOST_ID"), **kw}}) + "\\n")

def _backing(a):
    # The file whose mapping holds a's memory (from /proc/self/maps), or None.
    at = a.__array_interface__["data"][0]
    with open("/proc/self/maps") as f:
        for line in f:
            parts = line.split()
            lo, hi = (int(x, 16) for x in parts[0].split("-"))
            if lo <= at < hi:
                return parts[5] if len(parts) > 5 else None
    return None

def make(n: int) -> np.ndarray:
    return np.full(N, float(n), dtype=np.float32)  # private memory: copied into the Result

_ROWS = None

def make_shared(n: int) -> np.ndarray:
    # Rows are consecutive views of one shared-memory file: the column is that memory,
    # named to the transport, not copied. (Rows in separate files would be copied.)
    global _ROWS
    if _ROWS is None:
        _ROWS = np.memmap(f"/dev/shm/fg-test-{{os.getpid()}}", dtype=np.float32, mode="w+", shape=(4, N))
    _ROWS[n] = float(n)
    return _ROWS[n]

def keep(x: np.ndarray) -> np.ndarray:
    _note(op="keep", file=_backing(x))
    return x  # an input passed on

def copied(x: np.ndarray) -> np.ndarray:
    _note(op="copied", file=_backing(x))
    return x.copy()

def total(x: np.ndarray) -> float:
    _note(op="total", file=_backing(x))
    return float(x.sum())
"""


@pytest.fixture
def cluster(tmp_path):
    from conftest import Cluster

    c = Cluster(tmp_path / "cluster")
    yield c
    c.close()


def _notes(path):
    import json

    return [json.loads(ln) for ln in pathlib.Path(path).read_text().splitlines()]


def _handoff(cluster, monkeypatch, module, tmp_path, producer, middle, hosts=("h1", "h1")):
    log = tmp_path / "notes.jsonl"
    log.touch()
    m = module(HANDOFF_OPS.format(log=str(log)))
    p = cluster.project(monkeypatch)
    t = p.table("items", [{"id": str(i), "n": i} for i in range(4)])
    make, mid, total = fg.op(getattr(m, producer)), fg.op(getattr(m, middle)), fg.op(m.total)
    t["x"] = make(t.n)
    t["y"] = mid(t.x)
    t["s"] = total(t.y)
    p.worker("producer", ops=[make], hosts=hosts[0])
    p.worker("middle", ops=[mid], hosts=hosts[1])
    p.worker("reader", ops=[total], hosts=hosts[1])
    assert p.run(t.x, t.y, t.s).wait(180).status == "succeeded"
    got = {r["_id"]: r["s"] for r in rows(p, "SELECT _id, s FROM items")}
    assert got == {str(i): float(i) * (1 << 18) for i in range(4)}  # identical either way
    return _notes(log), {r["name"]: r for r in rows(p, "SELECT name, process FROM fg.workers WHERE alive")}


def _arena_of(note):
    f = note["file"] or ""
    return f.rsplit("/", 1)[-1].split("-")[2] if "/fg-arena-" in f else None


def test_outputs_in_shared_memory_reach_the_next_workers_without_copies(
    cluster, monkeypatch, module, tmp_path
):
    cluster.node("h1", ["h1"])
    notes, _ = _handoff(cluster, monkeypatch, module, tmp_path, "make", "keep")
    keep = [n for n in notes if n["op"] == "keep"]
    total = [n for n in notes if n["op"] == "total"]
    # The producer copied its private array once, into its arena; the node passed that
    # region on by reference, and `keep` passed its input on, so `total` reads the same bytes.
    producers = {_arena_of(n) for n in keep}
    assert len(producers) == 1 and None not in producers, keep
    assert {_arena_of(n) for n in total} == producers
    assert all(int(next(iter(producers))) != n["pid"] for n in keep)


def test_a_copy_made_by_a_function_is_copied_like_any_private_memory(cluster, monkeypatch, module, tmp_path):
    cluster.node("h1", ["h1"])
    notes, _ = _handoff(cluster, monkeypatch, module, tmp_path, "make", "copied")
    middle = {_arena_of(n) for n in notes if n["op"] == "copied"}
    total = {_arena_of(n) for n in notes if n["op"] == "total"}
    middle_pid = {str(n["pid"]) for n in notes if n["op"] == "copied"}
    assert total == middle_pid and total != middle, "x.copy() is private: copied into its own arena"


def test_numpy_memmaps_of_shared_memory_files_are_named_in_place(cluster, monkeypatch, module, tmp_path):
    cluster.node("h1", ["h1"])
    notes, _ = _handoff(cluster, monkeypatch, module, tmp_path, "make_shared", "keep")
    for n in notes:
        assert "/dev/shm/fg-test-" in (n["file"] or ""), n
    for f in pathlib.Path("/dev/shm").glob("fg-test-*"):
        f.unlink()


def test_across_machines_tensors_are_copied(cluster, monkeypatch, module, tmp_path):
    cluster.node("a", ["a"])
    cluster.node("b", ["b"])
    notes, _ = _handoff(cluster, monkeypatch, module, tmp_path, "make", "keep", hosts=("a", "b"))
    keep = [n for n in notes if n["op"] == "keep"]
    assert {n["host"] for n in keep} == {"b"}
    producer_pids = {str(n["pid"]) for n in notes}  # none of b's readers maps a's arena
    assert all(_arena_of(n) not in producer_pids for n in keep)


TORCH_OPS = """
import json, os
import torch
import torch.multiprocessing

LOG = {log!r}
N = 1 << 18
_ROWS = None

def _backing(t):
    at = t.data_ptr()
    with open("/proc/self/maps") as f:
        for line in f:
            parts = line.split()
            lo, hi = (int(x, 16) for x in parts[0].split("-"))
            if lo <= at < hi:
                return parts[5] if len(parts) > 5 else None
    return None

def make(n: int) -> torch.Tensor:
    global _ROWS
    if _ROWS is None:
        torch.multiprocessing.set_sharing_strategy("file_system")  # shared files have names
        _ROWS = torch.zeros(4, N).share_memory_()
    _ROWS[n] = float(n)
    return _ROWS[n]

def total(x: torch.Tensor) -> float:
    with open(LOG, "a") as f:
        f.write(json.dumps({{"file": _backing(x), "type": type(x).__name__}}) + "\\n")
    return float(x.sum())
"""


def test_torch_tensors_in_shared_memory_are_named_in_place(cluster, monkeypatch, module, tmp_path):
    cluster.node("h1", ["h1"])
    log = tmp_path / "notes.jsonl"
    log.touch()
    m = module(TORCH_OPS.format(log=str(log)))
    p = cluster.project(monkeypatch)
    t = p.table("items", [{"id": str(i), "n": i} for i in range(4)])
    make, total = fg.op(m.make), fg.op(m.total)
    t["x"] = make(t.n)
    t["s"] = total(t.x)
    p.worker("producer", ops=[make])
    p.worker("reader", ops=[total])
    assert p.run(t.x, t.s).wait(180).status == "succeeded"
    assert {r["s"] for r in rows(p, "SELECT s FROM items")} == {float(i) * (1 << 18) for i in range(4)}
    notes = _notes(log)
    assert {n["type"] for n in notes} == {"Tensor"}
    assert all("/torch_" in (n["file"] or "") for n in notes), notes


GPU_OPS = """
import json, os
import numpy as np
from fieldgraph.tables import tensors

LEDGER = {ledger!r}

def _note(what, id_):
    with open(LEDGER, "a") as f:
        f.write(json.dumps({{"what": what, "id": id_, "pid": os.getpid(),
                            "host": os.environ.get("FG_HOST_ID")}}) + "\\n")

class OnGpu:
    \"\"\"A stand-in for a CUDA tensor: host data plus an identity.\"\"\"
    def __init__(self, data, ident, opened=False):
        self.data, self.ident, self.opened = data, ident, opened

class FakeDevices(tensors.Devices):
    \"\"\"The CUDA layer of tensors.py over OnGpu values, logging every handle's fate.\"\"\"
    def is_device(self, v):
        return isinstance(v, OnGpu)
    def stored_dtype(self, v):
        return v.data.dtype.name
    def to_host(self, values):
        return [(v.data, v.data.dtype.name) for v in values]
    def export(self, v):
        _note("export", v.ident)
        return json.dumps({{"id": v.ident, "data": v.data.tolist()}}).encode()
    def open(self, handle):
        d = json.loads(handle)
        _note("open", d["id"])
        return OnGpu(np.array(d["data"], np.float32), d["id"], opened=True)
    def discard(self, handle):
        _note("discard", json.loads(handle)["id"])

def _install():
    tensors.DEVICES = FakeDevices()
    return _Installed()

class _Installed:
    # Unpickled with the functions that use it (ops travel by value), so the fake device
    # layer is in place in each worker process before its first batch is decoded.
    def __reduce__(self):
        return (_install, ())

_FAKE = _install()

def produce(n: int) -> OnGpu:
    assert _FAKE
    return OnGpu(np.full(8, float(n), np.float32), f"{{n}}-{{os.getpid()}}-{{os.urandom(4).hex()}}")

def use(x) -> float:
    assert _FAKE
    # opened handle: the GPU original; otherwise the host copy (an ndarray)
    with open(LEDGER, "a") as f:
        f.write(json.dumps({{"what": "use", "opened": isinstance(x, OnGpu) and x.opened}}) + "\\n")
    return float((x.data if isinstance(x, OnGpu) else x).sum())
"""


def _ledger(path):
    import collections

    notes = _notes(path)
    exported = [n["id"] for n in notes if n["what"] == "export"]
    fate = collections.Counter(n["id"] for n in notes if n["what"] in ("open", "discard"))
    assert len(set(exported)) == len(exported)
    assert {i: fate[i] for i in exported} == {i: 1 for i in exported}, "each handle used exactly once"
    assert set(fate) <= set(exported)
    return notes


def _gpu_job(cluster, monkeypatch, module, tmp_path, readers=1, hosts=("h1", "h1")):
    ledger = tmp_path / "ledger.jsonl"
    ledger.touch()
    m = module(GPU_OPS.format(ledger=str(ledger)))
    p = cluster.project(monkeypatch)
    t = p.table("items", [{"id": str(i), "n": i} for i in range(6)])
    produce = fg.op(m.produce)
    t["x"] = produce(t.n)
    uses = []
    for k in range(readers):
        use = fg.op(m.use, name=f"use{k}")
        t[f"s{k}"] = use(t.x)
        uses.append(use)
    p.worker("gpu_a", ops=[produce], hosts=hosts[0])
    p.worker("gpu_b", ops=uses, hosts=hosts[1])
    job = p.run(t.x, *[t[f"s{k}"] for k in range(readers)]).wait(180)
    assert job.status == "succeeded"
    for k in range(readers):
        assert {r[f"s{k}"] for r in rows(p, f"SELECT s{k} FROM items")} == {8.0 * i for i in range(6)}
    return p, t, m, ledger


def test_gpu_values_reach_a_reader_on_the_same_machine_as_handles(cluster, monkeypatch, module, tmp_path):
    cluster.node("h1", ["h1"])
    *_, ledger = _gpu_job(cluster, monkeypatch, module, tmp_path)
    notes = _ledger(ledger)
    assert [n["opened"] for n in notes if n["what"] == "use"] == [True] * 6
    assert not [n for n in notes if n["what"] == "discard"]


def test_a_second_reader_gets_host_copies_and_no_handle_leaks(cluster, monkeypatch, module, tmp_path):
    cluster.node("h1", ["h1"])
    *_, ledger = _gpu_job(cluster, monkeypatch, module, tmp_path, readers=2)
    notes = _ledger(ledger)
    used = [n["opened"] for n in notes if n["what"] == "use"]
    assert used.count(True) == 6 and used.count(False) == 6


def test_handles_of_rows_that_hit_go_back_to_their_producer(cluster, monkeypatch, module, tmp_path):
    cluster.node("h1", ["h1"])
    p, t, m, ledger = _gpu_job(cluster, monkeypatch, module, tmp_path)
    job = p.run(t.x, t.s0, refresh=[fg.op(m.produce)]).wait(180)  # same values: `use` hits
    assert job.status == "succeeded"
    notes = _ledger(ledger)
    assert len([n for n in notes if n["what"] == "discard"]) == 6


def test_gpu_values_cross_machines_as_host_copies(cluster, monkeypatch, module, tmp_path):
    cluster.node("a", ["a"])
    cluster.node("b", ["b"])
    *_, ledger = _gpu_job(cluster, monkeypatch, module, tmp_path, hosts=("a", "b"))
    notes = _ledger(ledger)
    assert [n["opened"] for n in notes if n["what"] == "use"] == [False] * 6
    discards = [n for n in notes if n["what"] == "discard"]
    assert len(discards) == 6 and {n["host"] for n in discards} == {"a"}, "released by the producer"
