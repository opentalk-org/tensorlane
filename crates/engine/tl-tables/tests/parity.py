"""Hand-written counterparts of the workloads in parity.rs. Prints `name milliseconds reads writes`.

Nothing here hashes, verifies, versions or indexes data. Every opened file counts as one request.
"""

import mmap
import os
import statistics
import sys
import time

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.feather as feather
import pyarrow.parquet as pq

root, repeat, latency = sys.argv[1], int(sys.argv[2]), float(sys.argv[3]) / 1000
requests = [0, 0]


def path(name: str, write: bool) -> str:
    requests[write] += 1
    time.sleep(latency)
    return os.path.join(root, name)


def measure(name: str, work) -> None:
    times = []
    for i in range(repeat):
        requests[:] = [0, 0]
        start = time.perf_counter()
        work(i)
        times.append((time.perf_counter() - start) * 1000)
    print(name, f"{statistics.median(times):.2f}", *requests)


ROWS = 1_000_000
ids = pa.array(range(ROWS), pa.int64())
source = pa.table(
    {
        "id": ids,
        "x": pc.multiply(ids.cast(pa.float64()), 0.5),
        "y": pa.array([float(i * 7919 % 1_000_003) for i in range(ROWS)]),
        "s": pa.array([f"row{i % 1000}" for i in range(ROWS)]),
    }
)


def derive(table: pa.Table) -> pa.Table:
    z = pc.add(pc.multiply(table["x"], 2.0), table["y"])
    return pa.table({"id": table["id"], "z": z})


def two_stages_parquet(i: int) -> None:
    pq.write_table(source, path(f"a{i}.parquet", True))
    pq.write_table(derive(pq.read_table(path(f"a{i}.parquet", False))), path(f"b{i}.parquet", True))
    assert pq.read_table(path(f"b{i}.parquet", False)).num_rows == ROWS


def two_stages_arrow(i: int) -> None:
    write = lambda table, name: feather.write_feather(table, path(name, True), compression="uncompressed")
    read = lambda name: feather.read_table(path(name, False), memory_map=False)
    write(source, f"a{i}.arrow")
    write(derive(read(f"a{i}.arrow")), f"b{i}.arrow")
    assert read(f"b{i}.arrow").num_rows == ROWS


measure("two_stages/parquet", two_stages_parquet)
measure("two_stages/arrow_file", two_stages_arrow)
measure("read_again/parquet", lambda _: pq.read_table(path("a0.parquet", False)))
measure("read_again/arrow_file", lambda _: feather.read_table(path("a0.arrow", False), memory_map=False))

tensor = pa.array([float(i % 251) for i in range(8192 * 768)], pa.float32())
raw = tensor.buffers()[1]


def tensor_write(i: int) -> None:
    with open(path(f"t{i}.bin", True), "wb") as file:
        file.write(raw)


def tensor_read(i: int) -> None:
    with open(path(f"t{i}.bin", False), "rb") as file:
        values = pa.Array.from_buffers(pa.float32(), 8192 * 768, [None, pa.py_buffer(file.read())])
    assert values[-1].as_py() == tensor[-1].as_py()


def tensor_map(i: int) -> None:
    with open(path(f"t{i}.bin", False), "rb") as file:
        view = mmap.mmap(file.fileno(), 0, access=mmap.ACCESS_READ)
    values = pa.Array.from_buffers(pa.float32(), 8192 * 768, [None, pa.py_buffer(view)])
    # Touch every page, as a consumer would.
    assert pc.sum(values).as_py() > 0


measure("tensor_write/raw_file", tensor_write)
measure("tensor_read/raw_file", tensor_read)
measure("tensor_read/mmap_and_sum", tensor_map)

wide = pa.table({f"c{i}": pc.multiply(pc.add(ids.slice(0, 200_000), i), 7919) for i in range(50)})
pq.write_table(wide, os.path.join(root, "wide.parquet"))
feather.write_feather(wide, os.path.join(root, "wide.arrow"), compression="uncompressed")


class Remote:
    """A file whose reads are requests: the size, the footer and each coalesced range."""

    closed = False

    def __init__(self, name: str) -> None:
        self.file = open(path(name, False), "rb")

    def read(self, size: int = -1) -> bytes:
        requests[0] += 1
        time.sleep(latency)
        return self.file.read(size)

    def __getattr__(self, name: str):
        return getattr(self.file, name)


def project_parquet(_: int) -> None:
    table = pq.read_table(pa.PythonFile(Remote("wide.parquet"), "r"), columns=["c40", "c7"], pre_buffer=True)
    assert table.num_columns == 2


measure("project_2_of_50/parquet", project_parquet)
measure(
    "project_2_of_50/arrow_file",
    lambda _: feather.read_table(path("wide.arrow", False), columns=["c40", "c7"], memory_map=False),
)
