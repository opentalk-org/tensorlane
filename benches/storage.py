"""Bytes a stored row costs (design §8, version cost), by input class: an int64 column, a
string column, the rows of a 1→N op (4 children per parent) and a file column (1 KB blobs,
N/10 rows). Each class is one op over an N-row table, run once in test mode. Prints, per
output row, the bytes of the files the latest versions reference (table data and its `_id`
index, the op cache's data and its key index, the rows of `blobs.lance` without the
payloads), the table's and cache's bytes on disk before `fg gc`, the bytes of each table
column with its Lance encodings, and the medians of a full scan, a point read by `_id` and
an unchanged rerun.

    uv run --project python python benches/storage.py [N]
"""

import collections
import os
import pathlib
import re
import sys
import time
from collections.abc import Iterator

import lance
import pyarrow as pa
from _common import RUNS, hardware, project, report
from lance.file import LanceFileReader

import fieldgraph as fg


def double(x: int) -> int:
    return 2 * x


def label(x: int) -> str:
    return f"item {x:08d} of the set"


def parts(x: int) -> Iterator[dict]:
    for k in range(4):
        yield {"v": 4 * x + k}


def blob(x: int) -> pathlib.Path:
    f = pathlib.Path(os.environ["FG_BENCH_BLOBS"]) / f"{x}.bin"
    f.write_bytes(x.to_bytes(8, "little") * 128)
    return f


def leaves(schema: pa.Schema) -> list[str]:
    """Leaf column names in Lance file column order."""
    out = []

    def walk(f: pa.Field, prefix: str) -> None:
        if pa.types.is_struct(f.type):
            for c in f.type:
                walk(c, f"{prefix}{f.name}.")
        elif pa.types.is_list(f.type) or pa.types.is_large_list(f.type):
            walk(f.type.value_field, f"{prefix}{f.name}[].")
        else:
            out.append(prefix + f.name)

    for f in schema:
        walk(f, "")
    return out


ENCODINGS = r"(ConstantLayout|FullZipLayout|InlineBitpacking|OutOfLineBitpacking|Fsst|Rle|Lz4|Zstd)"


def referenced(path: pathlib.Path) -> tuple[int, int, dict[str, tuple[int, set]]]:
    """Data bytes, index bytes and per-column bytes and encodings of the latest version."""
    ds = lance.dataset(str(path))
    data, columns = 0, collections.defaultdict(lambda: [0, set()])
    for frag in ds.get_fragments():
        for df in frag.data_files():
            f = path / "data" / df.path
            data += f.stat().st_size
            md = LanceFileReader(str(f)).metadata()
            for name, col in zip(leaves(md.schema), md.columns, strict=False):
                c = columns[name]
                c[0] += sum(b.size for pg in col.pages for b in pg.buffers)
                c[0] += sum(b.size for b in col.column_buffers)
                for pg in col.pages:
                    c[1].update(re.findall(ENCODINGS, str(pg.encoding)))
    index = sum(
        f.stat().st_size
        for i in ds.list_indices()
        for f in (path / "_indices" / i["uuid"]).rglob("*")
        if f.is_file()
    )
    return data, index, columns


def on_disk(path: pathlib.Path) -> int:
    return sum(f.stat().st_size for f in path.rglob("*") if f.is_file()) if path.exists() else 0


def case(cls: str, n: int) -> None:
    fn, rows = {"int": (double, n), "str": (label, n), "1→N": (parts, n // 4), "blob": (blob, n // 10)}[cls]
    p = project("test")
    store = pathlib.Path(p._bench_tmp.name) / "store"
    os.environ["FG_BENCH_BLOBS"] = p._bench_tmp.name
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(rows)])
    if cls == "1→N":
        target = p.table("kids", fg.op(fn, name="y", key=None)(t.x))
        name = "kids"
    else:
        t["y"] = fg.op(fn, name="y")(t.x)
        target, name = t.y, "nums"
    started = time.perf_counter()
    job = p.run(target).wait()
    assert job.status == "succeeded", job._error
    wrote = time.perf_counter() - started
    table, cache = store / "tables" / f"{name}.lance", store / "cache" / "y.lance"
    out = lance.dataset(str(table)).count_rows()
    t_data, t_index, columns = referenced(table)
    c_data, c_index, _ = referenced(cache)
    blobs = referenced(store / "blobs.lance")[0] if cls == "blob" else 0
    total = t_data + t_index + c_data + c_index + blobs
    disk = sum(on_disk(store / d / f"{x}.lance") for d, x in (("tables", name), ("cache", "y")))
    print(
        f"{cls:<5} {out} rows, B/row: table {t_data / out:.1f} + _id index {t_index / out:.1f}, "
        f"cache {c_data / out:.1f} + key index {c_index / out:.1f}, blob rows {blobs / out:.1f}; "
        f"referenced {total / out:.1f}, table and cache on disk {disk / out:.1f}; run {wrote:.2f} s"
    )
    for col, (b, enc) in columns.items():
        if b >= out / 10:
            print(f"      {col:<16} {b / out:6.2f} B/row  {','.join(sorted(enc))}")
    last = f"{rows - 1}" if cls != "1→N" else None
    if last is None:
        last = p.sql("SELECT max(_id) AS m FROM kids").to_pylist()[0]["m"]
    samples: dict[str, list[float]] = {"scan": [], "point": [], "rerun": []}
    for _ in range(RUNS):
        t0 = time.perf_counter()
        p.sql(f"SELECT * FROM {name}").to_arrow()
        t1 = time.perf_counter()
        p.sql(f"SELECT * FROM {name} WHERE _id = '{last}'").to_arrow()
        t2 = time.perf_counter()
        assert p.run(target).wait().status == "succeeded"
        t3 = time.perf_counter()
        samples["scan"].append(1e3 * (t1 - t0))
        samples["point"].append(1e3 * (t2 - t1))
        samples["rerun"].append(1e3 * (t3 - t2))
    for what, s in samples.items():
        report(f"storage {what}", f"{cls}, {out} rows", "ms", s)


def main() -> None:
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 200_000
    print(f"# storage on {hardware()}, N = {n}")
    for cls in ("int", "str", "1→N", "blob"):
        case(cls, n)


if __name__ == "__main__":
    main()
