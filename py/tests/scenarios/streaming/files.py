"""Read real repository files through a CLI run, consumer, and owner restart."""
import json

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from sdk_project import kill_isolated_host, pipeline, repo, finish
from sdk_retry import invoke, rejected

SCHEMA = pa.schema([("id", pa.int64()), ("amount", pa.int64()), ("note", pa.string())])
SOURCE = "flow.tlane:incoming"
RESULT = "flow.tlane:result"
QUERY = f'select _pos, _id, id, amount, note from "{SOURCE}" order by _pos'


def write(path, rows):
    if path.suffix == ".jsonl":
        path.write_text("\n".join(json.dumps(r) for r in rows))
    else:
        pq.write_table(pa.Table.from_pylist(rows, schema=SCHEMA), path, row_group_size=337)


def declare(repo, kind, temp=False):
    path = repo / f"orders.{kind}"
    write(path, [])
    prefix = "temp " if temp else ""
    pipeline(repo, f"""
type Order {{ key id: int, amount: int, note: str? }}
from "leaf.py" import total
{prefix}let incoming: Order = {kind}("{path.name}")
let result = total(incoming.amount group all)
""", """
from collections.abc import Iterator

def total(values: Iterator[int]) -> int:
    return sum(values)
""")
    return path


@pytest.mark.parametrize("kind", ["jsonl", "parquet"])
def test_file_input(repo, kind):
    path = declare(repo, kind)
    rows = [dict(id=11+i, amount=i-23, note=None if i%7 else f"ink ☂ {i}") for i in range(4097)]
    write(path, rows)
    first = invoke(repo, "plan", RESULT)
    cold = invoke(repo, "run", RESULT, "--plan", first["plan_hash"])
    assert (cold["leases"], cold["completed_rows"]) == (2, len(rows)+1)
    actual = invoke(repo, "sql", QUERY)
    ids = [row["_id"] for row in actual]
    assert len(set(ids)) == len(rows)

    def verify():
        assert invoke(repo, "sql", QUERY) == [
            dict(row, _pos=i, _id=ids[i]) for i, row in enumerate(rows)
        ]
        expected = sum(row["amount"] for row in rows)
        assert invoke(repo, "sql", f'select value from "{RESULT}"') == [{"value": expected}]
        assert invoke(repo, "run", RESULT)["leases"] == 0

    verify()
    kill_isolated_host(repo)
    assert invoke(repo, "run", RESULT)["leases"] == 0
    before = invoke(repo, "plan", RESULT)
    rows[3124]["note"] = "untouched amount"
    write(path, rows)
    rejected(repo, "run", RESULT, "--plan", before["plan_hash"])
    assert invoke(repo, "run", RESULT)["leases"] == 1
    verify()
    rows[-1]["amount"] = -859
    write(path, rows)
    assert invoke(repo, "run", RESULT)["leases"] == 2
    verify()
    clean = ("--store", str(repo.parent / "clean"))
    assert invoke(repo, *clean, "run", SOURCE)["leases"] == 1
    assert invoke(repo, *clean, "run", RESULT)["leases"] == 1
    for sql in (QUERY, f'select _id, _pos, value from "{RESULT}"'):
        assert invoke(repo, *clean, "sql", sql) == invoke(repo, "sql", sql)


@pytest.mark.parametrize("kind", ["jsonl", "parquet"])
@pytest.mark.parametrize("temp", [False, True])
def test_file_empty_and_streamed(repo, kind, temp):
    path = declare(repo, kind, temp)
    for amounts in ([], [3, 5, 2, 1], []):
        write(path, [dict(id=i, amount=x) for i, x in enumerate(amounts)])
        assert invoke(repo, "run", RESULT)["status"] == "succeeded"
        assert invoke(repo, "sql", f'select value from "{RESULT}"') == [{"value": sum(amounts)}]
        assert invoke(repo, "run", RESULT)["leases"] == 0


@pytest.mark.parametrize("case", [
    "truncated", "empty_schema", "wide_schema", "partial", "fraction", "extra", "joined", "duplicate",
])
def test_file_failure_is_atomic(repo, case):
    path = declare(repo, "parquet" if case in ("truncated", "empty_schema", "wide_schema") else "jsonl")
    one = dict(id=14, amount=6, note=None)
    write(path, [one])
    assert invoke(repo, "run", SOURCE)["completed_rows"] == 1
    current = invoke(repo, "sql", QUERY)
    if case == "truncated":
        path.write_bytes(path.read_bytes()[:-3])
    elif case == "empty_schema":
        pq.write_table(pa.table({"unknown": pa.array([], type=pa.int64())}), path)
    elif case == "wide_schema":
        # A tiny Parquet file can advertise a large tensor under a null parent.
        tensor = pa.nulls(1, type=pa.list_(pa.int64(), 9_000_000))
        pq.write_table(pa.table({"v": tensor}), path)
    else:
        write(path, [dict(id=i, amount=i*4) for i in range(2049)])
        with path.open("a") as out:
            out.write("\n" + {
                "fraction": '{"id":3000,"amount":3.99}',
                "extra": '{"id":3000,"amount":0,"x":1}',
                "partial": '{"id":3000,',
                "duplicate": '{"id":3000,"\\u0069d":3001,"amount":5}',
                "joined": '{"id":3000,"amount":2} {"id":3001,"amount":5}',
            }[case])
    failed = invoke(repo, "run", SOURCE, status=1)
    assert (failed["status"], failed["completed_rows"]) == ("failed", 0)
    if case == "wide_schema":
        assert "file input row exceeds worker memory" in failed["error"], failed
    kill_isolated_host(repo)
    assert invoke(repo, "sql", QUERY) == current
    write(path, [dict(one, amount=314)])
    # Retry must still consume the captured broken file, even after a checkout edit.
    retry = invoke(repo, "retry", failed["run_id"], status=1)
    assert retry["status"] == "failed"
    assert retry["error"] == failed["error"]
    assert invoke(repo, "sql", QUERY) == current
    assert invoke(repo, "run", SOURCE)["completed_rows"] == 1
    assert invoke(repo, "sql", QUERY) == [dict(current[0], amount=314)]


def test_file_tensor(repo):
    path = repo / "samples.jsonl"
    path.write_text('{"v":[[1,2.5],[3,-4]]}\n')
    pipeline(repo, """
type Sample { v: tensor[f32, 2, 2] }
let incoming: Sample = jsonl("samples.jsonl")
""")
    assert invoke(repo, "run", SOURCE)["completed_rows"] == 1
    query = f'select v from "{SOURCE}"'
    expected = [{"v": [1.0, 2.5, 3.0, -4.0]}]
    assert invoke(repo, "sql", query) == expected
    for bad in ([1, 2, 3, 4], [[1], [2, 3, 4]], [[1, None], [3, 4]], [[1e64, 1], [1, 2]]):
        path.write_text(json.dumps({"v": bad}))
        assert invoke(repo, "run", SOURCE, status=1)["status"] == "failed"
        assert invoke(repo, "sql", query) == expected


@pytest.mark.parametrize("nested", [False, True])
def test_file_blob_layout(repo, nested):
    path = repo / "blobs.parquet"

    def file(binary, values):
        column = pa.array(values, type=pa.list_(binary) if nested else binary)
        pq.write_table(pa.table({"body": column}), path)

    payload = b"v" * 52
    file(pa.binary(), [[payload]] if nested else [payload])
    pipeline(repo, f"""
type Packet {{ body: {"list[blob]" if nested else "blob"} }}
let incoming: Packet = parquet("blobs.parquet")
""")
    assert invoke(repo, "run", SOURCE)["completed_rows"] == 1
    # The forbidden layout is visible in the schema, even in a zero-row file.
    file(pa.binary(52), [])
    failed = invoke(repo, "run", SOURCE, status=1)
    assert "Parquet blobs require inline binary data" in failed["error"]
    assert invoke(repo, "sql", f'select count(*) as n from "{SOURCE}"') == [{"n": 1}]


@pytest.mark.parametrize("source", ["external", "jsonl"])
def test_tensor_input_axes_and_nulls(repo, source):
    import tensorlane as tl

    path = repo / "tiles.jsonl"
    rows = [
        dict(id=19, matrix=[[1, 2], [3, 4]], tiles=[[5, 6], None, [-7, 8]]),
        dict(id=20, matrix=None, tiles=[]),
        dict(id=21, matrix=[[9, 10], [11, 12]], tiles=None),
    ]
    edited = source == "external"
    declaration = 'external incoming: Image' if edited else 'let incoming: Image = jsonl("tiles.jsonl")'
    if not edited:
        write(path, rows)
    pipeline(repo, """
type Image { key id: int, matrix: tensor[f32, 2, 2]?, tiles: list[tensor[i16, 2]?]? }
""" + declaration)
    table = (db := tl.connect(repo)).table(SOURCE)
    if edited:
        table.append(rows)
    else:
        finish(db.run(SOURCE))
    query = f'select id, matrix, tiles from "{SOURCE}" order by id'
    expected = [dict(row, matrix=sum(row["matrix"], []) if row["matrix"] else None) for row in rows]
    assert db.sql(query).all() == expected
    for bad in (dict(matrix=[1, 2, 3, 4]), dict(tiles=[[1]]), dict(tiles=[[1, None]]),
                dict(tiles=[[2, 32768]])):
        change = dict(rows[0], **bad)
        with pytest.raises(tl.TensorlaneError):
            if edited:
                table.upsert(change)
            else:
                write(path, [change])
                finish(db.run(SOURCE))
        assert db.sql(query).all() == expected
    changed = dict(rows[0], matrix=None, tiles=[None, [31, 32]])
    if edited:
        table.upsert(changed)
    else:
        write(path, [changed, *rows[1:]])
        finish(db.run(SOURCE))
    kill_isolated_host(repo)
    assert db.sql(query).all() == [changed, *expected[1:]]


def test_file_tensor_list(repo):
    path = repo / "samples.jsonl"
    path.write_text('{"v":[[[1,2.5],[3,-4]], [[5,6],[7,8]]]}\n{"v":[]}')
    pipeline(repo, """
type Sample { v: list[tensor[f32, 2, 2]] }
let incoming: Sample = jsonl("samples.jsonl")
""")
    assert invoke(repo, "run", SOURCE)["completed_rows"] == 2
    query = f'select v from "{SOURCE}" order by _pos'
    expected = [{"v": [[1.0, 2.5, 3.0, -4.0], [5.0, 6.0, 7.0, 8.0]]}, {"v": []}]
    assert invoke(repo, "sql", query) == expected
    for bad in ([1, 2, 3, 4], [[1], [2, 3, 4]]):
        path.write_text(json.dumps({"v": [[[5, 6], [7, 8]], bad]}))
        assert invoke(repo, "run", SOURCE, status=1)["status"] == "failed"
        assert invoke(repo, "sql", query) == expected


@pytest.mark.parametrize("nested", [False, True])
def test_file_parquet_tensor_elements_are_dense(repo, nested):
    path = repo / "pairs.parquet"
    pair = pa.list_(pa.int16(), 2)
    dtype = pa.list_(pair) if nested else pair
    kind = "list[tensor[i16, 2]]" if nested else "tensor[i16, 2]"

    def stage(last):
        pairs = [[1, 2], last]
        values = [[v] for v in pairs] if nested else pairs
        table = pa.table({"v": pa.array(values, type=dtype)})
        pq.write_table(table, path, row_group_size=1)
        return table.to_pylist()

    expected = stage([3, 4])
    pipeline(repo, f'type R {{ v: {kind} }}\nlet incoming: R = parquet("pairs.parquet")')
    query = f'select v from "{SOURCE}" order by _pos'
    assert invoke(repo, "run", SOURCE)["completed_rows"] == 2
    assert invoke(repo, "sql", query) == expected
    stage([5, None])
    failed = invoke(repo, "run", SOURCE, status=1)
    assert failed["status"] == "failed"
    assert invoke(repo, "sql", query) == expected


@pytest.mark.parametrize("kind", ["jsonl", "parquet", "external"])
def test_nullable_record_projection(repo, kind):
    import tensorlane as tl

    shapes = [None, [], [None], [dict(value=None)], [dict(value=19), None, dict(value=-5)]]
    rows = [dict(id=i, entries=shapes[i % len(shapes)]) for i in range(2051)]
    declaration = "external incoming: Packet"
    if kind != "external":
        path = repo / f"rows.{kind}"
        declaration = f'let incoming: Packet = {kind}("{path.name}")'
        if kind == "parquet":
            pq.write_table(pa.Table.from_pylist(rows), path, row_group_size=337)
        else:
            write(path, rows)
    pipeline(repo, """
type Entry { value: int? }
type Packet { key id: int, entries: list[Entry?]? }
""" + declaration + """
let result = sql`select id, entries as kept from ${incoming} where id >= 1`
""")
    db = tl.connect(repo)
    if kind == "external":
        db.table(SOURCE).append(rows)
    expected = [dict(id=r["id"], kept=r["entries"]) for r in rows[1:]]
    for restart in [False, True]:
        if restart:
            kill_isolated_host(repo)
        assert (finish(db.run(RESULT))["leases"] == 0) == restart
        assert db.sql(f'select id, kept from "{RESULT}" order by _pos').all() == expected
    kill_isolated_host(repo)


def test_file_worker_blob_ranges_and_output_scope(repo):
    pipeline(repo, """
from "leaf.py" import files, forward, size, forge
let paths = files()
let copied = forward(paths.value)
let result = size(copied.value)
let invalid = forge(paths.value)
""", """
from collections.abc import Iterator
from pathlib import Path
import os

def files() -> Iterator[Path]:
    for n in (0, 7, 80000, 5242881, 68157441):
        path = Path(os.environ["TMPDIR"]) / str(n)
        with path.open("wb") as file:
            file.seek(max(0, n - 5))
            file.write(b"x" * min(n, 5))
        yield path

def forward(path: Path) -> Path:
    return path

def size(path: Path) -> int:
    n = path.stat().st_size
    with path.open("rb", buffering=0) as source:
        source.seek(max(0, n-5))
        assert source.read() == b"x" * min(5, n)
    return n

def forge(path: Path) -> Path:
    path.descriptor = b"z" * 32 + path.descriptor[32:]
    return path
""")
    for name in ("paths", "copied", "result"):
        assert invoke(repo, "run", "flow.tlane:" + name)["leases"] == 1
        kill_isolated_host(repo)
    assert invoke(repo, "run", RESULT)["leases"] == 0
    assert invoke(repo, "sql", f'select value from "{RESULT}" order by _pos') == [
        {"value": n} for n in (0, 7, 80000, 5242881, 68157441)
    ]
    failed = invoke(repo, "run", "flow.tlane:invalid", status=1)
    assert failed["status"] == "failed" and "unassigned blob" in failed["error"]


@pytest.mark.parametrize("fuse", ["0","1"])
def test_file_worker_blob_or_inline_path(repo, monkeypatch, fuse):
    monkeypatch.setenv("TL_FUSE", fuse)
    pq.write_table(pa.table({"body": [b"a" * 52, b"abc", b""]}), repo / "blobs.parquet")
    pipeline(repo, """
type Packet { body: blob }
from "leaf.py" import length, forward
let incoming: Packet = parquet("blobs.parquet")
let copied = forward(incoming.body)
let direct = length(incoming.body)
let result = length(copied.value)
""", """
from pathlib import Path
import mmap
import os

def forward(path: Path) -> Path:
    return path

def length(path: Path) -> int:
    data = path.read_bytes()
    filename = Path(os.fspath(path))
    assert filename == Path(os.fspath(path))
    if path.descriptor is not None and os.environ.get("TL_FUSE") == "1":
        assert filename.name == path.descriptor[:32].hex()
        assert filename.stat().st_mode & 0o222 == 0
    if data:
        with filename.open("rb") as f, mmap.mmap(f.fileno(),0,access=mmap.ACCESS_READ) as view:
            assert view[:] == data
    return len(data)
""")
    for target in ("flow.tlane:direct", RESULT):
        assert invoke(repo, "run", target)["status"] == "succeeded"
        assert invoke(repo, "sql", f'select value from "{target}" order by _pos') == [
            {"value": n} for n in (52, 3, 0)
        ]


def test_a_spread_reads_parquet_lists(repo):
    # The file names list items `element` and lets them be null; the spread
    # compared that with the declared layout.
    pipeline(repo, """
type Part { size: int, note: str? }
type Row { id: int, tags: list[int], parts: list[Part], odd: list[int?]? }
let rows: Row = parquet("rows.parquet")
let merged = [...rows, ...rows]
""", "")
    lists = pa.list_(pa.int64())
    parts = pa.list_(pa.struct([("size", pa.int64()), ("note", pa.string())]))
    schema = pa.schema([("id", pa.int64()), ("tags", lists), ("parts", parts), ("odd", lists)])
    rows = [
        {"id": 1, "tags": [], "parts": [], "odd": None},
        {"id": 2, "tags": [7, 8], "parts": [{"size": 1, "note": None}, {"size": 2, "note": "b"}], "odd": [None, 4]},
    ]
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), repo / "rows.parquet")
    assert invoke(repo, "run", "flow.tlane:merged")["status"] == "succeeded"
    query = 'SELECT id, tags, parts, odd FROM "flow.tlane:merged" ORDER BY _pos'
    assert invoke(repo, "sql", query) == rows * 2
    broken = pa.Table.from_pylist([{**rows[1], "tags": [None]}], schema=schema)
    pq.write_table(broken, repo / "rows.parquet")
    assert invoke(repo, "run", "flow.tlane:merged", status=1)["status"] == "failed"
    assert invoke(repo, "sql", query) == rows * 2
