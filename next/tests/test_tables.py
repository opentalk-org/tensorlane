"""Tables: ids, order, versions, editing, yields (design section 3.3, 8)."""

import dataclasses
import datetime
import decimal
import enum
import json
import os
import pathlib
import re
import subprocess
import time
import uuid
from collections.abc import Iterable, Iterator

import numpy as np
import numpy.typing as npt
import pytest

import fieldgraph as fg
from conftest import StoreProxy, fg_cli, progress, rows, stored_blobs, table_version, wait_for


def test_literal_rows_and_edits(p):
    t = p.table("labels", [{"id": "a", "label": "cat"}, {"id": "b", "label": "dog"}])
    assert rows(p, "SELECT * FROM labels ORDER BY _pos") == [
        {"_id": "a", "id": "a", "label": "cat"},
        {"_id": "b", "id": "b", "label": "dog"},
    ]
    t.append([{"id": "c", "label": "cow"}])
    t.update("a", label="lion")
    t.delete("b")
    got = rows(p, "SELECT _id, label FROM labels ORDER BY _pos")
    assert got == [{"_id": "a", "label": "lion"}, {"_id": "c", "label": "cow"}]
    assert [r["_pos"] for r in rows(p, "SELECT _pos FROM labels ORDER BY _pos")] == [[0], [2]]


def test_editing_a_missing_row_fails_and_writes_nothing(p):
    t = p.table("t", [{"id": "a", "x": 1}])
    v = table_version(p, "t")
    with pytest.raises(Exception, match="nope"):
        t.update("nope", x=2)
    with pytest.raises(Exception, match="gone"):
        t.delete("gone")
    assert table_version(p, "t") == v


def test_redefining_unchanged_literal_rows_writes_nothing(p):
    p.table("t", [{"id": "a", "x": 1}])
    v = table_version(p, "t")
    p.table("t", [{"id": "a", "x": 1}])
    assert table_version(p, "t") == v
    p.table("t", [{"id": "a", "x": 2}])
    assert table_version(p, "t") > v


def test_literal_rows_switched_back_are_the_table(p):
    p.table("t", [{"id": "a", "x": 1}])
    p.table("t", [{"id": "a", "x": 2}])
    p.table("t", [{"id": "a", "x": 1}])
    assert rows(p, "SELECT _id, x FROM t") == [{"_id": "a", "x": 1}]


def test_literal_rows_in_another_order_are_reordered(p):
    p.table("t", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    p.table("t", [{"id": "b", "x": 2}, {"id": "a", "x": 1}])
    assert [r["_id"] for r in rows(p, "SELECT _id FROM t ORDER BY _pos")] == ["b", "a"]


def same_twice(n: int) -> Iterator[dict]:
    yield {"id": "same", "v": 1}
    yield {"id": "same", "v": 2}


def test_duplicate_ids_are_errors(p):
    with pytest.raises(Exception, match="duplicate"):
        p.table("t", [{"id": "a"}, {"id": "a"}])
    s = p.table("s", fg.op(same_twice)(n=1))
    job = p.run(s).wait()
    assert job.status == "failed"
    [err] = rows(p, "SELECT op, error_type, message FROM fg.errors WHERE job = ?", [job.id])
    assert (err["op"], err["error_type"]) == ("same_twice", "DuplicateId") and '"same_twice:same"' in err[
        "message"
    ]


def numbered(text: str) -> Iterator[dict]:
    for i, w in enumerate(text.split()):
        yield {"id": i, "word": w}


def test_a_duplicate_id_across_parents_fails_the_job_with_a_reason(p):
    docs = p.table("docs", [{"id": "a", "text": "ala ma kota"}, {"id": "b", "text": "kot ma"}])
    job = p.run(p.table("words", fg.op(numbered)(docs.text))).wait()
    assert job.status == "failed"
    [err] = rows(p, "SELECT op, error_type, message FROM fg.errors WHERE job = ?", [job.id])
    assert (err["op"], err["error_type"]) == ("numbered", "DuplicateId")
    assert 'duplicate _id "docs:0" in words' in err["message"]


def test_a_new_parent_yielding_an_existing_id_fails_the_job(p):
    docs = p.table("docs", [{"id": "a", "text": "ala ma"}])
    words = p.table("words", fg.op(numbered)(docs.text))
    assert p.run(words).wait().status == "succeeded"
    docs.update("a", text="ala ma kota")
    assert p.run(words).wait().status == "succeeded"
    assert [r["_parent"] for r in rows(p, "SELECT _parent FROM words ORDER BY _pos")] == ["a"] * 3
    docs.append([{"id": "b", "text": "kot"}])
    job = p.run(words).wait()
    assert job.status == "failed"
    [err] = rows(p, "SELECT op, error_type, message FROM fg.errors WHERE job = ?", [job.id])
    assert (err["op"], err["error_type"]) == ("numbered", "DuplicateId")
    assert 'duplicate _id "docs:0" in words' in err["message"]
    assert [r["word"] for r in rows(p, "SELECT word FROM words ORDER BY _pos")] == ["ala", "ma", "kota"]


@pytest.mark.parametrize("listed", [False, True], ids=["fixed", "live"])
def test_a_deleted_parents_ids_are_free_for_a_new_parent(p, listed):
    docs = p.table("docs", [{"id": "a", "text": "ala ma"}])
    words = p.table("words", fg.op(numbered)(docs.text))
    assert p.run(words).wait().status == "succeeded"
    docs.delete("a")
    docs.append([{"id": "b", "text": "kot"}])
    job = (p.run(docs, words) if listed else p.run(words)).wait()
    assert job.status == "succeeded", job._error
    assert [(r["_id"], r["_parent"]) for r in rows(p, "SELECT _id, _parent FROM words")] == [("docs:0", "b")]


def last_is_zero(n: int) -> Iterator[dict]:
    yield {"id": "0" if n == 1500 else str(n)}


def test_a_duplicate_id_across_commits_of_one_job_fails_it_with_a_reason(p):
    ns = p.table("ns", [{"id": str(n), "n": n} for n in range(1501)])
    job = p.run(p.table("out", fg.op(last_is_zero)(ns.n))).wait()
    assert job.status == "failed"
    [err] = rows(p, "SELECT op, error_type, message FROM fg.errors WHERE job = ?", [job.id])
    assert (err["op"], err["error_type"]) == ("last_is_zero", "DuplicateId")
    assert 'duplicate _id "ns:0" in out' in err["message"]


def test_star_is_id_plus_user_columns(p):
    p.table("t", [{"id": "a", "x": 1}])
    assert list(rows(p, "SELECT * FROM t")[0]) == ["_id", "id", "x"]
    r = rows(p, "SELECT _id, _pos, _job, _parent, _call, _cursor FROM t")[0]
    assert r["_pos"] == [0] and r["_parent"] is None


def sentences(text: str) -> Iterator[dict]:
    for i, s in enumerate(text.split(".")):
        if s.strip():
            yield {"id": f"s{i}", "text": s.strip()}


def test_one_to_many_ids_parents_and_order(p):
    docs = p.table("docs", [{"id": "a", "text": "One. Two."}, {"id": "b", "text": "Three."}])
    by_index = p.table("by_index", fg.op(sentences, key=None)(docs.text))
    j = p.run(by_index).wait()
    assert j.status == "succeeded", j._error
    got = rows(p, "SELECT _id, _parent, _pos, text FROM by_index ORDER BY _pos")
    assert got == [
        {"_id": "docs:a:0", "_parent": "a", "_pos": [1, 0, 0], "text": "One"},
        {"_id": "docs:a:1", "_parent": "a", "_pos": [1, 0, 1], "text": "Two"},
        {"_id": "docs:b:0", "_parent": "b", "_pos": [1, 1, 0], "text": "Three"},
    ]


def test_key_field_gives_the_id(p):
    docs = p.table("docs", [{"id": "a", "text": "One. Two."}])
    keyed = p.table("keyed", fg.op(sentences, name="keyed_sentences")(docs.text))
    p.run(keyed).wait()
    assert [r["_id"] for r in rows(p, "SELECT _id FROM keyed ORDER BY _pos")] == ["docs:s0", "docs:s1"]


def test_deleting_a_parent_removes_its_children(p):
    docs = p.table("docs", [{"id": "a", "text": "One. Two."}, {"id": "b", "text": "Three."}])
    out = p.table("out", fg.op(sentences, key=None)(docs.text))
    p.run(out).wait()
    docs.delete("a")
    p.run(out).wait()
    assert [r["_id"] for r in rows(p, "SELECT _id FROM out")] == ["docs:b:0"]


@dataclasses.dataclass
class Metric:
    step: int
    loss: float


@dataclasses.dataclass
class SubMetric(Metric):
    tag: str


@dataclasses.dataclass
class Note:
    text: str


def trainer(steps: int):
    for s in range(steps):
        yield Metric(s, 1.0 / (s + 1))
        if s % 2 == 0:
            yield Note(f"step {s}")
    yield SubMetric(9, 0.0, "sub")
    return {"steps": steps}


def test_source_yields_of_and_result(p):
    run = fg.op(trainer)(steps=4)
    metrics = p.table("metrics", run.of(Metric))
    j = p.run(run, metrics).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT step, loss FROM metrics ORDER BY _pos") == [
        {"step": s, "loss": 1.0 / (s + 1)} for s in range(4)
    ], "of(T) matches the exact type: the SubMetric is not in it"
    assert p.get(run.result) == {"steps": 4}
    raw = rows(p, f'SELECT type, step, tag FROM "{run.name}" ORDER BY _pos')
    assert {r["type"] for r in raw} == {f"{__name__}:{c}" for c in ("Metric", "Note", "SubMetric")}
    assert raw[-1] == {"type": f"{__name__}:SubMetric", "step": 9, "tag": "sub"}, "fields are columns"
    j2 = p.run(run, metrics).wait()
    assert j2.status == "succeeded"
    assert {r["op"]: r for r in j2.progress().to_pylist()}["trainer"]["done"] == 0


def make_file(path: str) -> pathlib.Path:
    out = pathlib.Path(path).with_suffix(".out")
    out.write_text(pathlib.Path(path).read_text().upper())
    return out


def read_file(f: pathlib.Path) -> str:
    return f.read_text()


def test_paths_are_blobs(p, tmp_path):
    src = tmp_path / "a.txt"
    src.write_text("hello")
    files = p.table("files", [{"id": "a", "path": str(src)}])
    files["made"] = fg.op(make_file)(files.path)
    files["text"] = fg.op(read_file)(files.made)
    j = p.run(files.made, files.text).wait()
    assert j.status == "succeeded", j._error
    r = rows(p, "SELECT made, text FROM files")[0]
    assert r["text"] == "HELLO"
    blob = p.get(r["made"])
    assert blob.read_text() == "HELLO"
    assert r["made"] in stored_blobs(p._runtime.store_uri)
    [path] = p.get(files.made)
    assert isinstance(path, pathlib.Path) and path.read_text() == "HELLO"


def make_dir(name: str) -> pathlib.Path:
    import tempfile

    out = pathlib.Path(tempfile.mkdtemp()) / name
    (out / "sub").mkdir(parents=True)
    (out / "config.json").write_text(f'{{"name": "{name}"}}')
    (out / "sub" / "weights.bin").write_bytes(b"\0\1" * 1000)
    return out


def list_dir(d: pathlib.Path) -> str:
    return ",".join(f"{q.relative_to(d)}:{q.stat().st_size}" for q in sorted(d.rglob("*")) if q.is_file())


_BLOB_CHILD = """
import json, pathlib, sys, threading, time
import fieldgraph as fg

def anon():
    for line in open("/proc/self/status"):
        if line.startswith("RssAnon:"):
            return int(line.split()[1]) << 10

kind, where, name, op, arg = sys.argv[1:]
p = fg.project(name, store=where) if kind == "store" else fg.project(name, cluster=where)
base, peak, done = anon(), [0], [False]

def sample():
    while not done[0]:
        peak[0] = max(peak[0], anon())
        time.sleep(0.002)

threading.Thread(target=sample, daemon=True).start()
if op == "put":
    p.table("ckpt", [{"id": "a", "f": pathlib.Path(arg)}])
    out = p.sql("SELECT f FROM ckpt").to_pylist()[0]["f"]
else:
    out = str(p.get(arg))
done[0] = True
print(json.dumps({"out": out, "grew": max(peak[0], anon()) - base}))
"""


@pytest.mark.parametrize("kind", ["store", "cluster"])
def test_a_blob_larger_than_memory_allows_goes_in_and_out_in_pieces(kind, tmp_path):
    # Requirement 2 (checkpoints): a blob much larger than a chunk is written, read and sent
    # piece by piece; no process holds it whole (anonymous memory grows far less than it).
    import shutil
    import subprocess
    import sys

    from conftest import Cluster

    size = 384 << 20
    src = tmp_path / "ckpt.bin"
    block = os.urandom(1 << 20)
    with open(src, "wb") as f:
        for _ in range(size >> 20):
            f.write(block)
    script = tmp_path / "child.py"
    script.write_text(_BLOB_CHILD)
    name = f"b{uuid.uuid4().hex[:8]}"
    cluster = Cluster(tmp_path / "c") if kind == "cluster" else None
    try:
        node = cluster.node("h1") if cluster else None
        where = cluster.address if cluster else str(tmp_path / "store")

        def anon(pid):
            for line in open(f"/proc/{pid}/status"):
                if line.startswith("RssAnon:"):
                    return int(line.split()[1]) << 10

        def child(op, arg, cache):
            env = {**os.environ, "XDG_CACHE_HOME": str(tmp_path / cache)}
            if cluster:
                env["FG_CA"] = cluster.ca
            proc = subprocess.Popen(
                [sys.executable, str(script), kind, where, name, op, arg],
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            node_base, node_peak = (anon(node.p.pid), 0) if node else (0, 0)
            while proc.poll() is None:
                if node:
                    node_peak = max(node_peak, anon(node.p.pid))
                time.sleep(0.002)
            out, err = proc.communicate()
            assert proc.returncode == 0, err
            got = json.loads(out.strip().splitlines()[-1])
            return got["out"], got["grew"], max(node_peak - node_base, 0)

        h, put_grew, put_node = child("put", str(src), "cache-put")
        path, get_grew, get_node = child("get", h, "cache-get")

        assert file_digest(path) == file_digest(src), "the blob round-trips byte for byte"
        limit = 128 << 20
        assert put_grew < limit, f"writing it grew the writer by {put_grew >> 20} MB"
        assert get_grew < limit, f"reading it grew the reader by {get_grew >> 20} MB"
        assert put_node < limit, f"the upload grew the node by {put_node >> 20} MB"
        assert get_node < limit, f"the download grew the node by {get_node >> 20} MB"
    finally:
        if cluster:
            cluster.close()
        shutil.rmtree(tmp_path, ignore_errors=True)


def file_digest(f: pathlib.Path) -> str:
    import hashlib

    d = hashlib.sha256()
    with open(f, "rb") as fh:
        while chunk := fh.read(1 << 20):
            d.update(chunk)
    return d.hexdigest()


def test_a_blob_of_several_chunks_round_trips_through_an_object_store(tmp_path, monkeypatch, s3_store):
    # Lance copies the cache file of a blob larger than a chunk into an S3 pack; fresh
    # caches read it back piece by piece, by itself (`p.get`) and in a batch's fetch.
    src = tmp_path / "ckpt.bin"
    src.write_bytes(os.urandom((3 << 23) + 5000))
    name = f"t{uuid.uuid4().hex[:8]}"
    store = f"s3://fgblobs/{name}"
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "put"))
    fg.project(name, store=store).table("ckpt", [{"id": "a", "f": src}])
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "get"))
    p = fg.project(name, store=store)
    [h] = [r["f"] for r in rows(p, "SELECT f FROM ckpt")]
    assert file_digest(p.get(h)) == file_digest(src)
    monkeypatch.setenv("XDG_CACHE_HOME", str(tmp_path / "op"))
    p = fg.project(name, store=store)
    t = p.table("ckpt")
    t["digest"] = fg.op(file_digest)(t.f)
    assert p.run(t.digest).wait().status == "succeeded"
    assert rows(p, "SELECT digest FROM ckpt") == [{"digest": file_digest(src)}]


def test_a_directory_path_is_one_blob(p):
    t = p.table("t", [{"id": "a", "label": "m1"}, {"id": "b", "label": "m1"}])
    t["model"] = fg.op(make_dir)(t.label)
    t["files"] = fg.op(list_dir)(t.model)
    j = p.run(t.model, t.files).wait()
    assert j.status == "succeeded", j._error
    got = rows(p, "SELECT model, files FROM t ORDER BY _pos")
    assert [r["files"] for r in got] == ["config.json:14,sub/weights.bin:2000"] * 2
    assert got[0]["model"] == got[1]["model"]
    [d, _] = p.get(t.model)
    assert d.is_dir() and (d / "config.json").read_text() == '{"name": "m1"}'


def test_dataclass_values_round_trip(p):
    pts = p.table("pts", [{"id": "a", "n": 3}])
    pts["m"] = fg.op(lambda n: Metric(n, n / 2), name="mk")(pts.n)
    pts["s"] = fg.op(lambda m: m.step + m.loss, name="use")(pts.m)
    j = p.run(pts.m, pts.s).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT m, s FROM pts") == [{"m": {"step": 3, "loss": 1.5}, "s": 4.5}]
    assert p.get(pts.m) == [Metric(3, 1.5)]


@dataclasses.dataclass
class Labeled:
    id: str
    label: str | None
    score: float | None
    meta: Metric | None


def labeled(n: int) -> Iterator[Labeled]:
    for i in range(n):
        yield Labeled(f"x{i}", None, None, None)


def test_fields_none_in_every_row_keep_their_declared_columns(p):
    t = p.table("labeled", fg.op(labeled)(n=2))
    j = p.run(t).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT _id, label, score, meta FROM labeled ORDER BY _pos") == [
        {"_id": "labeled:x0", "label": None, "score": None, "meta": None},
        {"_id": "labeled:x1", "label": None, "score": None, "meta": None},
    ]
    import lance
    import pyarrow as pa

    schema = lance.dataset(str(pathlib.Path(p._runtime.store_uri) / "tables" / "labeled.lance")).schema
    assert schema.field("label").type == pa.string()
    assert schema.field("score").type == pa.float64()
    assert schema.field("meta").type.get_field_index("loss") >= 0


def test_an_op_output_without_rows_has_its_declared_columns(p):
    t = p.table("none", fg.op(labeled, name="labeled_none")(n=0))
    j = p.run(t).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT _id, label, score FROM none") == []


class Color(enum.Enum):
    RED = "red"
    BLUE = 2


class Level(enum.IntEnum):
    LOW = 1


@dataclasses.dataclass
class Fetched:
    audio: pathlib.Path | None
    tries: int


@dataclasses.dataclass
class Download:
    url: str
    fetched: Fetched | None
    sizes: list[int]
    rate: int | float
    spectrum: "npt.NDArray[np.float16] | None"
    color: Color
    tags: set[str]
    took: datetime.timedelta | None
    ref: uuid.UUID | None
    pair: tuple[int, ...]
    counts: dict[int, float]


def downloads(rows: Iterable[dict]) -> Iterator[Download]:
    for r in rows:
        yield Download(r["text"], None, [], 0, None, Color.RED, set(), None, None, (), {})


def nothing(text: str) -> Iterator[dict]:
    yield from ()


def test_an_of_table_without_rows_has_the_columns_its_type_declares(p):
    docs = p.table("docs", [{"id": "a", "text": "x"}])
    empty = p.table("empty", fg.op(nothing)(docs.text))
    run = fg.op(downloads)(empty)
    p.table("downloads", run.of(Download))
    fetched = p.view("fetched", "SELECT _id, url FROM downloads d WHERE d.fetched.audio IS NOT NULL")
    j = p.run(empty, run, fetched).wait()
    assert j.status == "succeeded", j._error
    assert (
        rows(
            p,
            "SELECT url, fetched, sizes, rate, spectrum, color, tags, took, ref, pair, counts FROM downloads",
        )
        == []
    )
    assert rows(p, "SELECT url FROM fetched") == []


def _flat(f, path=""):
    """Every nested field of `f` with its type and metadata."""
    import pyarrow as pa

    out = [(path + f.name, str(f.type), dict(f.metadata or {}))]
    t = f.type
    if pa.types.is_struct(t):
        for i in range(t.num_fields):
            out += _flat(t.field(i), path + f.name + ".")
    elif pa.types.is_list(t):
        out += _flat(t.value_field, path + f.name + ".")
    return out


@dataclasses.dataclass
class Either:
    x: str | int


def test_annotations_declare_the_schema_of_a_first_row():
    import pyarrow as pa

    from fieldgraph.tables import codec

    row = Download(
        "u",
        Fetched(None, 1),
        [1],
        1,
        np.zeros(3, np.float16),
        Color.RED,
        {"a"},
        datetime.timedelta(1),
        uuid.UUID(int=1),
        (1, 2),
        {1: 0.5},
    )
    name, fields = codec.as_record(row)
    first = codec.encode_records([fields], lambda paths, hashes: ["h"] * len(paths), None, codec.record_hints(name)).schema
    declared = pa.ipc.read_schema(pa.py_buffer(bytes.fromhex(codec.declared_schema(Download))))
    assert declared.names == first.names
    for f in first:
        assert _flat(declared.field(f.name)) == _flat(f), f.name
    name, fields = codec.as_record(Either("a"))
    either = codec.encode_records([fields], lambda paths, hashes: ["h"] * len(paths), None, codec.record_hints(name)).schema
    assert either.field("x").type == pa.string(), "a union that only pickles leaves the type to the rows"


def test_a_table_without_columns_says_why(p):
    docs = p.table("docs", [{"id": "a", "text": "x"}])
    empty = p.table("empty", fg.op(nothing)(docs.text))
    assert p.run(empty).wait().status == "succeeded"
    why = "table empty has no columns: op nothing has no rows committed and declares no row type"
    with pytest.raises(Exception, match=why):
        rows(p, "SELECT w FROM empty")


def held_trainer(gate: str):
    wait_for(lambda: pathlib.Path(gate).exists(), 60, "the gate file")
    yield Metric(0, 1.0)


def test_a_declared_table_read_before_its_first_job_creates_it_says_so(p, tmp_path):
    gate = tmp_path / "gate"
    run = fg.op(held_trainer)(gate=str(gate))
    metrics = p.table("metrics", run.of(Metric))
    j = p.run(run, metrics)
    try:
        wait_for(lambda: j.status == "running", 30, "the job to start")
        with pytest.raises(subprocess.CalledProcessError) as e:
            fg_cli(p, "sql", "SELECT step FROM metrics")
        assert "op held_trainer declares its row type, but its first job has not created" in e.value.stderr
    finally:
        gate.touch()
        assert j.wait(60).status == "succeeded"


NATIVE = {
    "duration": datetime.timedelta(seconds=90, microseconds=5),
    "time": datetime.time(12, 30, 1, 7),
    "uuid": uuid.UUID(int=7),
    "decimal": decimal.Decimal("1.250"),
    "enum": Color.BLUE,
    "intenum": Level.LOW,
    "set": {3, 1, 2},
    "frozenset": frozenset({"b", "a"}),
    "tuple": (1, 2),
    "intkeys": {1: "a", 2: "b"},
    "emptydict": {},
    "nested": [{uuid.UUID(int=1): (Color.RED, Color.BLUE)}],
}

NATIVE_SQL = {
    "duration": ("SELECT v > INTERVAL '1 minute' AS x FROM t", True),
    "time": ("SELECT date_part('hour', v) AS x FROM t", 12),
    "uuid": ("SELECT v = '00000000-0000-0000-0000-000000000007' AS x FROM t", True),
    "decimal": ("SELECT CAST(v AS DOUBLE) AS x FROM t", 1.25),
    "enum": ("SELECT v AS x FROM t", "BLUE"),
    "intenum": ("SELECT v AS x FROM t", "LOW"),
    "set": ("SELECT array_length(v) AS x FROM t", 3),
    "frozenset": ("SELECT v[1] AS x FROM t", "a"),
    "tuple": ("SELECT v[2] AS x FROM t", 2),
    "intkeys": ("SELECT v[1]['key'] AS x FROM t", 1),
    "emptydict": ("SELECT array_length(v) AS x FROM t", 0),
    "nested": ("SELECT v[1][1]['value'][2] AS x FROM t", "BLUE"),
}


def native(kind: str):
    return NATIVE[kind]


@pytest.mark.parametrize("kind", list(NATIVE))
def test_common_types_are_stored_natively_and_come_back_as_they_were(p, kind):
    t = p.table("t", [{"id": "a", "kind": kind}])
    t["v"] = fg.op(native)(t.kind)
    j = p.run(t.v).wait()
    assert j.status == "succeeded", j._error
    [back] = p.get(t.v)
    want = NATIVE[kind]
    assert back == want and type(back) is type(want), back
    if kind == "nested":
        [(key, value)] = back[0].items()
        assert type(key) is uuid.UUID and type(value) is tuple and type(value[0]) is Color
    sql, x = NATIVE_SQL[kind]
    assert rows(p, sql) == [{"x": x}]
    import lance

    field = lance.dataset(str(pathlib.Path(p._runtime.store_uri) / "tables" / "t.lance")).schema.field("v")
    assert b"fg.pickle" not in (field.metadata or {}), field


class Shade(enum.Enum):
    RED = "red"


@pytest.mark.parametrize(
    "first, then",
    [(uuid.UUID(int=1), "abc"), ("abc", uuid.UUID(int=1)), (Color.RED, Shade.RED), ((1, 2), [3])],
    ids=["uuid-str", "str-uuid", "two-enums", "tuple-list"],
)
def test_values_of_another_kind_than_the_column_holds_fail_the_commit(p, first, then):
    t = p.table("t", [{"id": "a", "v": first}])
    with pytest.raises(Exception, match="column v holds .* values but the table stores .* values"):
        t.append([{"id": "b", "v": then}])
    assert p.get(t.v) == [first]


def test_unknown_objects_and_mixed_columns_still_pickle():
    from fieldgraph.tables import codec

    for values in ([1j], [range(3)], [1, "a"], [[1], (1,)], [Color.RED, Level.LOW]):
        f, a = codec.encode("v", values, lambda paths, hashes: ["h"] * len(paths))
        assert f.metadata and codec.PICKLE in f.metadata, (values, f)
        assert codec.decode(a, f, lambda h: h) == values


def test_reading_contract(p):
    import lance

    t = p.table("t", [{"id": "a", "x": 1}])
    t["y"] = fg.op(lambda x: x + 1, name="inc")(t.x)
    j = p.run(t.y).wait()
    store = pathlib.Path(p._runtime.store_uri)
    assert (store / "_fieldgraph.json").exists()
    ds = lance.dataset(str(store / "tables" / "t.lance"), version=j.id)
    tbl = ds.to_table()
    assert tbl.column("y").to_pylist() == [2]
    assert {"_id", "_pos", "_job", "_parent", "_call", "_cursor"} <= set(tbl.column_names)
    # Signed integers only: readers without unsigned types (Spark) load the table.
    import pyarrow as pa

    assert tbl.schema.field("_pos").type == pa.list_(pa.int64())
    cursor = tbl.schema.field("_cursor").type.value_type
    assert [cursor.field(n).type for n in ("version", "pass", "offset")] == [pa.int64()] * 3
    contract = json.loads((store / "_fieldgraph.json").read_text())
    assert contract["contract"] == 4
    assert contract["lance_format"] == ds.data_storage_version == "2.2"
    described = contract["system_columns"]
    assert described["_pos"] == "list<int64>"
    assert described["_cursor"] == (
        "list<struct<param: utf8, table: utf8, version: int64, pass: int64, offset: int64>>"
    )
    t.append([{"id": "b", "x": 5}])
    assert lance.dataset(str(store / "tables" / "t.lance"), version=j.id).count_rows() == 1


def describe(n: int) -> dict:
    return {"n": n} if n < 2 else {"n": n, "half": n / 2}


def store_id(root) -> str:
    return json.loads((pathlib.Path(root) / "_fieldgraph.json").read_text())["store_id"]


def test_a_table_in_another_store_keeps_its_rows_cache_and_files_there(p, tmp_path):
    local = tmp_path / "local"
    src = tmp_path / "a.txt"
    src.write_text("hello")
    files = p.table("files", [{"id": "a", "path": str(src)}], store=str(local))
    files["made"] = fg.op(make_file)(files.path)
    p.table("tags", [{"id": "a", "tag": "greeting"}])
    j = p.run(files.made).wait()
    assert j.status == "succeeded", j._error
    home = pathlib.Path(p._runtime.store_uri)
    assert store_id(local) != store_id(home)
    assert (local / "tables" / "files.lance").is_dir() and (local / "cache" / "make_file.lance").is_dir()
    assert (
        not (home / "tables" / "files.lance").exists() and not (home / "cache" / "make_file.lance").exists()
    )
    assert (home / "tables" / "tags.lance").is_dir()
    [r] = rows(p, "SELECT f.made, t.tag FROM files f JOIN tags t ON f._id = t._id")
    assert r["tag"] == "greeting"
    assert r["made"] in stored_blobs(local) and r["made"] not in stored_blobs(home)
    assert p.get(r["made"]).read_text() == "HELLO"
    again = p.run(files.made).wait()
    assert again.status == "succeeded" and progress(again)["make_file"]["done"] == 0


def lines(path: str) -> Iterator[dict]:
    for i, line in enumerate(pathlib.Path(path).read_text().splitlines()):
        yield {"id": f"{i}", "line": line}


def test_moving_a_table_to_another_store_keeps_its_results_versions_and_cache(p, tmp_path):
    src = tmp_path / "a.txt"
    src.write_text("one\ntwo")
    docs = p.table("docs", [{"id": "a", "path": str(src)}])
    split = fg.op(lines)
    words = p.table("words", split(docs.path))
    first = p.run(words).wait()
    assert first.status == "succeeded", first._error
    before = rows(p, "SELECT _id, line FROM words ORDER BY _pos")
    local = tmp_path / "local"
    for store in (str(local), None):
        docs = p.table("docs", [{"id": "a", "path": str(src)}], store=store)
        words = p.table("words", split(docs.path), store=store)
        j = p.run(words).wait()
        assert j.status == "succeeded", j._error
        assert progress(j)["lines"]["done"] == 0, "the cache moved with the table"
        assert rows(p, "SELECT _id, line FROM words ORDER BY _pos") == before
        at = rows(p, f"SELECT _id, line FROM words FOR VERSION AS OF '{first.id}' ORDER BY _pos")
        assert at == before
    assert (local / "tables" / "words.lance").is_dir(), "the old copy stays until fg gc"


def test_gc_removes_what_a_move_left_in_the_old_store(p, tmp_path):
    local = tmp_path / "local"
    src = tmp_path / "a.txt"
    src.write_text("hello")
    for store in (str(local), None):
        files = p.table("files", [{"id": "a", "path": str(src)}], store=store)
        files["made"] = fg.op(make_file)(files.path)
        j = p.run(files.made).wait()
        assert j.status == "succeeded", j._error
    [r] = rows(p, "SELECT made FROM files")
    assert r["made"] in stored_blobs(local)
    out = fg_cli(p, "gc", FG_RETENTION="0").stdout
    assert "2 moved copies" in out, out
    assert (
        not (local / "tables" / "files.lance").exists() and not (local / "cache" / "make_file.lance").exists()
    )
    assert stored_blobs(local) == set()
    assert rows(p, "SELECT made FROM files") == [r]
    assert p.get(r["made"]).read_text() == "HELLO"


@pytest.mark.in_process("reopens the store as a second test-mode project")
def test_a_table_keeps_its_disk_cache_setting_when_reopened(p, tmp_path):
    store = p._runtime.store_uri.removeprefix("file://")
    t = p.table("clips", [{"id": "a"}], disk_cache=True)
    t.append([{"id": "b"}])
    again = fg.project(p.name, store=store)
    assert again.table("clips")._disk_cache is True, "set before, kept"
    assert again.table("clips", disk_cache=False)._disk_cache is False
    assert fg.project(p.name, store=store).table("clips")._disk_cache is False
    # A definition sets it.
    p.table("rows", [{"id": "a"}], disk_cache=True)
    p.table("rows", [{"id": "a"}])
    assert fg.project(p.name, store=store).table("rows")._disk_cache is False


def test_a_store_that_cannot_hold_a_table_fails_at_definition(p, tmp_path):
    with pytest.raises(ValueError, match="store=False"):
        p.table("t", [{"id": "a"}], store=False)
    a = tmp_path / "a"
    docs = p.table("docs", [{"id": "a", "path": "x"}])
    docs["made"] = fg.op(make_file)(docs.path)
    made = p.table("made", fg.op(make_file)(docs.path), store=str(a))
    with pytest.raises(ValueError, match="several stores"):
        p.run(docs.made, made)
    locked = tmp_path / "locked"
    locked.mkdir()
    locked.chmod(0o500)
    with pytest.raises(ValueError, match="cannot create it"):
        p.table("t", [{"id": "a"}], store=str(locked / "sub"))
    with pytest.raises(ValueError, match="no write permission"):
        p.table("t", [{"id": "a"}], store=str(locked))
    locked.chmod(0o700)


def test_a_view_and_an_op_output_keep_their_rows_in_the_store_their_names_give(p, tmp_path):
    views, ops = tmp_path / "views", tmp_path / "ops"
    src = tmp_path / "a.txt"
    src.write_text("one\ntwo")
    docs = p.table("docs", [{"id": "a", "path": str(src)}])
    words = p.table("words", fg.op(lines)(docs.path), store=str(ops))
    big = p.view("big", "SELECT _id, line FROM words WHERE line <> 'one'", store=str(views))
    j = p.run(words, big).wait()
    assert j.status == "succeeded", j._error
    assert (ops / "tables" / "words.lance").is_dir() and (ops / "cache" / "lines.lance").is_dir()
    assert (views / "tables" / "big.lance").is_dir()
    home = pathlib.Path(p._runtime.store_uri)
    assert not (home / "tables" / "words.lance").exists() and not (home / "tables" / "big.lance").exists()
    assert rows(p, "SELECT line FROM big") == [{"line": "two"}]


def test_a_store_root_holds_the_tables_of_one_project(p, tmp_path, request, monkeypatch):
    shared = tmp_path / "shared"
    p.table("a", [{"id": "a"}], store=str(shared))
    if request.node.callspec.params["p"] == "lc":
        other = request.getfixturevalue("shared_cluster").project(monkeypatch)
    else:
        other = fg.project("other", store=str(tmp_path / "other"))
    with pytest.raises(ValueError, match=f'holds the tables of project "(local\\.)?{p.name}"'):
        other.table("a", [{"id": "b"}], store=str(shared))
    with pytest.raises(ValueError, match="a project as its own store"):
        other.table("b", [{"id": "b"}], store=p._runtime.store_uri)
    assert rows(p, "SELECT _id FROM a") == [{"_id": "a"}]


def gated(x: int, gate: str) -> int:
    deadline = time.monotonic() + 60
    while not os.path.exists(gate) and time.monotonic() < deadline:
        time.sleep(0.01)
    return x + 1


def test_a_store_lost_while_a_job_runs_fails_the_job_with_the_reason(p, tmp_path):
    local = tmp_path / "local"
    gate = tmp_path / "gate"
    t = p.table("t", [{"id": "a", "x": 1}], store=str(local))
    t["y"] = fg.op(gated)(t.x, str(gate))
    j = p.run(t.y)
    wait_for(lambda: progress(j).get("gated", {}).get("rows_in"), 60, "the op to start")
    local.rename(tmp_path / "unmounted")
    gate.touch()
    j.wait(60)
    assert j.status == "failed"
    assert str(local) in j._error, j._error
    errors = rows(p, "SELECT message FROM fg.errors WHERE job = ?", [j.id])
    assert any(str(local) in e["message"] for e in errors), errors
    assert not local.exists(), "nothing recreated the store in its place"


def beyond_int64(x: int) -> int:
    return 2**64 if x == 5000 else x


def int_after_float(x: int) -> float:
    return 0.5 if x == 0 else 2**53 + 1


def test_ints_that_do_not_fit_their_column_are_clear_errors(p):
    with pytest.raises(Exception, match="int64"):
        p.table("big", [{"id": "a", "x": 2**64}])
    with pytest.raises(Exception, match="2\\*\\*53"):
        p.table("mixed", [{"id": "a", "x": 0.5}, {"id": "b", "x": 2**53 + 1}])
    t = p.table("t", [{"id": str(i), "x": i} for i in range(10_000)])
    t["b"] = fg.op(beyond_int64)(t.x)
    j = p.run(t.b).wait()
    assert j.status == "partial", j._error
    errors = rows(p, "SELECT _id, message FROM fg.errors WHERE op = 'beyond_int64' AND job = ?", [j.id])
    assert errors and all(e["_id"] == "5000" and "op 'beyond_int64'" in e["message"] for e in errors), errors
    assert "int64" in errors[0]["message"], errors
    assert rows(p, "SELECT count(b) AS n FROM t") == [{"n": 9_999}]
    t["m"] = fg.op(int_after_float)(t.x)
    j = p.run(t.m).wait()
    errors = [e["message"] for e in rows(p, "SELECT message FROM fg.errors WHERE job = ?", [j.id])]
    assert any("2**53" in m for m in [j._error or "", *errors]), (j._error, errors)
    assert rows(p, "SELECT count(*) AS n FROM t WHERE m = 9007199254740992") == [{"n": 0}], "never rounded"


def test_value_types_unify_across_commits(p):
    t = p.table("nums", [{"id": "a", "n": 0}, {"id": "b", "n": 1}])
    t["d"] = fg.op(describe)(t.n)
    assert p.run(t.d).wait().status == "succeeded"
    t.append([{"id": "c", "n": 2}, {"id": "d", "n": 3}])
    j = p.run(t.d).wait()
    assert j.status == "succeeded", j._error
    got = rows(p, "SELECT _id, d FROM nums ORDER BY _pos")
    assert [r["d"] for r in got] == [
        {"n": 0, "half": None},
        {"n": 1, "half": None},
        {"n": 2, "half": 1.0},
        {"n": 3, "half": 1.5},
    ]


def test_none_columns_and_datetimes_of_editable_tables(p):
    import datetime

    at = datetime.datetime(2026, 1, 2, 3, 4, 5)
    utc = datetime.datetime(2026, 1, 2, 3, 4, 5, tzinfo=datetime.timezone(datetime.timedelta(hours=2)))
    t = p.table("clips", [{"id": "a", "segment": None, "at": at, "utc": utc, "day": at.date()}])
    view = p.view("segments", "SELECT _id, segment FROM clips WHERE day = DATE '2026-01-02'")
    assert p.run(view).wait().status == "succeeded"
    assert rows(p, "SELECT segment FROM segments") == [{"segment": None}]
    got = rows(p, "SELECT at, utc, day, at < TIMESTAMP '2026-02-01 00:00:00' AS early FROM clips")[0]
    assert (got["at"], got["day"], got["early"]) == (at, at.date(), True)
    assert got["utc"] == utc and got["utc"].utcoffset() == datetime.timedelta(0)
    t.append([{"id": "b", "segment": 3, "at": at, "utc": utc, "day": at.date()}])
    assert rows(p, "SELECT segment FROM clips ORDER BY _pos") == [{"segment": None}, {"segment": 3}]


def kind_of(f, m, s, gaps, first) -> str:
    return f"{type(f).__name__} {type(m).__name__} {type(s).__name__} {gaps} {first}"


def test_values_after_none_keep_what_they_are(p, tmp_path):
    clip = tmp_path / "clip.wav"
    clip.write_bytes(b"wav")
    t = p.table("later", [{"id": "a", "f": None, "m": None, "s": None, "gaps": [], "t1": None}])
    t.append(
        [
            {
                "id": "b",
                "f": clip,
                "m": Metric(1, 0.5),
                "s": {3, 4},
                "gaps": [{"x": 1, "gap": 0.5}],
                "t1": {"x": 2, "extra": None},
            }
        ]
    )
    t["k"] = fg.op(kind_of)(t.f, t.m, t.s, t.gaps, t.t1)
    job = p.run(t.k).wait()
    assert job.status == "succeeded", job._error
    got = rows(p, "SELECT k FROM later ORDER BY _pos")
    # A dict key None in every row so far is left out.
    assert got[1] == {"k": "PosixPath Metric set [{'x': 1, 'gap': 0.5}] {'x': 2}"}


def growing(steps: int):
    for s in range(steps):
        yield {"step": s} if s % 2 == 0 else {"step": s, "lr": 0.1 * s}


def test_yielded_dicts_with_varying_keys(p):
    run = fg.op(growing)(steps=4)
    t = p.table("steps", run.of(dict))
    j = p.run(run, t).wait()
    assert j.status == "succeeded", j._error
    got = rows(p, "SELECT step, lr FROM steps ORDER BY _pos")
    assert [r["step"] for r in got] == [0, 1, 2, 3]
    assert [r["lr"] is None for r in got] == [True, False, True, False]


def fragments(path):
    import lance

    ds = lance.dataset(path)
    return {f.fragment_id: (f.physical_rows, {d.path for d in f.metadata.files}) for f in ds.get_fragments()}


def dataset_bytes(path) -> int:
    return sum(f.stat().st_size for f in pathlib.Path(path).rglob("*") if f.is_file())


def ticks(rows: Iterable[dict], n: int) -> Iterator[dict]:
    for _ in rows:
        pass
    for i in range(n):
        time.sleep(0.02)
        yield {"id": f"s{i}", "step": i}


def test_a_job_committing_often_keeps_its_table_compacted(tmp_path, monkeypatch):
    """A job's rows commit as they come, each commit a fragment and a manifest listing them
    all: every 64 commits compact the table, so manifests stay small however long it runs."""
    import lance

    monkeypatch.setenv("FG_COMMIT_INTERVAL_MS", "10")
    p = fg.project(f"t{uuid.uuid4().hex[:8]}", store=str(tmp_path / "store"))
    seed = p.table("seed", [{"id": "0", "x": 0}])
    m = p.table("metrics", fg.op(ticks)(seed, n=300))
    assert p.run(m).wait(120).status == "succeeded"
    path = str(tmp_path / "store" / "tables" / "metrics.lance")
    files = [int(v["metadata"]["total_data_files"]) for v in lance.dataset(path).versions()]
    commits = sum(b > a for a, b in zip(files, files[1:], strict=False))
    assert commits > 128, f"{commits} commits of rows"
    wait_for(lambda: len(lance.dataset(path).get_fragments()) < 64, what="compaction")
    assert [r["step"] for r in rows(p, "SELECT step FROM metrics ORDER BY _pos")] == list(range(300))


def test_appends_to_an_editable_table_keep_it_compacted(p):
    t = p.table("log", [{"id": "a0", "x": 0}])
    for i in range(1, 70):
        t.append([{"id": f"a{i}", "x": i}])
    path = pathlib.Path(p._runtime.store_uri) / "tables" / "log.lance"
    wait_for(lambda: len(fragments(path)) < 64, what="compaction")
    assert [r["x"] for r in rows(p, "SELECT x FROM log ORDER BY _pos")] == list(range(70))


def double(x: int) -> int:
    return 2 * x


def triple(x: int) -> int:
    return 3 * x


def test_the_first_append_to_a_large_table_stores_only_its_rows(p):
    path = pathlib.Path(p._runtime.store_uri) / "tables" / "big.lance"
    t = p.table("big", [{"id": f"r{i}", "x": i} for i in range(60_000)])
    before = dataset_bytes(path)
    t.append([{"id": f"a{i}", "x": i} for i in range(1_000)])
    grown = dataset_bytes(path) - before
    assert grown < 0.02 * before + 64 * 1024, (grown, before)


def test_storage_layout_and_version_cost(p, tmp_path):
    """Design section 8: computed columns are data files in their rows' fragments; an
    append stores only the new rows; an edit or a recomputed column rewrites only what it
    touches."""
    path = pathlib.Path(p._runtime.store_uri) / "tables" / "nums.lance"
    t = p.table("nums", [{"id": str(i), "x": i} for i in range(20_000)])
    for k in range(3):
        t.append([{"id": f"a{k}:{i}", "x": i} for i in range(1_000)])
    base = fragments(path)
    assert len(base) == 4

    t["y"] = fg.op(double)(t.x)
    assert p.run(t.y).wait().status == "succeeded"
    with_y = fragments(path)
    assert set(with_y) == set(base), "rows stay in their fragments"
    for fid, (n, files) in with_y.items():
        assert n == base[fid][0]
        assert len(files - base[fid][1]) == 1, "the column is one data file per fragment"

    # Appending 1 000 rows stores about their size, not a copy of the table.
    before = dataset_bytes(path)
    t.append([{"id": f"b:{i}", "x": i} for i in range(1_000)])
    grown = dataset_bytes(path) - before
    assert grown < 0.02 * before + 64 * 1024, (grown, before)

    # Editing one row touches only its fragment.
    before = fragments(path)
    t.update("a1:5", x=-5)
    after = fragments(path)
    changed = [f for f in after if f in before and after[f] != before[f]]
    assert len(changed) <= 1 and set(before) <= set(after), (changed, before.keys(), after.keys())

    # A new recipe for the column: one new copy of it, in each fragment.
    t["y"] = fg.op(triple)(t.x)
    before = fragments(path)
    assert p.run(t.y).wait().status == "succeeded"
    after = fragments(path)
    assert set(after) == set(before)
    for fid in before:
        assert len(after[fid][1] - before[fid][1]) == 1
    assert rows(p, "SELECT y FROM nums WHERE _id = 'a1:5'") == [{"y": -15}]


@dataclasses.dataclass
class Tagged:
    id: str
    extra: dict[str, str] = dataclasses.field(default_factory=dict)


def tagged(n: int) -> Iterator[Tagged]:
    yield Tagged("a", {"x": "1"})
    yield Tagged("b", {"y": "2", "z": "3"})
    yield Tagged("c")


def test_dict_fields_are_maps_whatever_their_keys(p):
    t = p.table("tagged", fg.op(tagged)(n=3))
    t["n"] = fg.op(lambda extra: len(extra), name="count_keys")(t.extra)
    j = p.run(t, t.n).wait()
    assert j.status == "succeeded", j._error
    assert [r["n"] for r in rows(p, "SELECT n FROM tagged ORDER BY _pos")] == [1, 2, 0]
    assert p.get(t.extra) == [{"x": "1"}, {"y": "2", "z": "3"}, {}]


@dataclasses.dataclass
class Clip:
    data: pathlib.Path
    frames: int


@dataclasses.dataclass
class Rec:
    id: str
    clip: Clip
    note: str


def clips(n: int, root: str) -> Iterator[dict]:
    for i in range(n):
        f = pathlib.Path(root) / f"c{i}.bin"
        f.write_text("x" * 64 + str(i))
        yield {"id": f"r{i}", "clip": Clip(f, 100 + i), "label": "y" * 40}


def to_rec(row: dict) -> Rec:
    return Rec(row["id"], row["clip"], row["label"])


def test_rerun_reads_nested_dataclass_columns_back(p, tmp_path):
    raw = p.table("raw", fg.op(clips)(n=3, root=str(tmp_path)))
    raw["rec"] = fg.op(to_rec)(raw)
    j = p.run(raw, raw.rec).wait()
    assert j.status == "succeeded", j._error
    j = p.run(raw, raw.rec).wait()  # replays the source call: a filtered scan of its rows
    assert j.status == "succeeded", j._error
    got = rows(p, "SELECT rec.clip.frames AS frames FROM raw WHERE label <> '' ORDER BY _pos")
    assert [r["frames"] for r in got] == [100, 101, 102]
    assert [r.clip.frames for r in p.get(raw.rec)] == [100, 101, 102]


@dataclasses.dataclass
class Pt:
    x: int
    y: float
    tag: str | None = None


@dataclasses.dataclass
class Holder:
    pt: Pt
    n: int


UNIFORM_COLUMNS = {
    "ints": [1, 2, None, 3],
    "big ints": [1, 2**70],
    "bools": [True, None, False],
    "bools and ints": [True, 2],
    "floats": [0.5, None, 1.5],
    "ints and floats": [1, 2.5],
    "strs": ["a", None, ""],
    "all None": [None, None],
    "points": [Pt(1, 0.5), None, Pt(2, 1.5, "t")],
    "points, a field None in every row": [Pt(1, 0.5), Pt(2, 1.5)],
    "points, a field of two types": [Pt(1, 0.5), Pt(2, 3)],  # type: ignore[arg-type]
    "nested dataclasses": [Holder(Pt(1, 0.5), 2)],
    "dicts": [{"a": 1}, {"b": "x"}],
    "dicts with the same keys": [{"a": 1, "b": "x"}, {"a": 2, "b": None}],
    "dicts with keys in another order": [{"a": 1, "b": 2}, {"b": 3, "a": 4}],
    "lists": [[1, 2], [3]],
}


@pytest.mark.parametrize("name", UNIFORM_COLUMNS)
def test_uniform_columns_encode_like_the_general_path(name):
    """The fast path of `codec.encode` gives the same field and the same Arrow bytes as the
    general path, so cell keys computed from either are equal."""
    from fieldgraph.tables import codec

    values = UNIFORM_COLUMNS[name]
    for hint in (codec._NULL, codec._hint(type(next((v for v in values if v is not None), None)))):
        try:
            field, general = codec._encode_general("c", values, {}, hint)
        except Exception as e:  # noqa: BLE001 - the fast path must fail the same way
            with pytest.raises(type(e)):
                codec.encode("c", values, lambda paths, hashes: ["h"] * len(paths), hint)
            continue
        fast_field, fast = codec.encode("c", values, lambda paths, hashes: ["h"] * len(paths), hint)
        assert fast_field == field and fast_field.metadata == field.metadata
        assert _ipc(fast_field, fast) == _ipc(field, general)


def _ipc(field, arr):
    import pyarrow as pa

    sink = pa.BufferOutputStream()
    batch = pa.RecordBatch.from_arrays([arr], schema=pa.schema([field]))
    with pa.ipc.new_stream(sink, batch.schema) as w:
        w.write_batch(batch)
    return sink.getvalue().to_pybytes()


@pytest.mark.in_process("switches the worker's encoding path in this process")
def test_cell_keys_do_not_depend_on_the_encoding_path(p, tmp_path, monkeypatch):
    from fieldgraph.tables import codec

    def run(store):
        return cell_keys(fg.project("keys", store=str(store)), store / "tables")

    fast = run(tmp_path / "fast")
    monkeypatch.setattr(codec, "_encode_uniform", lambda *a: None)
    general = run(tmp_path / "general")
    assert fast and fast == general


def cell_keys(q, tables: pathlib.Path):
    import lance

    t = q.table("t", [{"id": str(i), "n": i} for i in range(50)])
    t["pt"] = fg.op(lambda n: Pt(n, n / 2, None if n % 2 else "even"), name="mkpt")(t.n)
    t["s"] = fg.op(lambda pt: pt.x + pt.y, name="sumpt")(t.pt)
    assert q.run(t.pt, t.s).wait().status == "succeeded"
    data = lance.dataset(str(tables / "t.lance")).to_table().sort_by("_id")
    return {c: data[c].to_pylist() for c in data.column_names if c.startswith("__fg_key")}


def test_cell_keys_are_the_same_in_test_mode_and_on_a_cluster(shared_cluster, tmp_path, monkeypatch):
    local = cell_keys(fg.project("keys", store=str(tmp_path / "store")), tmp_path / "store" / "tables")
    q = shared_cluster.project(monkeypatch)
    remote = cell_keys(q, pathlib.Path(shared_cluster.store) / "local" / q.name / "tables")
    assert local and local == remote


def test_a_worker_reuses_the_hash_of_a_blob_file_it_was_handed_only_while_unchanged(tmp_path):
    from fieldgraph.workers.worker import _BlobPaths

    f = tmp_path / "blob"
    f.write_bytes(b"one")
    fetched, stored = [], []
    blobs = _BlobPaths()

    def fetch(h):
        fetched.append(h)
        return str(f)

    def put(p):
        stored.append(p)
        return "new-hash"

    assert blobs.path("h1", fetch) == str(f) and blobs.path("h1", fetch) == str(f)
    assert fetched == ["h1"]
    assert blobs.hash(str(f), put) == "h1" and stored == []
    f.write_bytes(b"changed in place")
    assert blobs.hash(str(f), put) == "new-hash" and stored == [str(f)]
    assert blobs.path("h1", fetch) == str(f) and fetched == ["h1", "h1"]


def index_names(p, table: str) -> set[str]:
    import lance

    ds = lance.dataset(str(pathlib.Path(p._runtime.store_uri) / "tables" / f"{table}.lance"))
    return {i.name for i in ds.describe_indices()}


def metrics(run: dict) -> Iterator[dict]:
    for step in range(run["steps"]):
        yield {"step": step, "value": step / 10, "key": f"k{step * 7919 % 100_003}", "tags": [step]}


def test_every_scalar_column_gets_a_zone_map(p):
    runs = p.table("runs", [{"id": "a", "steps": 70_000}])
    out = p.table("metrics", fg.op(metrics)(runs))
    j = p.run(out).wait()
    assert j.status == "succeeded", j._error
    assert index_names(p, "metrics") >= {
        "__fg_id_idx",
        "__fg_zone__job",
        "__fg_zone__parent",
        "__fg_zone_step",
        "__fg_zone_value",
        "__fg_zone_key",
    }
    assert not {"__fg_zone__id", "__fg_zone__pos", "__fg_zone_tags"} & index_names(p, "metrics")
    assert rows(p, "SELECT count(*) AS n FROM metrics WHERE step BETWEEN 100 AND 199")[0]["n"] == 100


def test_index_builds_a_btree_and_bad_columns_fail_before_work(p):
    t = p.table("t", [{"id": str(i), "key": f"k{i}", "tags": [i]} for i in range(10)], index=["key"])
    assert "__fg_btree_key" in index_names(p, "t")
    assert "__fg_zone_key" not in index_names(p, "t")
    with pytest.raises(TypeError):
        p.table("t", [{"id": "0"}], index="key")
    with pytest.raises(ValueError, match="twice"):
        p.table("t2", None, index=["key", "key"])
    with pytest.raises(ValueError, match="tags"):
        p.table("t", [{"id": str(i), "key": f"k{i}", "tags": [i]} for i in range(10)], index=["tags"])
    with pytest.raises(ValueError, match="store=False"):
        p.view("v", "SELECT _id, key FROM t", store=False, index=["key"])

    t = p.table("t", [{"id": str(i), "key": f"k{i}", "tags": [i]} for i in range(10)], index=["nope"])
    t["n"] = fg.op(key_len)(t.key)
    jobs = len(rows(p, "SELECT id FROM fg.jobs"))
    with pytest.raises(ValueError, match="nope"):
        p.run(t.n)
    assert len(rows(p, "SELECT id FROM fg.jobs")) == jobs, "no job started"


def key_len(key: str) -> int:
    return len(key)


def test_changing_index_keeps_the_cache_and_the_results(p):
    data = [{"id": str(i), "key": f"k{i % 37}", "x": i} for i in range(200)]
    t = p.table("t", data)
    t["n"] = fg.op(key_len)(t.key)
    assert p.run(t.n).wait().status == "succeeded"
    queries = [
        "SELECT _id, n FROM t WHERE key = 'k5' ORDER BY _id",
        "SELECT _id FROM t WHERE x BETWEEN 50 AND 60 ORDER BY _id",
        "SELECT count(*) AS c FROM t WHERE key IN ('k1', 'k2') AND n = 2",
    ]
    before = [rows(p, q) for q in queries]
    for index in (["key"], ["key", "x"], []):
        t = p.table("t", data, index=index)
        t["n"] = fg.op(key_len)(t.key)
        j = p.run(t.n).wait()
        assert j.status == "succeeded", j._error
        assert progress(j)["key_len"]["done"] == 0, index
        assert {n for n in index_names(p, "t") if n.startswith("__fg_btree_")} == {
            f"__fg_btree_{c}" for c in index
        }
        assert [rows(p, q) for q in queries] == before, index


def test_gc_removes_replaced_index_files(p):
    import lance

    t = p.table("t", None)
    for i in range(3):
        t.append([{"id": f"r{i}_{j}", "x": j} for j in range(70_000)])
    path = pathlib.Path(p._runtime.store_uri) / "tables" / "t.lance"

    def files() -> set[str]:
        return {d.name for d in (path / "_indices").iterdir()}

    def live() -> set[str]:
        return {s.uuid for i in lance.dataset(str(path)).describe_indices() for s in i.segments}

    assert files() > live(), "folds replaced segments"
    fg_cli(p, "gc", FG_RETENTION="0")
    assert files() == live()
    assert rows(p, "SELECT count(*) AS n FROM t WHERE x = 5")[0]["n"] == 3


def test_a_commit_reads_no_more_of_a_table_the_more_commits_it_holds(tmp_path, monkeypatch, s3_store):
    proxy = StoreProxy(os.environ["AWS_ENDPOINT_URL"])
    monkeypatch.setenv("AWS_ENDPOINT_URL", proxy.url)
    name = f"t{uuid.uuid4().hex[:8]}"
    p = fg.project(name, store=f"s3://fgblobs/{name}")
    t = p.table("t", [{"id": "r0", "x": 0}])
    reads = []
    for k in range(1, 41):
        since = len(proxy.requests)
        t.append([{"id": f"r{k}", "x": k}])
        reads.append(proxy.count("GET", r"/tables/t\.lance/data/", since))
    assert max(reads[20:]) <= max(reads[:10]), reads
    proxy.close()


def another_script(p):
    """Another `Project` of the same project, as a new script opens it."""
    if p._cluster is not None:
        return fg.project(p.name, cluster=p._cluster)
    return fg.project(p.name, store=p._runtime.store_uri)


def pieces(audio: str) -> Iterator[dict]:
    for k, part in enumerate(audio.split()):
        yield {"id": str(k), "audio": part}


def pieces_upper(audio: str) -> Iterator[dict]:
    for k, part in enumerate(audio.split()):
        yield {"id": str(k), "audio": part.upper()}


def length(audio: str) -> int:
    return len(audio)


def test_a_table_takes_rows_from_every_table_its_writers_read(p):
    yt = p.table("yt", [{"id": "a", "audio": "x yy"}])
    lj = p.table("lj", [{"id": "a", "audio": "zzz"}])
    clips = p.table("clips", fg.op(pieces)(yt.audio))
    clips["n"] = fg.op(length)(clips.audio)
    assert p.run(clips).wait().status == "succeeded"
    p.table("clips", fg.op(pieces)(lj.audio))
    job = p.run(clips).wait()
    assert job.status == "succeeded"
    assert rows(p, "SELECT _id, _source, audio, n FROM clips ORDER BY _id") == [
        {"_id": "lj:0", "_source": "lj", "audio": "zzz", "n": 3},
        {"_id": "yt:0", "_source": "yt", "audio": "x", "n": 1},
        {"_id": "yt:1", "_source": "yt", "audio": "yy", "n": 2},
    ]
    assert progress(job)["length"]["done"] == 1, "only the new writer's rows compute"
    assert rows(p, "SELECT count(*) AS n FROM clips WHERE _source = 'yt'") == [{"n": 2}]


def test_writers_added_by_two_scripts_keep_each_other(p):
    yt = p.table("yt", [{"id": "a", "audio": "x"}])
    lj = p.table("lj", [{"id": "a", "audio": "y"}])
    clips = p.table("clips", fg.op(pieces)(yt.audio))
    assert p.run(clips).wait().status == "succeeded"
    q = another_script(p)
    q.table("clips", fg.op(pieces)(q.table("lj").audio))
    assert q.run(q.table("clips")).wait().status == "succeeded"
    again = p.table("clips", fg.op(pieces)(yt.audio))
    job = p.run(again).wait()
    assert job.status == "succeeded"
    assert sorted(r["_id"] for r in rows(p, "SELECT _id FROM clips")) == ["lj:0", "yt:0"]
    assert progress(job).get("pieces", {}).get("done", 0) == 0, (
        "running the same script again computes nothing"
    )
    del lj


def test_a_writer_defined_again_replaces_only_its_rows(p):
    yt = p.table("yt", [{"id": "a", "audio": "x"}])
    lj = p.table("lj", [{"id": "a", "audio": "y z"}])
    p.table("clips", fg.op(pieces)(yt.audio))
    clips = p.table("clips", fg.op(pieces)(lj.audio))
    assert p.run(clips).wait().status == "succeeded"
    clips = p.table("clips", fg.op(pieces_upper)(lj.audio))
    assert p.run(clips).wait().status == "succeeded"
    assert rows(p, "SELECT _id, audio FROM clips ORDER BY _id") == [
        {"_id": "lj:0", "audio": "Y"},
        {"_id": "lj:1", "audio": "Z"},
        {"_id": "yt:0", "audio": "x"},
    ]


def test_dropping_a_table_a_writer_reads_removes_its_rows_from_the_table(p):
    yt = p.table("yt", [{"id": "a", "audio": "x"}])
    lj = p.table("lj", [{"id": "a", "audio": "y"}])
    p.table("clips", fg.op(pieces)(yt.audio))
    clips = p.table("clips", fg.op(pieces)(lj.audio))
    assert p.run(clips).wait().status == "succeeded"
    p.drop("lj")
    assert rows(p, "SELECT _id FROM clips") == [{"_id": "yt:0"}]
    assert sorted(r["name"] for r in rows(p, "SELECT name FROM fg.tables")) == ["clips", "yt"]
    assert p.run(p.table("clips")).wait().status == "succeeded"
    assert rows(p, "SELECT _id FROM clips") == [{"_id": "yt:0"}]


def synth_a(text: str) -> str:
    return "a-" + text


def synth_b(text: str) -> str:
    return "b-" + text


def test_per_row_writers_over_unstored_views_store_only_the_table_they_fill(p):
    requests = p.table(
        "requests",
        [{"id": "1", "model": "a", "text": "hi"}, {"id": "2", "model": "b", "text": "yo"}],
    )
    a = p.view("a_rows", "SELECT _id, text FROM requests WHERE model = 'a'", store=False)
    b = p.view("b_rows", "SELECT _id, text FROM requests WHERE model = 'b'", store=False)
    p.table("clips", fg.op(synth_a)(a.text))
    clips = p.table("clips", fg.op(synth_b)(b.text))
    assert p.run(clips).wait().status == "succeeded"
    assert rows(p, "SELECT _id, _source, text, value FROM clips ORDER BY _id") == [
        {"_id": "a_rows:1", "_source": "a_rows", "text": "hi", "value": "a-hi"},
        {"_id": "b_rows:2", "_source": "b_rows", "text": "yo", "value": "b-yo"},
    ]
    if p._cluster is None:
        stored = sorted(d.name for d in (pathlib.Path(p._runtime.store_uri) / "tables").iterdir())
        assert stored == ["clips.lance", "requests.lance"], stored
    again = p.run(clips).wait()
    assert progress(again)["synth_a"]["cached"] == 1 and progress(again)["synth_b"]["cached"] == 1
    del requests


def test_writers_from_two_scripts_keep_each_other_and_their_order(p):
    def mos(audio: str) -> float:
        return float(len(audio))

    a = p.table("spotify", [{"id": "1", "audio": "aa"}, {"id": "2", "audio": "aaa"}])
    samples = p.table("samples", a)
    samples["mos"] = fg.op(mos, name="mos")(samples.audio)
    assert p.run(samples).wait().status == "succeeded"

    q = another_script(p)
    hf = q.table("hf", [{"id": "1", "audio": "h"}])  # the same id as a row of spotify
    s2 = q.table("samples", hf)
    s2["mos"] = fg.op(mos, name="mos")(s2.audio)
    j = q.run(s2).wait()
    assert j.status == "succeeded", j._error
    assert rows(q, "SELECT _id, _source, _pos, mos FROM samples ORDER BY _pos") == [
        {"_id": "spotify:1", "_source": "spotify", "_pos": [1, 0], "mos": 2.0},
        {"_id": "spotify:2", "_source": "spotify", "_pos": [1, 1], "mos": 3.0},
        {"_id": "hf:1", "_source": "hf", "_pos": [2, 0], "mos": 1.0},
    ]
    assert rows(q, "SELECT * FROM samples WHERE _source = 'hf'") == [
        {"_id": "hf:1", "id": "1", "audio": "h", "mos": 1.0}
    ]
    assert (progress(j)["mos"]["done"], progress(j)["mos"]["cached"]) == (1, 2)

    # The first script runs again without knowing hf: hf's rows stay, nothing recomputes.
    j = p.run(samples).wait()
    assert j.status == "succeeded", j._error
    assert progress(j)["mos"]["done"] == 0
    assert [r["_id"] for r in rows(p, "SELECT _id FROM samples ORDER BY _pos")] == [
        "spotify:1",
        "spotify:2",
        "hf:1",
    ]

    # A row added to the first source keeps every other row where it was.
    a.append([{"id": "3", "audio": "abcd"}])
    j = p.run(samples).wait()
    assert (progress(j)["mos"]["done"], progress(j)["mos"]["cached"]) == (1, 3)
    assert rows(p, "SELECT _id, _pos FROM samples ORDER BY _pos") == [
        {"_id": "spotify:1", "_pos": [1, 0]},
        {"_id": "spotify:2", "_pos": [1, 1]},
        {"_id": "spotify:3", "_pos": [1, 2]},
        {"_id": "hf:1", "_pos": [2, 0]},
    ]


def test_an_op_writer_streams_into_a_follow_job(p):
    queries = p.table("queries", [{"id": "q", "query": "q"}])

    def download(query: str) -> Iterator[dict]:
        for k in range(2):
            yield {"id": f"{query}{k}", "audio": f"{query}-{k}"}

    p.table("samples", fg.op(download)(queries.query))
    local = p.table("local", [{"id": "l", "audio": "local"}])
    samples = p.table("samples", local)
    samples["n"] = fg.op(lambda audio: len(audio), name="length")(samples.audio)
    job = p.run(samples, follow=True)

    def computed():
        try:
            return len(rows(p, "SELECT n FROM samples WHERE n IS NOT NULL"))
        except Exception as e:  # samples or its column n is not committed yet
            assert "No field named n" in str(e) or "not found" in str(e), e
            return 0

    try:
        wait_for(lambda: computed() == 3)
        queries.append([{"id": "r", "query": "rrr"}])
        wait_for(lambda: computed() == 5)
        local.append([{"id": "m", "audio": "more"}])
        wait_for(lambda: computed() == 6)
        with pytest.raises(Exception, match=f"job {job.id} uses it"):
            p.drop("queries")
        assert job.status == "running", job._error
    finally:
        job.cancel()
    assert job.wait(30).status == "cancelled"
    assert [r["_id"] for r in rows(p, "SELECT _id FROM samples ORDER BY _pos")] == [
        "queries:q0",
        "queries:q1",
        "queries:rrr0",
        "queries:rrr1",
        "local:l",
        "local:m",
    ]


def test_writers_whose_columns_have_other_types_fail_naming_both(p):
    @dataclasses.dataclass
    class A:
        v: int

    @dataclasses.dataclass
    class B:
        v: str

    def make_a(x: int) -> Iterator[A]:
        yield A(x)

    def make_b(x: int) -> Iterator[B]:
        yield B(str(x))

    a = p.table("a", [{"id": "1", "x": 1}])
    b = p.table("b", [{"id": "1", "x": 1}])
    p.table("samples", fg.op(make_a)(a.x))
    with pytest.raises(TypeError, match=r"samples: column v is .* in writer 'a' and .* in writer 'b'"):
        p.table("samples", fg.op(make_b)(b.x))

    # Undeclared types fail before any op runs, naming both writers.
    other = p.table("other", p.table("ints", [{"id": "1", "v": 1}]))
    assert p.run(other).wait().status == "succeeded"
    other = p.table("other", p.table("strs", [{"id": "1", "v": "one"}]))
    j = p.run(other).wait()
    assert j.status == "failed"
    assert re.search(r"other: column v is Int64 in writer \"ints\" and Utf8 in writer \"strs\"", j._error), (
        j._error
    )


def test_a_copied_writer_row_joins_back_to_its_source_by_parent(p):
    def size(text: str) -> int:
        return len(text)

    docs = p.table("docs", [{"id": "a", "text": "abc"}, {"id": "b", "text": "de"}])
    sizes = p.table("sizes", fg.op(size)(docs.text))
    copies = p.table("copies", docs)
    assert p.run(sizes, copies).wait().status == "succeeded"
    assert rows(
        p,
        "SELECT s._id, s._parent, s.value, d.text FROM sizes s JOIN docs d ON s._parent = d._id ORDER BY s._pos",
    ) == [
        {"_id": "docs:a", "_parent": "a", "value": 3, "text": "abc"},
        {"_id": "docs:b", "_parent": "b", "value": 2, "text": "de"},
    ]
    assert rows(p, "SELECT _id, _parent FROM copies ORDER BY _pos") == [
        {"_id": "docs:a", "_parent": "a"},
        {"_id": "docs:b", "_parent": "b"},
    ]


def test_dropping_the_table_of_one_of_two_copied_writers_removes_its_rows(p):
    shop = p.table("shop", [{"id": "p1", "title": "mug"}])
    partner = p.table("partner", [{"id": "p1", "title": "teapot"}])
    p.table("catalog", shop)
    assert p.run(p.table("catalog", partner)).wait().status == "succeeded"
    p.drop("partner")
    assert rows(p, "SELECT _id FROM catalog") == [{"_id": "shop:p1"}]


def test_a_table_with_writers_is_a_writer_of_another(p):
    inner = p.table("inner", p.table("x", [{"id": "1", "v": 1}]))
    p.table("outer", inner)
    outer = p.table("outer", p.table("y", [{"id": "1", "v": 2}]))
    j = p.run(inner, outer).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT _id, _source, v FROM outer ORDER BY _pos") == [
        {"_id": "inner:x:1", "_source": "inner", "v": 1},
        {"_id": "y:1", "_source": "y", "v": 2},
    ]
    with pytest.raises(ValueError, match="reads inner itself"):
        p.table("inner", outer)
    with pytest.raises(ValueError, match="editable table with rows"):
        p.table("x", p.table("z", [{"id": "1", "v": 3}]))


def test_a_column_the_table_computes_takes_the_place_of_a_writers_column(p):
    clips = p.table("clips", [{"id": "a", "audio": "hello"}])
    clips["text"] = fg.op(lambda audio: audio.upper(), name="upper")(clips.audio)
    samples = p.table("samples", clips)
    samples["text"] = fg.op(lambda audio: len(audio), name="length")(samples.audio)
    j = p.run(clips.text, samples).wait()
    assert j.status == "succeeded", j._error
    assert rows(p, "SELECT _id, text FROM samples") == [{"_id": "clips:a", "text": 5}]


@dataclasses.dataclass
class Count:
    n: int


def test_a_row_added_to_an_earlier_writer_rewinds_a_resumed_reader_to_it(p, tmp_path):
    # Design 3.3 and 3.5: the new row sits before the later writers' rows, so a reader that
    # resumes reads it there, as a fresh run would, not after them.
    log = tmp_path / "reads.txt"

    def number(rows: Iterable[dict], seen: Count | None = None) -> Iterator:
        n = seen.n if seen else 0
        for r in rows:
            with open(log, "a") as f:
                f.write(f"{r['x']}\n")
            n += 1
            yield {"id": f"x{r['x']}", "n": n}
            yield Count(n)

    a = p.table("a", [{"id": str(i), "x": i} for i in range(3)])
    p.table("samples", a)
    samples = p.table("samples", p.table("b", [{"id": str(i), "x": 10 + i} for i in range(3)]))
    run = fg.op(number, name="number", resume="seen")(samples)
    out = p.table("out", run.of(dict))
    assert p.run(samples, run, out).wait().status == "succeeded"
    log.unlink()
    a.append([{"id": "9", "x": 9}])
    j = p.run(samples, run, out).wait()
    assert j.status == "succeeded", j._error
    assert [int(x) for x in log.read_text().split()] == [9, 10, 11, 12], "from the new row on"
    assert rows(p, "SELECT _id, n FROM out ORDER BY _pos") == [
        {"_id": f"samples:x{x}", "n": i + 1} for i, x in enumerate([0, 1, 2, 9, 10, 11, 12])
    ]


CALIB = """
import dataclasses

@dataclasses.dataclass
class Calib:
    gain: float
    offset: float{extra}

def calibrate(x: int) -> Calib:
    return Calib(x * 1.0, 0.5{arg})

def total(c: Calib) -> float:
    return c.gain + c.offset
"""


def test_a_stored_record_column_gains_a_field(p, module):
    """An op whose dataclass gains a field reruns its rows; the column takes the new shape,
    and a column, a view and later jobs downstream of it keep working."""
    m = module(CALIB.format(extra="", arg=""))
    src = p.table("calib_src", [{"id": str(i), "x": i} for i in range(3)])
    src["calib"] = fg.op(m.calibrate)(src.x)
    src["total"] = fg.op(m.total)(src.calib)
    view = p.view("calib_gains", "SELECT _id, calib.gain AS gain FROM calib_src")
    j = p.run(src, src.calib, src.total, view).wait()
    assert j.status == "succeeded", j._error

    m = module(CALIB.format(extra='\n    site: str = ""', arg=', f"s{x}"'))
    src["calib"] = fg.op(m.calibrate)(src.x)
    src["total"] = fg.op(m.total)(src.calib)
    for _ in range(2):  # the rerun, then a later job over the new shape
        j = p.run(src, src.calib, src.total, view).wait()
        assert j.status == "succeeded", j._error
    got = rows(p, "SELECT calib.site AS site, total FROM calib_src ORDER BY _pos")
    assert got == [{"site": f"s{i}", "total": i + 0.5} for i in range(3)]
    assert [c.site for c in p.get(src.calib)] == ["s0", "s1", "s2"]
    assert rows(p, "SELECT gain FROM calib_gains ORDER BY gain") == [{"gain": float(i)} for i in range(3)]


def labelled(x: int) -> dict:
    return {"a": x, "b": f"s{x}"}


def unlabelled(x: int) -> dict:
    return {"a": x + 1, "b": None}


def test_a_new_recipe_whose_records_leave_a_field_none_keeps_the_column_shape(p):
    """A field None in every record of a new recipe's first commit fits the stored type:
    the column keeps that field, NULL in the new cells, rather than being retyped."""
    t = p.table("t", [{"id": str(i), "x": i} for i in range(3)])
    t["d"] = fg.op(labelled)(t.x)
    assert p.run(t.d).wait().status == "succeeded"
    t["d"] = fg.op(unlabelled)(t.x)
    j = p.run(t.d).wait()
    assert j.status == "succeeded", j._error
    got = rows(p, "SELECT d.a AS a, d.b AS b FROM t ORDER BY _pos")
    assert got == [{"a": i + 1, "b": None} for i in range(3)]


def test_drop_input_column_on_editable_table(p):
    t = p.table("t", [{"id": "a", "x": 1, "extra": "dropme"}, {"id": "b", "x": 2, "extra": "gone"}])
    t["y"] = fg.op(double)(t.x)
    j = p.run(t.y).wait()
    assert j.status == "succeeded", j._error
    del t["extra"]
    assert rows(p, "SELECT _id, x, y FROM t ORDER BY _pos") == [
        {"_id": "a", "x": 1, "y": 2},
        {"_id": "b", "x": 2, "y": 4},
    ]
    with pytest.raises(Exception, match="extra"):
        rows(p, "SELECT extra FROM t")
    assert rows(p, f"SELECT _id, extra FROM t FOR VERSION AS OF '{j.id}' ORDER BY _pos") == [
        {"_id": "a", "extra": "dropme"},
        {"_id": "b", "extra": "gone"},
    ]
    with pytest.raises(Exception, match="system"):
        del t["_id"]


def test_rename_input_and_computed_columns(p):
    t = p.table("t", [{"id": "a", "x": 3}, {"id": "b", "x": 5}])
    t["y"] = fg.op(double)(t.x)
    j1 = p.run(t.y).wait()
    assert j1.status == "succeeded", j1._error

    t.rename("x", "val")
    t.rename("y", "doubled")
    assert rows(p, "SELECT _id, val, doubled FROM t ORDER BY _pos") == [
        {"_id": "a", "val": 3, "doubled": 6},
        {"_id": "b", "val": 5, "doubled": 10},
    ]
    with pytest.raises(Exception, match="x"):
        rows(p, "SELECT x FROM t")
    assert rows(p, f"SELECT _id, x, y FROM t FOR VERSION AS OF '{j1.id}' ORDER BY _pos") == [
        {"_id": "a", "x": 3, "y": 6},
        {"_id": "b", "x": 5, "y": 10},
    ]
    [meta] = rows(p, "SELECT columns FROM fg.tables WHERE name = 't'")
    col_ops = {c["name"]: c["op"] for c in meta["columns"]}
    assert col_ops["val"] is None and col_ops["doubled"] == "double"

    # Re-running the renamed computed column on existing rows is a cache hit.
    t["doubled"] = fg.op(double)(t.val)
    j2 = p.run(t.doubled).wait()
    assert j2.status == "succeeded", j2._error
    assert progress(j2)["double"]["done"] == 0
    assert progress(j2)["double"]["cached"] == 2

    with pytest.raises(Exception):
        t.rename("missing", "other")
    with pytest.raises(Exception):
        t.rename("val", "doubled")
    with pytest.raises(Exception):
        t.rename("_id", "ident")


def test_rename_table_and_view(p):
    t = p.table("src", [{"id": "a", "x": 4}, {"id": "b", "x": 6}], doc="Original docs")
    t["y"] = fg.op(double)(t.x)
    j1 = p.run(t.y).wait()
    assert j1.status == "succeeded", j1._error

    v = p.view("reader_v", "SELECT _id, y FROM src")
    assert p.run(v).wait().status == "succeeded"
    with pytest.raises(Exception, match="reader_v"):
        p.rename("src", "dst")

    v2 = p.rename("reader_v", "renamed_v")
    assert v2.name == "renamed_v"
    assert rows(p, "SELECT _id, y FROM renamed_v ORDER BY _pos") == [
        {"_id": "a", "y": 8},
        {"_id": "b", "y": 12},
    ]

    p.drop("renamed_v")
    dst = p.rename("src", "dst")
    assert dst.name == "dst"
    assert rows(p, "SELECT _id, x, y FROM dst ORDER BY _pos") == [
        {"_id": "a", "x": 4, "y": 8},
        {"_id": "b", "x": 6, "y": 12},
    ]
    names = {r["name"] for r in rows(p, "SELECT name FROM fg.tables")}
    assert "dst" in names and "src" not in names

    # Existing rows stay cached on the renamed table; an appended row computes only itself.
    dst.append([{"id": "c", "x": 10}])
    dst["y"] = fg.op(double)(dst.x)
    j2 = p.run(dst.y).wait()
    assert j2.status == "succeeded", j2._error
    assert progress(j2)["double"]["done"] == 1
    assert progress(j2)["double"]["cached"] == 2
    assert rows(p, "SELECT _id, y FROM dst ORDER BY _pos") == [
        {"_id": "a", "y": 8},
        {"_id": "b", "y": 12},
        {"_id": "c", "y": 20},
    ]


@dataclasses.dataclass
class Lang:
    code: str


def test_partial_update_preserves_nested_struct_columns(p):
    """Partial `table.update` must copy unchanged nested Struct/dataclass columns without
    mismatching `lance:field_id` metadata on child fields."""
    t = p.table(
        "sources",
        [
            {"id": "s1", "enabled": True, "lang": Lang("en")},
            {"id": "s2", "enabled": True, "lang": Lang("fr")},
        ],
    )
    t.update("s1", enabled=False)
    assert rows(p, "SELECT _id, enabled, lang.code AS code FROM sources ORDER BY _pos") == [
        {"_id": "s1", "enabled": False, "code": "en"},
        {"_id": "s2", "enabled": True, "code": "fr"},
    ]
    assert p.get(t.lang) == [Lang("en"), Lang("fr")]
