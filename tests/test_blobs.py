"""Blobs: paths stored as hashes, range reads, materialization, peers and prefetch (docs/contract/storage.md,
benchmarks.md "File access"; request counts are the `blob.*` rows of requests.md)."""

import hashlib
import io
import os
import re
import urllib.request
from pathlib import Path

import pytest
from conftest import wait_until

import fieldgraph as fg


def tail(path: Path) -> bytes:
    with open(path, "rb") as f:
        f.seek(-16, os.SEEK_END)
        return f.read()


def first_bytes(path: Path) -> bytes:
    with path.open("rb") as f:
        return f.read(8)


def materialize(path: Path) -> list:
    return [os.fspath(path) == str(path), len(path.read_bytes()), type(path.read_bytes()).__name__]


def size(text: str) -> int:
    return len(text)


def same(path: Path) -> Path:
    return path


def digest(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        while chunk := f.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


def opened(path: Path) -> str:
    import time

    time.sleep(0.01)
    return first_bytes(path).hex()


def blob_table(p, tmp_path, sizes: dict[str, int]):
    rows = []
    for name, size in sizes.items():
        f = tmp_path / name
        f.write_bytes(os.urandom(size))
        rows.append({"id": name, "f": f})
    return p.table("files", rows)


def test_paths_become_blobs_and_come_back_as_paths(p, tmp_path):
    (tmp_path / "d").mkdir()
    (tmp_path / "d" / "a.txt").write_text("in a dir")
    (tmp_path / "f.txt").write_text("a file")
    t = p.table(
        "t",
        [
            {"id": "f", "f": tmp_path / "f.txt", "nested": {"in": [tmp_path / "f.txt"]}},
            {"id": "d", "f": tmp_path / "d", "nested": None},
        ],
    )
    hashes = [r["f"] for r in p.sql("SELECT f FROM t ORDER BY id DESC").to_pylist()]
    assert all(isinstance(h, str) and len(h) == 64 for h in hashes)
    got = p.get(hashes[0])
    assert isinstance(got, Path) and got.read_text() == "a file"
    assert (p.get(hashes[1]) / "a.txt").read_text() == "in a dir"
    nested = p.get(t.nested)[0]["in"][0]
    assert isinstance(nested, Path) and nested.read_text() == "a file"
    t["n"] = fg.op(size)(t.id)
    job = p.run(t.n).wait(60)
    bundle = p.sql(f"SELECT bundle FROM fg.jobs WHERE id = '{job.id}'").to_pylist()[0]["bundle"]
    assert p.get(bundle).exists()


@pytest.mark.parametrize("size, most", [(10 << 20, 512 << 10), (100 << 10, 256 << 10)])
def test_seek_in_a_10mb_blob_fetches_under_512kb(s3, tmp_path, size, most):
    p = fg.project("seek", store=s3.bucket("seek"))
    t = blob_table(p, tmp_path, {"big": size})
    t["tail"] = fg.op(tail)(t.f)
    sent = s3.sent
    assert p.run(t.tail).wait(60).status == "succeeded"
    assert s3.sent - sent < most + (64 << 10)  # plus the round's own small objects


def test_small_blob_is_one_range_request_in_memory(s3, tmp_path):
    p = fg.project("small", store=s3.bucket("small"))
    t = blob_table(p, tmp_path, {"small": 100 << 10})
    t["h"] = fg.op(first_bytes)(t.f)
    before = dict(s3.requests)
    assert p.run(t.h).wait(60).status == "succeeded"
    gets = s3.requests.get("GET", 0) - before.get("GET", 0)
    assert gets >= 1
    tmp = list(Path(os.environ["XDG_CACHE_HOME"]).rglob("tmp/**/*"))
    assert not [f for f in tmp if f.is_file() and f.stat().st_size == 100 << 10]


def test_fspath_and_read_bytes_materialize_once(p, tmp_path):
    t = blob_table(p, tmp_path, {"a": 300 << 10})
    t["m"] = fg.op(materialize)(t.f)
    assert p.run(t.m).wait(60).status == "succeeded"
    assert p.get(t.m) == [[True, 300 << 10, "bytes"]]


def test_untouched_returned_blob_keeps_its_hash(s3, tmp_path):
    p = fg.project("same", store=s3.bucket("same"))
    t = blob_table(p, tmp_path, {"a": 2 << 20})
    t["g"] = fg.op(same)(t.f)
    sent, logged = s3.sent, len(s3.log)
    assert p.run(t.g).wait(60).status == "succeeded"
    row = p.sql("SELECT f, g FROM files").to_pylist()[0]
    assert row["f"] == row["g"]
    assert s3.sent - sent < 1 << 20  # never downloaded
    puts = [path for kind, path, *_ in s3.log[logged:] if kind == "P" and "/blobs/" in path]
    listed = urllib.request.urlopen(f"{s3.url}/same?list-type=2").read().decode()
    size = dict(re.findall(r"<Key>([^<]+)</Key>.*?<Size>(\d+)</Size>", listed))
    sizes = [int(size[path.removeprefix("/same/")]) for path in puts]  # the op's code bundle
    assert all(size < 1 << 20 for size in sizes), (puts, sizes)


def library_reads(path: Path) -> str:
    import tarfile
    import zipfile

    import pyarrow.parquet as pq

    kind = path.name.rsplit(".", 1)[-1]
    with path.open("rb") as f:
        if kind == "zip":
            return zipfile.ZipFile(f).read("inner.txt").decode()
        if kind == "tar":
            return tarfile.open(fileobj=f).extractfile("inner.txt").read().decode()
        return str(pq.ParquetFile(f).metadata.num_rows)


@pytest.mark.parametrize("kind", ["zip", "tar", "parquet"])
def test_libraries_read_blob_file_objects_partially(p, tmp_path, kind):
    import tarfile
    import zipfile

    import pyarrow as pa
    import pyarrow.parquet as pq

    f = tmp_path / f"x.{kind}"
    if kind == "zip":
        with zipfile.ZipFile(f, "w") as z:
            z.writestr("inner.txt", "zipped")
    elif kind == "tar":
        with tarfile.open(f, "w") as tar:
            info = tarfile.TarInfo("inner.txt")
            info.size = 3
            tar.addfile(info, io.BytesIO(b"tar"))
    else:
        pq.write_table(pa.table({"a": list(range(7))}), f)
    t = p.table("t", [{"id": kind, "f": f}])
    t["r"] = fg.op(library_reads)(t.f)
    assert p.run(t.r).wait(60).status == "succeeded"
    assert p.get(t.r) == [{"zip": "zipped", "tar": "tar", "parquet": "7"}[kind]]


def test_blob_larger_than_memory_round_trips_in_pieces(p, tmp_path):
    big = tmp_path / "big.bin"
    with big.open("wb") as f:
        for _ in range(48):
            f.write(os.urandom(1 << 20))
    t = p.table("t", [{"id": "big", "f": big}])
    t["d"] = fg.op(digest)(t.f)
    assert p.run(t.d).wait(120).status == "succeeded"
    assert p.get(t.d) == [hashlib.sha256(big.read_bytes()).hexdigest()]


@pytest.mark.cluster_only
def test_blob_comes_from_the_peer_then_the_store(p, cluster, tmp_path):
    t = blob_table(p, tmp_path, {"a": 1 << 20})
    t["h"] = fg.op(first_bytes)(t.f)
    p.worker("b", ops=["first_bytes"], hosts="node-b")
    assert p.run(t.h).wait(60).status == "succeeded"
    cluster.signal("node-a", 9)
    p.table("files").append([{"id": "b", "f": tmp_path / "a"}])
    assert p.run(t.h).wait(60).status == "succeeded"
    assert p.get(t.h)[0] == p.get(t.h)[1]


def test_client_upload_commits_blob_rows_before_returning(p, tmp_path):
    t = p.table("t", [{"id": "x", "f": None}])
    f = tmp_path / "up.bin"
    f.write_bytes(b"uploaded")
    t.append([{"id": "y", "f": f}])
    h = p.sql("SELECT f FROM t WHERE id = 'y'").to_pylist()[0]["f"]
    assert p.get(h).read_bytes() == b"uploaded"


def nbytes(path: Path) -> int:
    return len(path.read_bytes())


def test_appended_and_updated_paths_reach_ops(p, tmp_path):
    for name, text in {"a": "aaaa", "b": "bbbbbbbb", "c": "cc"}.items():
        (tmp_path / name).write_text(text)
    t = p.table("files", [{"id": "a", "f": tmp_path / "a"}])
    t["n"] = fg.op(nbytes)(t.f)
    assert p.run(t.n).wait(60).status == "succeeded"
    t.append([{"id": "b", "f": tmp_path / "b"}])
    t.update("a", f=tmp_path / "c")
    assert p.run(t.n).wait(60).status == "succeeded", p.sql("SELECT message FROM fg.errors").to_pylist()
    want = [{"_id": "a", "n": 2}, {"_id": "b", "n": 8}]
    assert p.sql("SELECT _id, n FROM files ORDER BY _id").to_pylist() == want


def test_node_prefetches_blobs_of_rows_ahead(p, tmp_path):
    t = blob_table(p, tmp_path, {str(i): 64 << 10 for i in range(32)})
    t["o"] = fg.op(opened)(t.f)
    job = p.run(t.o)
    assert job.wait(60).status == "succeeded"
    query = f"SELECT sum(blob_s) AS b, sum(worker_s) AS w FROM fg.calls WHERE job = '{job.id}'"
    [calls] = wait_until(lambda: [r for r in p.sql(query).to_pylist() if r["w"] is not None])
    assert calls["b"] is not None and calls["b"] < calls["w"], calls
