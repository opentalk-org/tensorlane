import dataclasses
import io
import json
import os
import pathlib
import runpy
import subprocess
import sys
import tarfile
import types

import blake3
import cloudpickle
import pyarrow as pa
import pytest

import fieldgraph as fg
from fieldgraph import bind, blob, codec
from fieldgraph.blob import Blob, use_bundle


def read(blobs: dict) -> dict:
    return {h: pathlib.Path(f).read_bytes() for h, f in blobs.items()}


def fake():
    p, calls = fg.Project("p", None), []
    p._conn._rt = types.SimpleNamespace(
        # the runtime reads each blob file during the call; `run` deletes a bundle's after it
        run=lambda ir, workers, options, meta, blobs: calls.append((meta, read(blobs))) or "job-1",
        sql=lambda q, params, **kw: calls.append(kw) or [pa.record_batch({"n": [1]})],
        get_column=lambda t, c, **kw: calls.append(kw) or pa.table({"v": [2]}),
        declare=lambda *a: None,
        check=lambda *a: None,
    )
    return p, calls


def test_sql_and_get_send_the_definitions_no_run_has_submitted(module):
    p, calls = fake()
    t, f = p.table("t"), fg.op(module("def f(x):\n    return x\n").f)
    t["d"] = f(t.x)
    assert p.sql("SELECT d FROM t").to_pylist() == [{"n": 1}] and p.get(t.d) == [2]
    assert calls[0] == calls[1] and json.loads(calls[0]["pending"])["targets"] == [
        {"Column": {"table": "t", "column": "d"}}
    ]
    p.run(t.d), p.sql("SELECT d FROM t").to_pylist()
    t["e"] = f(t.d)
    p.sql("SELECT 1").to_pylist()
    assert calls[3] == {} and json.loads(calls[4]["pending"])["targets"] == [
        {"Column": {"table": "t", "column": "e"}}
    ]


def test_run_meta_names_the_git_commit_and_a_hash_of_uncommitted_changes(module, tmp_path, monkeypatch):
    (repo := tmp_path / "repo").mkdir()
    git = lambda *a: subprocess.run(
        ["git", "-c", "user.name=u", "-c", "user.email=u@x", *a],
        cwd=repo,
        check=True,
        capture_output=True,
        text=True,
    ).stdout.strip()
    git("init", "-q"), (repo / "a.txt").write_text("a"), git("add", "."), git("commit", "-qm", "a")
    monkeypatch.chdir(repo)
    p, runs = fake()
    t = p.table("t")
    t["d"] = fg.op(module("def f(x):\n    return x\n").f)(t.x)
    for text in (None, "1", "2"):
        _ = text and (repo / "notes.txt").write_text(text)
        p.run(t.d)
    metas = [m for m, _ in runs]
    assert {m["git_commit"] for m in metas} == {git("rev-parse", "HEAD")} and metas[0][
        "git_dirty_hash"
    ] is None
    assert None != metas[1]["git_dirty_hash"] != metas[2]["git_dirty_hash"], "untracked content counts"


def test_run_uploads_the_reached_source_and_lockfile_as_one_canonical_tar_zst(module, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "uv.lock").write_text("version = 1\n")
    helper = module("def helper(x):\n    return x + 1\n")
    unused = module("X = 1\n")  # imported by the op's module, so the worker's import needs it
    m = module(
        f"import {helper.__name__}, {unused.__name__}\ndef f(x):\n    return {helper.__name__}.helper(x)\n"
    )
    p, runs = fake()
    t = fg.Table(p._conn, name="t", editable=True)
    t["y"] = fg.op(m.f)(t.x)
    p.run(t.y), p.run(t.y)
    (meta, blobs), again = runs[0], runs[1]
    assert again == (meta, blobs) and list(blobs) == [meta["bundle"]], "one blob, the same bytes each run"
    data = blobs[meta["bundle"]]
    assert blake3.blake3(data).hexdigest() == meta["bundle"]
    members = tarfile.TarFile(
        fileobj=io.BytesIO(pa.CompressedInputStream(pa.BufferReader(data), "zstd").read())
    ).getmembers()
    names = sorted(f"{x.__name__}.py" for x in (helper, unused, m))
    assert [x.name for x in members] == [*names, "uv.lock"] and {
        (x.mtime, x.uid, x.gid) for x in members
    } == {(0, 0, 0)}


def _tar_zst(path: pathlib.Path, files: dict[str, str]) -> pathlib.Path:
    with tarfile.open(fileobj=(buf := io.BytesIO()), mode="w") as tar:
        for name, text in files.items():
            (info := tarfile.TarInfo(name)).size = len(text)
            tar.addfile(info, io.BytesIO(text.encode()))
    (
        path.parent.mkdir(exist_ok=True),
        path.write_bytes(pa.compress(buf.getvalue(), codec="zstd", asbytes=True)),
    )
    return path


def test_worker_unpacks_the_bundle_once_and_loads_a_main_script_from_it(tmp_path, monkeypatch):
    main = "import dataclasses\n@dataclasses.dataclass\nclass M:\n    v: int\ndef f(x):\n    return M(x)\n"
    blob = _tar_zst(
        tmp_path / "b/h1.tar.zst",
        {"__fg_main__.py": main + "if __name__ == '__main__':\n    raise SystemExit\n"},
    )
    (
        monkeypatch.setattr(sys, "path", list(sys.path)),
        monkeypatch.delitem(sys.modules, "__fg_main__", raising=False),
    )
    monkeypatch.setattr(fg.blob, "_bundle", [])
    for _ in range(2):  # the second worker finds it unpacked
        monkeypatch.setattr(fg.blob, "_bundle", []), use_bundle(str(blob))
    assert sys.path[0] == str(tmp_path / "b/h1") and sorted(os.listdir(tmp_path / "b")) == [
        "h1",
        "h1.tar.zst",
    ]
    out = bind.load("__main__:f").fn(3)
    assert dataclasses.asdict(out) == {"v": 3} and codec.type_tag(type(out)) == "record:__main__:M"
    evil = str(_tar_zst(tmp_path / "b/h2.tar.zst", {"../evil.py": ""}))
    pytest.raises(ValueError, use_bundle, evil).match("outside")
    assert sorted(os.listdir(tmp_path / "b")) == ["h1", "h1.tar.zst", "h2.tar.zst"], (
        "no member escapes; no staging left"
    )


def test_a_pooled_worker_drops_the_modules_of_its_previous_bundle(tmp_path, monkeypatch):
    (monkeypatch.setattr(sys, "path", list(sys.path)), monkeypatch.setattr(fg.blob, "_bundle", []))
    monkeypatch.delitem(sys.modules, "__fg_main__", raising=False), bind.load.cache_clear()
    one = _tar_zst(tmp_path / "b/one.tar.zst", {"__fg_main__.py": "def f(x):\n    return 1\n"})
    two = _tar_zst(tmp_path / "b/two.tar.zst", {"__fg_main__.py": "def f(x):\n    return 2\n"})
    assert not use_bundle(str(one)) and not use_bundle(str(one)), "the first bundle and a repeat"
    assert sys.modules.get("__fg_main__") is None and bind.load("__main__:f").fn(0) == 1
    assert use_bundle(str(two)), "another job's bundle replaces it"
    assert "__fg_main__" not in sys.modules and str(tmp_path / "b/one") not in sys.path
    bind.load.cache_clear()
    assert bind.load("__main__:f").fn(0) == 2 and sys.path[0] == str(tmp_path / "b/two")


def test_a_directory_blob_is_a_canonical_tar_that_unpacks_on_use(tmp_path):
    d = tmp_path / "d"
    (d / "sub").mkdir(parents=True)
    (d / "a.txt").write_text("in a dir")
    (d / "sub" / "b.bin").write_bytes(b"\x00\x01")
    blobs = {}
    [cell] = codec.encode({"f": [d]}, blobs).column(0).to_pylist()
    os.utime(d / "a.txt", (0, 12345))  # a canonical tar keeps no times: the same tree, the same hash
    assert codec.encode({"f": [d]}).column(0).to_pylist() == [cell]
    data = blobs[cell["hash"]].read_bytes()
    got = Blob.at(
        str(tmp_path / "cache"), cell["hash"], None, cell["name"], lambda h, at, s, e: (data[s:e], len(data))
    )
    assert (got / "a.txt").read_text() == "in a dir" and (got / "sub" / "b.bin").read_bytes() == b"\x00\x01"
    assert sorted(p.name for p in pathlib.Path(got).iterdir()) == ["a.txt", "sub"]


def test_a_blob_keeps_its_file_name_through_encode_and_decode(tmp_path):
    f = tmp_path / "x.zip"
    f.write_bytes(b"zipped")
    blobs = {}
    batch = codec.encode({"f": [f]}, blobs)
    [cell] = batch.column(0).to_pylist()
    data = blobs[cell["hash"]].read_bytes()
    fetch = lambda h, at, s, e: (data[s:e], len(data))
    [row] = codec.decode(batch, lambda h, at, name: Blob.at(str(tmp_path / "cache"), h, at, name, fetch))
    assert (row["f"].name, row["f"].read_bytes()) == ("x.zip", b"zipped")
    assert pathlib.Path(os.fspath(row["f"])).name == "x.zip", "a library opening the file sees its name"
    assert codec.encode({"f": [row["f"]]}).column(0).to_pylist() == [cell], (
        "untouched: same hash, name and place"
    )


SCRIPT = """import dataclasses
import functools
import sys
import threading

if True:

    def f(x):
        return x + N


N = int(sys.argv[1])
LOCK = threading.Lock()


def locked(x):
    with LOCK:
        return x


def outer():
    with LOCK:
        return lambda x: x + 1


def show(job):
    print(job)


job = sys.argv[1]


@dataclasses.dataclass
class D:
    a: int


@functools.cache
def fib(n):
    return n if n < 2 else fib(n - 1) + fib(n - 2)


def g(x):
    return D(fib(x))
"""


def launch(src: pathlib.Path, monkeypatch) -> types.ModuleType:
    """`src` run as a client's `__main__`, as each launch makes it anew."""
    main = types.ModuleType("__main__")
    vars(main).update(runpy.run_path(str(src), run_name="__main__"))
    monkeypatch.setitem(sys.modules, "__main__", main)
    return main


def test_a_main_script_ships_what_its_ops_reach_as_values(tmp_path, monkeypatch):
    (src := tmp_path / "script.py").write_text(SCRIPT)
    monkeypatch.setattr(sys, "argv", ["script.py", "5"])
    main = launch(src, monkeypatch)
    shipped = blob._script([fg.op(main.f)])
    monkeypatch.setattr(sys, "argv", ["worker"])  # a worker has no client argv; nothing reads it
    space = {}
    exec(shipped, space)  # noqa: S102 (loads the script's part as a worker imports it)
    assert space["f"](1) == 6 and not {"N", "LOCK", "show", "job"} & space.keys(), sorted(space)
    pytest.raises(TypeError, blob._script, [fg.op(main.locked)]).match("'locked' reads 'LOCK'")
    assert blob._script([fg.op(main.outer())]) is None, "a nested op ships pickled, not its maker"


def test_a_main_script_ships_its_cache_helpers_as_the_same_bytes_each_launch(tmp_path, monkeypatch):
    (src := tmp_path / "script.py").write_text(SCRIPT)
    monkeypatch.setattr(sys, "argv", ["script.py", "5"])
    first = blob._script([fg.op(launch(src, monkeypatch).g)])
    main = launch(src, monkeypatch)
    assert blob._script([fg.op(main.g)]) == first, "a rerun ships the same bundle, so it uploads none"
    tracker = cloudpickle.cloudpickle._DYNAMIC_CLASS_TRACKER_BY_CLASS[main.D].encode()
    entry = blob._dumps(lambda x, d=main.D: d(x))  # what an `Op.entry` `pickle=` holds
    assert tracker in first and tracker in entry, "one id in every pickle: a worker loads `D` once"
    monkeypatch.setitem(sys.modules, "__main__", types.ModuleType("__main__"))  # a worker's lacks `fib`
    space = {}
    exec(first, space)  # noqa: S102 (loads the script's part as a worker imports it)
    assert space["g"](10) == space["D"](55), "the recursive `functools.cache` helper ships by value"
