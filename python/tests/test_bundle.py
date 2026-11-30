import dataclasses
import io
import os
import pathlib
import sys
import tarfile
import types

import blake3
import pyarrow as pa
import pytest

import fieldgraph as fg
from fieldgraph import codec, worker


def test_run_uploads_the_reached_source_and_lockfile_as_one_canonical_tar_zst(module, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "uv.lock").write_text("version = 1\n")
    helper = module("def helper(x):\n    return x + 1\n")
    unused = module("X = 1\n")  # imported by the op's module, so the worker's import needs it
    m = module(f"import {helper.__name__}, {unused.__name__}\ndef f(x):\n    return {helper.__name__}.helper(x)\n")  # fmt: skip
    p, runs = fg.Project("p", None), []
    p._rt = types.SimpleNamespace(run=lambda ir, workers, options, meta, blobs: runs.append((meta, blobs)) or "job-1")  # fmt: skip
    t = fg.Table(p, name="t", editable=True)
    t["y"] = fg.op(m.f)(t.x)
    p.run(t.y), p.run(t.y)
    (meta, blobs), again = runs[0], runs[1]
    assert again == (meta, blobs) and list(blobs) == [meta["bundle"]], "one blob, the same bytes each run"
    data = pathlib.Path(blobs[meta["bundle"]]).read_bytes()
    assert blake3.blake3(data).hexdigest() == meta["bundle"]
    members = tarfile.TarFile(fileobj=io.BytesIO(pa.CompressedInputStream(pa.BufferReader(data), "zstd").read())).getmembers()  # fmt: skip
    names = sorted(f"{x.__name__}.py" for x in (helper, unused, m))
    assert [x.name for x in members] == [*names, "uv.lock"] and {(x.mtime, x.uid, x.gid) for x in members} == {(0, 0, 0)}  # fmt: skip


def _tar_zst(path: pathlib.Path, files: dict[str, str]) -> pathlib.Path:
    with tarfile.open(fileobj=(buf := io.BytesIO()), mode="w") as tar:
        for name, text in files.items():
            (info := tarfile.TarInfo(name)).size = len(text)
            tar.addfile(info, io.BytesIO(text.encode()))
    path.parent.mkdir(exist_ok=True), path.write_bytes(pa.compress(buf.getvalue(), codec="zstd", asbytes=True))  # fmt: skip
    return path


def test_worker_unpacks_the_bundle_once_and_loads_a_main_script_from_it(tmp_path, monkeypatch):
    main = "import dataclasses\n@dataclasses.dataclass\nclass M:\n    v: int\ndef f(x):\n    return M(x)\n"
    blob = _tar_zst(tmp_path / "b/h1.tar.zst", {"__fg_main__.py": main + "if __name__ == '__main__':\n    raise SystemExit\n"})  # fmt: skip
    monkeypatch.setattr(sys, "path", list(sys.path)), monkeypatch.delitem(sys.modules, "__fg_main__", raising=False)  # fmt: skip
    for _ in range(2):  # the second worker finds it unpacked
        monkeypatch.setenv("FG_BUNDLE", str(blob)), worker.bundle_path()
    assert sys.path[0] == str(tmp_path / "b/h1") and sorted(os.listdir(tmp_path / "b")) == ["h1", "h1.tar.zst"]  # fmt: skip
    out = worker._load("__main__:f").fn(3)
    assert dataclasses.asdict(out) == {"v": 3} and codec.type_tag(type(out)) == "record:__main__:M"
    monkeypatch.setenv("FG_BUNDLE", str(_tar_zst(tmp_path / "b/h2.tar.zst", {"../evil.py": ""})))
    pytest.raises(ValueError, worker.bundle_path).match("outside")
    assert sorted(os.listdir(tmp_path / "b")) == ["h1", "h1.tar.zst", "h2.tar.zst"], "no member escapes; no staging left"  # fmt: skip
