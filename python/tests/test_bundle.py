import dataclasses
import io
import pathlib
import sys
import tarfile

import blake3
import pyarrow as pa

import fieldgraph as fg
from fieldgraph import codec, worker


class Rt:
    def __init__(self):
        self.runs = []

    def run(self, ir, workers, options, meta, blobs=None):
        self.runs.append((meta, blobs))
        return "job-1"


def test_run_uploads_the_reached_source_and_lockfile_as_one_canonical_tar_zst(module, tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    (tmp_path / "uv.lock").write_text("version = 1\n")
    helper = module("def helper(x):\n    return x + 1\n")
    unused = module("X = 1\n")  # imported by the op's module, so the worker's import needs it
    m = module(
        f"import {helper.__name__}, {unused.__name__}\ndef f(x):\n    return {helper.__name__}.helper(x)\n"
    )
    p = fg.Project("p", None)
    p._rt = rt = Rt()
    t = fg.Table(p, name="t", editable=True)
    t["y"] = fg.op(m.f)(t.x)
    p.run(t.y), p.run(t.y)
    (meta, blobs), again = rt.runs[0], rt.runs[1]
    assert again == (meta, blobs) and list(blobs) == [meta["bundle"]], "one blob, the same bytes each run"
    data = pathlib.Path(blobs[meta["bundle"]]).read_bytes()
    assert blake3.blake3(data).hexdigest() == meta["bundle"]
    with tarfile.open(
        fileobj=io.BytesIO(pa.CompressedInputStream(pa.BufferReader(data), "zstd").read())
    ) as tar:
        members = tar.getmembers()
    names = sorted(f"{x.__name__}.py" for x in (helper, unused, m))
    assert [x.name for x in members] == [*names, "uv.lock"] and {
        (x.mtime, x.uid, x.gid) for x in members
    } == {(0, 0, 0)}


def test_worker_loads_a_main_script_from_the_bundle(tmp_path, monkeypatch):
    (tmp_path / "__fg_main__.py").write_text(
        "import dataclasses\n@dataclasses.dataclass\nclass M:\n    v: int\ndef f(x):\n    return M(x)\n"
        "if __name__ == '__main__':\n    raise SystemExit('the script body does not run')\n"
    )
    monkeypatch.setenv("FG_BUNDLE", str(tmp_path))
    monkeypatch.delitem(sys.modules, "__fg_main__", raising=False)
    worker.bundle_path()
    out = worker._load("__main__:f").fn(3)
    assert dataclasses.asdict(out) == {"v": 3} and codec.type_tag(type(out)) == "record:__main__:M"
    monkeypatch.setattr(sys, "path", [p for p in sys.path if p != str(tmp_path)])
