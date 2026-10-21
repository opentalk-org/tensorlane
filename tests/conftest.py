import importlib
import sys
import textwrap
import uuid

import pytest

import fieldgraph as fg


@pytest.fixture
def p(tmp_path):
    """A test-mode project in a temporary store."""
    return fg.project(f"t{uuid.uuid4().hex[:8]}", store=str(tmp_path / "store"))


@pytest.fixture
def module(tmp_path, monkeypatch):
    """Write Python source to an importable module; calling again rewrites and reloads it."""
    monkeypatch.syspath_prepend(str(tmp_path))
    name = f"m{uuid.uuid4().hex[:8]}"

    def write(source: str):
        (tmp_path / f"{name}.py").write_text(textwrap.dedent(source))
        importlib.invalidate_caches()
        if name in sys.modules:
            return importlib.reload(sys.modules[name])
        return importlib.import_module(name)

    return write


def rows(p, sql, params=None):
    return p.sql(sql, params).to_pylist()


def progress(job):
    return {r["op"]: r for r in job.progress().to_pylist()}
