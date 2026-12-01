import importlib.util
import itertools
import json
import sys
import textwrap
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
KEYS = [json.loads(line) for line in (ROOT / "crates/fg-logic/src/tests/testdata/keys.jsonl").open()]
WIRE = ROOT / "crates/fg-model/src/tests/testdata"
_names = itertools.count()


@pytest.fixture
def module(tmp_path):
    """`module(src)` imports `src` as a fresh project module."""

    def load(src: str):
        path = tmp_path / f"fg_unit_{next(_names)}.py"
        path.write_text(textwrap.dedent(src))
        spec = importlib.util.spec_from_file_location(path.stem, path)
        sys.modules[path.stem] = mod = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(mod)
        return mod

    return load


@pytest.fixture
def package(tmp_path, monkeypatch):
    """An installed package `fakepkg` 1.0, and `lock(version, git=None)` writing a worker lockfile."""
    site, info = tmp_path / "site-packages", tmp_path / "site-packages/fakepkg-1.0.dist-info"
    (site / "fakepkg").mkdir(parents=True), info.mkdir()
    (site / "fakepkg/__init__.py").write_text("def mean(x): return x\ndef total(x): return x\n")
    (
        (info / "METADATA").write_text("Name: fakepkg\nVersion: 1.0\n"),
        (info / "top_level.txt").write_text("fakepkg"),
    )
    monkeypatch.syspath_prepend(str(site))
    monkeypatch.delitem(sys.modules, "fakepkg", raising=False)
    source = {None: '{ registry = "x" }'}

    def lock(version: str, git: str | None = None) -> Path:
        src = source.get(git, f'{{ git = "https://example.com/fakepkg?rev=main#{git}" }}')
        (path := tmp_path / f"uv-{version}-{git}.lock").write_text(
            f'[[package]]\nname = "FakePkg"\nversion = "{version}"\nsource = {src}\n'
        )
        return path

    return site, lock


@pytest.fixture(autouse=True)
def native(monkeypatch):
    """`fieldgraph._native`, or a stand-in holding `PlanningError` and a `view_reads_itself` that finds
    no self-read, where the extension is not loaded."""
    error = type("PlanningError", (ValueError,), {})
    fake = types.SimpleNamespace(PlanningError=error, view_reads_itself=lambda name, sql, params: False)
    monkeypatch.setitem(sys.modules, "fieldgraph._native", sys.modules.get("fieldgraph._native", fake))
    return sys.modules["fieldgraph._native"]
