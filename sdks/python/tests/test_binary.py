"""Which `tl` the client asks for the address of a folder."""

import os
import sys

import pytest
import tensorlane as tl
from tensorlane.sdk.wire import _binary


def program(path, mode=0o755, said=""):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(f"#!/bin/sh\necho '{{\"error\": \"{said}\"}}'\nexit 1\n")
    path.chmod(mode)
    return str(path)


@pytest.fixture
def machine(tmp_path, monkeypatch):
    monkeypatch.delenv("TL_BIN", raising=False)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.setenv("PATH", str(tmp_path / "path"))
    monkeypatch.setattr(sys, "executable", str(tmp_path / "venv/bin/python"))
    return tmp_path


def test_each_place_wins_over_those_after_it(machine, monkeypatch):
    with pytest.raises(FileNotFoundError):
        _binary()
    for place in ("home/.cargo/bin/tl", "home/.local/bin/tl", "path/tl", "venv/bin/tl"):
        made = program(machine / place)
        assert _binary() == made
    monkeypatch.setenv("TL_BIN", "/elsewhere/tl")
    assert _binary() == "/elsewhere/tl"
    monkeypatch.setenv("TL_BIN", "")
    assert _binary() == made


def test_what_cannot_run_is_passed_over(machine):
    program(machine / "venv/bin/tl", 0o644)
    os.makedirs(machine / "path/tl")
    program(machine / "home/.local/bin/tl", 0o644)
    made = program(machine / "home/.cargo/bin/tl")
    assert _binary() == made


def test_an_absent_tl_says_what_to_do(machine):
    with pytest.raises(tl.TensorlaneError, match="could not run tl .* Install it, or connect to an https address"):
        tl.connect(str(machine)).permissions()


def test_a_project_never_supplies_tl(machine, monkeypatch):
    mine = program(machine / "here/tl", said="mine")
    program(machine / "project/tl", said="theirs")
    monkeypatch.chdir(machine / "here")
    monkeypatch.setenv("PATH", os.pathsep.join([".", "", str(machine / "path")]))
    for name in (None, "tl"):
        if name:
            monkeypatch.setenv("TL_BIN", name)
        with pytest.raises(tl.TensorlaneError, match="Install it"):
            tl.connect(str(machine / "project")).permissions()
    monkeypatch.setenv("TL_BIN", "./tl")
    assert _binary() == mine
    with pytest.raises(tl.TensorlaneError, match="mine"):
        tl.connect(str(machine / "project")).permissions()
