"""Several projects in one Git repository. Run with the worker environment."""
import os
from pathlib import Path
import shutil
import subprocess

import pytest

from sdk_retry import invoke

LEAF = """
def double(x: int) -> int:
    return x * 2
"""


def git(root, *args):
    return subprocess.run(["git", *args], cwd=root, check=True, capture_output=True, text=True).stdout.strip()


def check(project):
    subprocess.run([os.environ["TL_BIN"], "check", "--codegen", "--update-lock"], cwd=project, check=True)


@pytest.fixture
def mono(tmp_path, monkeypatch):
    root = Path(__file__).resolve().parents[3]
    binary = os.environ.get("TL_BIN") or root / "target/debug/tl"
    monkeypatch.setenv("TL_BIN", str(binary))
    monkeypatch.delenv("TL_STORE", raising=False)
    monkeypatch.delenv("TL_BRANCH", raising=False)
    path = tmp_path / "mono"
    subprocess.run(["git", "init", "-q", "-b", "main", path], check=True)
    git(path, "config", "user.name", "Test")
    git(path, "config", "user.email", "test@example.invalid")
    for name, value in (("a", 1), ("b", 5)):
        project = path / "services" / name
        project.mkdir(parents=True)
        subprocess.run([binary, "init", "."], cwd=project, check=True)
        (project / "leaf.py").write_text(LEAF)
        (project / "flow.tlane").write_text(
            f'from "leaf.py" import double\nlet rows = [{value}, {value + 1}]\nlet out = double(rows.value)\n')
        check(project)
    (path / "docs").mkdir()
    (path / "docs/notes.md").write_text("unrelated")
    git(path, "add", "-A")
    git(path, "commit", "-qm", "two projects")
    return path


def dirty(mono, run):
    """The provenance a run commit records for its snapshot."""
    message = git(mono, "cat-file", "commit", run["git_sha"])
    assert "Tensorlane-Dirty: " in message, message
    return "Tensorlane-Dirty: true" in message


def values(project, table="out"):
    return [r["value"] for r in invoke(project, "sql", f'SELECT value FROM "flow.tlane:{table}" ORDER BY _pos')]


def test_monorepo_projects_run_independently(mono):
    a, b = mono / "services/a", mono / "services/b"
    assert not (mono / "tl.toml").exists() and not (mono / ".tensorlane").exists()
    first = invoke(a, "run", "flow.tlane:out")
    assert first["status"] == "succeeded" and not dirty(mono, first), first
    assert values(a) == [2, 4]
    assert (a / ".tensorlane").is_dir() and not (b / ".tensorlane").exists()
    # The run commit holds the project alone, rooted at the project.
    listed = git(mono, "ls-tree", "-r", "--name-only", "--full-tree", first["git_sha"]).splitlines()
    assert "flow.tlane" in listed and "tl.toml" in listed
    assert not any(name.startswith(("services/", "docs/")) for name in listed), listed

    other = invoke(b, "run", "flow.tlane:out")
    assert other["status"] == "succeeded" and values(b) == [10, 12]
    assert other["git_sha"] != first["git_sha"]
    # Commits and edits outside a project neither dirty nor recompute it.
    (mono / "docs/notes.md").write_text("edited")
    (b / "flow.tlane").write_text((b / "flow.tlane").read_text().replace("[5, 6]", "[7, 8]"))
    again = invoke(a, "run", "flow.tlane:out")
    assert again["leases"] == 0 and not dirty(mono, again), again
    git(mono, "add", "-A")
    git(mono, "commit", "-qm", "elsewhere")
    again = invoke(a, "run", "flow.tlane:out")
    assert again["leases"] == 0 and not dirty(mono, again), again
    # The new base names the new commit and has the project's unchanged tree.
    base = lambda run: git(mono, "rev-parse", run["git_sha"] + "^")
    assert base(again) != base(first)
    assert git(mono, "rev-parse", base(again) + "^{tree}") == git(mono, "rev-parse", "HEAD:services/a")
    assert git(mono, "rev-list", "--count", again["git_sha"]) == "2"
    assert values(b) == [10, 12] and invoke(b, "run", "flow.tlane:out")["status"] == "succeeded"
    assert values(b) == [14, 16]
    # An edit inside the project is that project's dirty run.
    (a / "flow.tlane").write_text((a / "flow.tlane").read_text().replace("[1, 2]", "[1, 3]"))
    edited = invoke(a, "run", "flow.tlane:out")
    assert dirty(mono, edited) and values(a) == [2, 6]


def test_monorepo_mount_and_nesting(mono):
    a = mono / "services/a"
    shared = mono / "libs/shared"
    shared.mkdir(parents=True)
    (shared / "scale.py").write_text("def triple(x: int) -> int:\n    return x * 3\n")
    (a / "tl.toml").write_text((a / "tl.toml").read_text() + '\n[deps]\nshared = { path = "../../libs/shared" }\n')
    (a / "flow.tlane").write_text(
        'from "@shared/scale.py" import triple\nlet rows = [1, 2]\nlet out = triple(rows.value)\n')
    check(a)
    git(mono, "add", "-A")
    git(mono, "commit", "-qm", "mount")
    run = invoke(a, "run", "flow.tlane:out")
    assert run["status"] == "succeeded" and not dirty(mono, run), run
    assert values(a) == [3, 6]
    listed = git(mono, "ls-tree", "-r", "--name-only", "--full-tree", run["git_sha"]).splitlines()
    assert "@shared/scale.py" in listed, listed
    # An edit under the mount is this project's change.
    (shared / "scale.py").write_text("def triple(x: int) -> int:\n    return x * 30\n")
    changed = invoke(a, "run", "flow.tlane:out")
    assert dirty(mono, changed) and changed["leases"] >= 1, changed
    assert values(a) == [30, 60]

    # A project never contains another.
    inner = a / "tools/inner"
    inner.mkdir(parents=True)
    (inner / "tl.toml").write_text("")
    proc = subprocess.run([os.environ["TL_BIN"], "check"], cwd=a, capture_output=True, text=True)
    assert proc.returncode != 0 and "nested project" in proc.stderr and "tools/inner/tl.toml" in proc.stderr
    shutil.rmtree(a / "tools")
    proc = subprocess.run([os.environ["TL_BIN"], "init", "."], cwd=mono, capture_output=True, text=True)
    assert proc.returncode != 0 and "services/a/tl.toml" in proc.stderr, proc.stderr
    assert not (mono / "tl.toml").exists()
