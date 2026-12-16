"""Use the JSON catalog and actual data-object tree for the 100-run soak."""

from contextlib import contextmanager, ExitStack
from pathlib import Path

import pytest

from adapter import Project, PIPELINE
from fixture import project


def catalog(path):
    return sum(f.stat().st_size for f in path.rglob("*.json"))


def objects(path):
    return sum(1 for name in ("blobs", "data", "cache") for f in (path / name).rglob("*") if f.is_file())


@contextmanager
def run_fixture(module):
    from test_rtt import OPS_SRC

    def open_project(name, store):
        ops = OPS_SRC.replace("x + 1", "x * 2")
        cli = resources.enter_context(project(None, None, PIPELINE, ops))
        Path(store).symlink_to(cli.repo / ".tensorlane", target_is_directory=True)
        client = Project(cli, name)
        client._conn = resources
        return client

    with pytest.MonkeyPatch.context() as mp, ExitStack() as resources:
        mp.setitem(vars(module.fg), "project", open_project)
        mp.setattr(module, "catalog_bytes", catalog)
        mp.setattr(module, "objects", objects)
        yield
