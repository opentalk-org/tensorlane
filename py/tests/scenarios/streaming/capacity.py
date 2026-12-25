"""Live chains whose steps reserve different shares of the machine."""

import os

import pytest

from sdk_project import pipeline
from sdk_retry import invoke


@pytest.mark.parametrize("shape", ["chain", "temporary"])
def test_a_small_reader_never_starves_its_large_writer(repo, shape):
    # The reader took its quarter CPU first and waited for rows of a writer
    # that waited for the whole machine. Fixed disk and memory keep the CPU the
    # scarcest resource wherever this runs.
    affinity = os.sched_getaffinity(0)
    if len(affinity) < 2:
        pytest.skip("needs two CPUs")
    middle = "temp let second" if shape == "temporary" else "let second"
    pipeline(repo, f"""
from "leaf.py" import inc
let rows = [1, 2, 3]
let first = inc(rows.value)
{middle} = inc(first.value)
let third = inc(second.value)
tune second {{ cpu = 2, disk = 1GB, ram = 512MB }}
tune third {{ cpu = 0.25, disk = 1GB, ram = 512MB }}
""", "def inc(x: int) -> int:\n    return x + 1\n")
    try:
        os.sched_setaffinity(0, sorted(affinity)[:2])
        uid = invoke(repo, "run", "flow.tlane:third", "--detach")["run_id"]
    finally:
        os.sched_setaffinity(0, affinity)
    done = invoke(repo, "wait", uid, "--timeout", "30s")
    assert done["status"] == "succeeded", done
    rows = invoke(repo, "sql", 'SELECT value FROM "flow.tlane:third" ORDER BY _pos')
    assert [r["value"] for r in rows] == [4, 5, 6]
