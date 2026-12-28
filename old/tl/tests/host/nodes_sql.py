"""Joined SQL placement, pruning and immutable cross-version reads."""
import json
from pathlib import Path
import threading


def clear_residency(homes):
    for root in homes:
        for index in Path(root).rglob("residency"):
            for entry in index.iterdir() if index.is_dir() else ():
                entry.unlink()


def partitioned_sql(client, project, branch, version, homes=()):
    many = json.loads(client(*branch, "run", "gates.tlane:many", "--json"))
    project.succeeded(many)
    project.wire.cut("joined SQL input")
    # Each query lane reads one block at a time. Hold each read until the
    # other node independently asks for its own signed object.
    both = threading.Barrier(2, timeout=5)
    backend = project.wire.app

    def hold(env, done):
        if env["REQUEST_METHOD"] == "GET":
            both.wait()
        return backend(env, done)

    sql = 'SELECT _pos, value * 3 AS v FROM "gates.tlane:many" WHERE _pos >= 2047'
    project.wire.app = hold
    try:
        rows = json.loads(client(*branch, "sql", sql, "--json"))
    finally:
        project.wire.app = backend
    reads = project.wire.cut("partitioned joined SQL")
    # The two blocks may share one uploaded object: each node reads its own range.
    assert len(reads) == 2 and len({(r["path"], r["range"]) for r in reads}) == 2 and not both.broken, reads
    assert rows == [{"_pos": i, "v": i * 3} for i in range(2047, 2051)]
    # A cached input has no live subscriber. Each half of a stored
    # projection, filter or grouped range must proceed while the other object's GET is held open.
    for target, start, scale in (("triple", 0, 3), ("tail", 2047, 1), ("groups", 0, 1)):
        # Demand-based `auto` disk caching admits blocks on a second read; clear
        # the disposable worker cache so each barrier phase tests cold R2 reads.
        clear_residency(homes)
        project.wire.app = hold
        try:
            job = json.loads(client(*branch, "run", f"gates.tlane:{target}", "--json"))
        finally:
            project.wire.app = backend
        project.succeeded(job)
        requests = project.wire.cut("distributed pipeline SQL")
        assert sum(r["method"] == "GET" for r in requests) == 2 and not both.broken, requests
        stored = f'SELECT _pos, v FROM "gates.tlane:{target}" ORDER BY _pos'
        assert json.loads(client(*branch, "sql", stored, "--json")) == [
            dict(_pos=i, v=i * scale) for i in range(start, 2051)]
        project.wire.cut("read stored projection")
    # An empty first partition still owns the schema, never an early EOF.
    clear_residency(homes)
    empty = sql.replace("_pos >= 2047", "value + 0 >= 2048")
    assert json.loads(client(*branch, "sql", empty, "--json")) == rows[1:]
    assert len(project.wire.cut("empty first SQL partition")) == 2
    clear_residency(homes)
    prunable = sql.replace("_pos >= 2047", "value >= 2048")
    assert json.loads(client(*branch, "sql", prunable, "--json")) == rows[1:]
    scan, = project.wire.cut("integer statistics prune one full block")
    assert scan["method"] == "GET" and scan["status"] == 206
    absent = sql.replace("_pos >= 2047", "value < -3")
    assert json.loads(client(*branch, "sql", absent, "--json")) == []
    assert project.wire.cut("prune all blocks") == []
    clear_residency(homes)
    assert json.loads(client(*branch, "sql", sql.replace("2047", "2048"), "--json")) == rows[1:]
    pruned, = project.wire.cut("position-pruned SQL")
    assert pruned["method"] == "GET" and pruned["status"] == 206
    ordered = sql + " ORDER BY _pos DESC LIMIT 1"
    assert json.loads(client(*branch, "sql", ordered, "--json")) == rows[-1:]
    project.wire.cut("empty and ordered SQL partitions")
    # A grouped query divides only at non-overlapping key intervals. Each node
    # reads one block, holds the other's GET open and returns complete groups.
    clear_residency(homes)
    grouped = 'SELECT value, COUNT(*) AS n FROM "gates.tlane:many" WHERE value % 1024 = 1 GROUP BY value'
    project.wire.app = hold
    try:
        groups = json.loads(client(*branch, "sql", grouped, "--json"))
    finally:
        project.wire.app = backend
    assert sorted(groups, key=lambda row: row["value"]) == [dict(value=v, n=1) for v in (1, 1025, 2049)]
    reads = project.wire.cut("grouped SQL key intervals")
    # The two blocks may share one uploaded object: each node reads its own range.
    assert len(reads) == 2 and len({(r["path"], r["range"]) for r in reads}) == 2 and not both.broken, reads
    join = f"""
        SELECT l.value AS k, r.value AS m FROM "gates.tlane:many" l
        LEFT JOIN "gates.tlane:joined" FOR VERSION AS OF '{version}' r ON l.value = r.value
        WHERE l.value IN (37, 41, 2049)
    """
    pairs = json.loads(client(*branch, "sql", join, "--json"))
    assert sorted(pairs, key=lambda row: row["k"]) == [
        {"k": 37, "m": 37}, {"k": 41, "m": 41}, {"k": 2049, "m": None},
    ]
    # A block is one range of an object that may hold several blocks.
    ranges = [(read["path"], read["range"]) for read in project.wire.cut("joined SQL broadcast")]
    assert all(ranges.count((block["path"], block["range"])) == 1 for block in reads), ranges
    assert {ranges.count(block) for block in ranges} == {1, 2}, ranges

    # Seventeen right-side blocks exceed the broadcast limit. Neither side
    # should be read twice and no intermediate payload should reach storage.
    project.succeeded(json.loads(client(*branch, "run", "gates.tlane:wide", "--json")))
    writes = [r["method"] for r in project.wire.cut("joined SQL shuffle input")]
    # The 17 blocks travel in shared uploads, each verified once.
    assert 1 <= writes.count("PUT") <= 17 and writes.count("PUT") == writes.count("HEAD"), writes
    join = f"""
        SELECT l.value AS k, r._pos AS position
        FROM "gates.tlane:many" FOR VERSION AS OF '{many["commit"]}' l
        INNER JOIN "gates.tlane:wide" r ON l.value = r.value
        WHERE l.value IN (1, 2, 2049)
    """
    pairs = json.loads(client(*branch, "sql", join, "--json"))
    assert sorted((row["k"], row["position"]) for row in pairs) == [
        (1, 0), (1, 32768), (2, 1), (2, 32769), (2049, 2048)
    ]
    reads = project.wire.cut("joined SQL hash shuffle")
    assert len(reads) == 19 and all(r["method"] == "GET" for r in reads)
    assert len({(r["path"], r["range"]) for r in reads}) == 19
