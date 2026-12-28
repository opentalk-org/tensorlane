"""Tables too large for one grant message, read by another store."""
from copy import copy
import json
import os
import subprocess
from pathlib import Path
import tempfile

COLUMNS = 24
ROWS = 100_000
# Values no other check stores: equal blocks would be reused across tables.
FIRST = 7_000_000
WRITE = f"""
import pyarrow as pa, pyarrow.parquet as pq
columns = {{f"c{{i}}": pa.array(range({FIRST} + i, {FIRST} + i + {ROWS})) for i in range({COLUMNS})}}
pq.write_table(pa.table(columns), "wide.parquet", use_dictionary=False,
               column_encoding="DELTA_BINARY_PACKED")
"""


def pages(client, fixture):
    """Joins and pulls of a foreign table return the rows of every page."""
    program = fixture.checkout / "wide.tlane"
    data = fixture.checkout / "wide.parquet"
    subprocess.run([os.environ["TL_WORKER_PYTHON"], "-I", "-B", "-c", WRITE],
                   check=True, cwd=fixture.checkout, timeout=20)
    fields = ", ".join(f"c{i}: int" for i in range(COLUMNS))
    program.write_text(
        f'type Wide {{ {fields} }}\nlet wide: Wide = parquet("wide.parquet")\nlet one = [1]\n'
    )
    disk = copy(fixture)
    disk.store = fixture.store.parent / "pages"
    disk.params = {}
    local = "--store", disk.store, "--json"
    try:
        fixture.bare("check wide table", "check", "--update-lock", "--codegen")
        hosted = "--store", "default:demo", "--branch", "wide", "--json"
        fixture.succeeded(json.loads(client(*hosted, "run", "wide.tlane:wide")))
        fixture.succeeded(json.loads(client(*local, "run", "wide.tlane:one")))
        client(*local, "fetch", "default:demo", "wide")
        foreign = '"default:demo/wide"."wide.tlane:wide"'
        total = ("SELECT count(*) AS n, count(DISTINCT a._id) AS ids, sum(a.c0) AS low, "
                 f'sum(a.c{COLUMNS - 1}) AS high FROM {foreign} a CROSS JOIN "wide.tlane:one" b')
        low = ROWS * FIRST + ROWS * (ROWS - 1) // 2
        expected = [{"n": ROWS, "ids": ROWS, "low": low, "high": low + ROWS * (COLUMNS - 1)}]
        fixture.wire.cut("wide table published")
        assert json.loads(client(*local, "sql", total)) == expected
        assert fixture.wire.cut("join reads the foreign table directly")
        # A query that stops early leaves no page request behind.
        first = f'SELECT a.c0 FROM {foreign} a CROSS JOIN "wide.tlane:one" b LIMIT 3'
        assert len(json.loads(client(*local, "sql", first))) == 3
        client(*local, "pull", "default:demo", "wide")
        fixture.wire.cut("pull the whole foreign table")
        assert json.loads(client(*local, "sql", total)) == expected
        assert not fixture.wire.cut("the pulled copy is complete offline")
    finally:
        disk.stop(required=False)
        disk.verify_files()
        program.unlink()
        data.unlink()
        fixture.wire.cut("wide table removed")
        fixture.bare("restore lock after wide table", "check", "--update-lock", "--codegen")


def alone(wire, project, binary):
    """Only these checks: `run.py --pages`."""
    from hosted import joined
    with project(wire, retain=True) as fixture, tempfile.TemporaryDirectory() as root:
        with joined(Path(root), str(binary), fixture) as (client, *_):
            pages(client, fixture)
    print("Cross-store page checks passed")
