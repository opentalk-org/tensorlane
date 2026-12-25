"""Independent row oracle for the isolated launcher fixture in read.rs."""

import csv
import io
import json
from pathlib import Path
import sqlite3
import subprocess
import sys

tl, action, arg = sys.argv[1:]
table = '"pipeline.tlane:rows"'
other = '"pipeline.tlane:other"'


def invoke(*args, error=None):
    call = subprocess.run([tl, *args], capture_output=True, text=True, timeout=15)
    if error is not None:
        assert call.returncode == 1, (call.returncode, call.stdout[:100], call.stderr)
        assert not call.stderr, call.stderr
        body = json.loads(call.stdout)
        # JSON errors carry the message and its typed category (SDK exceptions).
        assert set(body) == {"error", "code"} and body["code"] and error in body["error"], body
        plain = subprocess.run(
            [tl, *args[:-1]], capture_output=True, text=True, timeout=15
        )
        assert args[-1] == "--json" and plain.returncode == 1 and not plain.stdout
        assert plain.stderr == f"error: {body['error']}\n", plain.stderr
    else:
        assert call.returncode == 0 and not call.stderr, call.stderr
    return call.stdout


def sql(text):
    return json.loads(invoke("sql", text, "--json"))


def compare(sign):
    text = f"SELECT n, value FROM {table} ORDER BY n"
    rows = [dict(n=n, value=sign * (3 * n - 11) if n % 13 else None) for n in range(16_385)]
    assert sql(text) == rows
    items = list(csv.DictReader(io.StringIO(invoke("sql", text, "--format", "csv"))))
    assert items == [{k: "" if v is None else str(v) for k, v in r.items()} for r in rows]
    for start, count in [(0, 0), (2047, 3), (8191, 4), (16_383, 7)]:
        assert sql(f"{text} LIMIT {count} OFFSET {start}") == rows[start : start + count]
    assert sql(f"SELECT r.n, o.value FROM {table} r JOIN {other} o ON r.n=o.n WHERE r.n=1") == [
        dict(n=1, value=sign * -40)
    ]


def isolate():
    assert sql(f"SELECT n FROM {table} WHERE n=8") == [{"n": 8}]
    assert sql(f"WITH {other} AS (SELECT 2 AS x) SELECT * FROM {other}") == [{"x": 2}]
    assert sql(f"SELECT '{other}' AS name") == [{"name": other}]
    assert sql(f"EXPLAIN SELECT * FROM {table}")
    assert sql(f"SELECT n FROM {table} WHERE n IN (SELECT n FROM {table} WHERE n=91)") == [{"n": 91}]
    plan = json.loads(invoke("plan", "pipeline.tlane:rows", "--json"))
    assert plan["cached"] == 1 and not plan["stages"]
    for source in [f"{table} FOR VERSION AS OF 'missing'", f'"foreign".{table}']:
        invoke("sql", f"SELECT * FROM {source}", "--json", error="unknown SQL input")
    invoke("sql", f"DELETE FROM {other}", "--json", error="read-only")
    if action == "damaged":
        invoke("sql", f"SELECT n FROM {other}", "--json", error="checksum")
    else:
        assert sql(f"SELECT n FROM {other} WHERE n=8") == [{"n": 8}]


def change_page():
    # The detached process has terminated before either direct catalog edit.
    path = Path(".tensorlane/catalog/catalog.sqlite").resolve(strict=True)
    backup = Path(".tensorlane/fixture.json")
    with sqlite3.connect(path.as_uri() + "?mode=rw", uri=True) as db:
        head = db.execute("SELECT hex(body) FROM branches WHERE id='main'").fetchone()[0]
        if action == "damage":
            pages = [(k, v) for k, v in db.execute("SELECT id,body FROM pages")
                     if arg.encode() in v and json.loads(v).get("node", {}).get("lineage_hash") == arg]
            assert pages
            backup.write_text(json.dumps([head, [(k, v.hex()) for k, v in pages]]))
            changes = [(b"{}", k) for k, _ in pages]
        else:
            original, pages = json.loads(backup.read_text())
            assert original == head
            changes = [(bytes.fromhex(v), k) for k, v in pages]
        assert db.executemany("UPDATE pages SET body=? WHERE id=?", changes).rowcount == len(changes)


if action == "compare":
    compare(int(arg))
elif action in ("intact", "damaged"):
    isolate()
else:
    assert action in ("damage", "restore")
    change_page()
