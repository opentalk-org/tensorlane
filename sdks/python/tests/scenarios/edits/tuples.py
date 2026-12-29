"""Edits below a row call that fills several columns, `tuple[A, B]`."""
import random

import tensorlane as tl

from scenarios.streaming.replays import fail_once
from sdk_project import pipeline, finish
from sdk_retry import invoke


def test_an_edit_runs_only_its_rows_of_a_tuple_call(repo):
    # Every row ran again after any edit, so a random result changed too.
    with fail_once() as fails:
        pipeline(repo, """
from "leaf.py" import pair, both
external t: { key id: int, x: int }
let (low, high) = pair(t.x)
let out = both(low.value, high.value)
""", fails + """
from uuid import uuid4

def pair(x: int) -> tuple[str, bytes]:
    if x < 0 and fails(str(x)):
        raise ValueError("boom")
    return f"{x}/{uuid4()}", str(x).encode() * (20_000 if x % 5 == 4 else 1)

def both(low: str, high: bytes) -> str:
    return f"{low}/{high[:9].decode()}/{len(high)}"
""")
        db = tl.connect(repo)
        table = db.table("flow.tlane:t")
        model, seen = {}, {}

        def check(changed, status="succeeded"):
            if status != "succeeded":
                assert "boom" in invoke(repo, "run", "flow.tlane:out", status=1)["error"]
                result = finish(db.runs.latest().retry())
            else:
                result = finish(db.run("flow.tlane:out"))
            # Two outputs of `pair` and one of `both`.
            assert result["completed_rows"] == 3 * len(changed)
            found = db.sql('SELECT value FROM "flow.tlane:out" ORDER BY _pos').all()
            now = {}
            for (i, x), row in zip(sorted(model.items()), found, strict=True):
                text = str(x) * (20_000 if x % 5 == 4 else 1)
                value, token, head, size = row["value"].split("/")
                assert (int(value), head, int(size)) == (x, text[:9], len(text))
                now[i] = token
            assert {i for i, token in now.items() if seen.get(i) != token} == set(changed)
            seen.clear()
            seen.update(now)

        def put(rows, action="upsert"):
            model.update(rows)
            getattr(table, action)([{"id": i, "x": x} for i, x in rows.items()])
            return rows

        # Three blocks. Later edits change one, two and all of them, and grow the last.
        check(put({i: i for i in range(4500)}, "append"))
        check(put({7: 1003}))
        check(put({4500: 9004}, "append"))
        check({**put({3: 2004, 2047: 1, 2048: 2, 4500: 3}), **put({4501: 4, 4502: 5}, "append")})
        check(put({i: 10_000 + i for i in random.Random(3).sample(range(4500), 300)}))
        check(put({i: i for i in range(4503, 8000)}, "append"))
        check(put({5: -6}), "failed")
        assert finish(db.run("flow.tlane:out"))["leases"] == 0
