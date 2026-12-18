"""Incremental relational work follows semantic rows and projected fields."""

import tensorlane as tl
from sdk_project import pipeline, repo


def test_projected_sql_changes_across_rename_and_expression(repo):
    pipeline(repo, """
external records: { key id: int, x: int, label: str }
let renamed = sql`SELECT x AS y FROM ${records}`
let answer = sql`SELECT y * y AS z FROM ${renamed}`
""")
    source = tl.open(f"{repo}:flow.tlane:records")
    answer = tl.open(f"{repo}:flow.tlane:answer")
    data = [dict(id=i, x=i-2, label="same") for i in range(7)]
    source.append(data)

    def verify(expected_rows):
        goal = answer.plan()
        observed = answer.run(plan=goal["plan_hash"])
        identities = source.sql('SELECT _pos,_id FROM "flow.tlane:records" ORDER BY _pos')
        rows = answer.sql('SELECT _pos,_id,z FROM "flow.tlane:answer" ORDER BY _pos')
        assert rows == [dict(row, z=record["x"]**2) for row, record in zip(identities, data, strict=True)]
        assert observed["completed_rows"] == expected_rows
        assert answer.plan()["stages"] == []

    verify(14)
    verify(0)
    data[2]["label"] = "untouched"
    source.upsert(data[2])
    verify(0)
    data[1]["x"] = 17
    source.upsert(data[1])
    verify(2)
    data[0]["x"] = 2
    data[5]["x"] = -11
    source.upsert([data[0], data[5]])
    verify(4)
    data.append(dict(id=7, x=11, label="last"))
    source.append(data[-1])
    verify(2)
    verify(0)


def test_equal_projected_values_stop_propagation(repo):
    pipeline(repo, """
external records: { key id: int, x: int }
let square = sql`SELECT x * x AS y FROM ${records}`
let answer = sql`SELECT y AS z FROM ${square}`
""")
    source = tl.open(f"{repo}:flow.tlane:records")
    answer = tl.open(f"{repo}:flow.tlane:answer")
    source.append([dict(id=i, x=i-2) for i in range(7)])
    select = 'SELECT _pos,_id,z FROM "flow.tlane:answer" ORDER BY _pos'
    assert answer.run()["completed_rows"] == 14
    prior = answer.sql(select)
    source.upsert(dict(id=0, x=2))
    result = answer.run()
    assert answer.sql(select) == prior
    assert (result["completed_rows"], result["leases"]) == (1, 1)


def test_multiple_sql_projection_pages_and_allocated_positions(repo):
    pipeline(repo, """
external records: { key id: int, x: int }
let out = sql`SELECT x * 3 + id AS y, id FROM ${records}`
""")
    source = tl.open(f"{repo}:flow.tlane:records")
    answer = tl.open(f"{repo}:flow.tlane:out")
    data = [dict(id=i, x=i % 11) for i in range(2052)]
    source.append(data)

    def verify(expected_rows):
        assert answer.run()["completed_rows"] == expected_rows
        ordered = ' ORDER BY _pos'
        source_rows = source.sql('SELECT _pos, _id, id, x FROM "flow.tlane:records"' + ordered)
        rows = answer.sql('SELECT _pos, _id, id, y FROM "flow.tlane:out"' + ordered)
        assert rows == [
            dict(_id=r["_id"], _pos=r["_pos"], id=r["id"], y=r["x"] * 3 + r["id"]) for r in source_rows
        ]
        assert answer.run()["leases"] == 0

    verify(len(data))
    for index in (0, 2047, 2051):
        data[index]["x"] += 1
    source.upsert([data[i] for i in (0, 2047, 2051)])
    verify(3)
    source.delete([{"id": 0}])
    verify(2051)
    source.upsert(dict(id=2051, x=-99))
    verify(1)


def test_filter_changes_do_not_use_output_ordinals_as_input_ordinals(repo):
    pipeline(repo, """
external records: { key id: int, x: int }
let out = sql`SELECT x * 3 AS y FROM ${records} WHERE x > 0`
""")
    source = tl.open(f"{repo}:flow.tlane:records")
    answer = tl.open(f"{repo}:flow.tlane:out")
    data = [dict(id=i, x=i % 4 - 1) for i in range(10)]
    source.append(data)

    def verify():
        answer.run()
        ordered = ' ORDER BY _pos'
        inputs = source.sql('SELECT _pos, _id, x FROM "flow.tlane:records"' + ordered)
        rows = answer.sql('SELECT _pos, _id, y FROM "flow.tlane:out"' + ordered)
        expected = [r for r in inputs if r["x"] > 0]
        assert rows == [dict(_pos=r["_pos"], _id=r["_id"], y=r["x"] * 3) for r in expected]
        assert answer.run()["leases"] == 0

    verify()
    source.upsert([dict(id=0, x=42), dict(id=7, x=0)])
    verify()
    source.append([dict(id=10, x=3), dict(id=11, x=-4)])
    verify()


def test_projected_sql_masks_narrow_at_each_frontier(repo):
    from sdk_retry import invoke

    pipeline(repo, """
external records: { key id: int, x: int, y: int, z: int, label: str }
let mapped = sql`SELECT x * x AS mx, y * 3 AS my, z + 1 AS mz FROM ${records}`
let single = sql`SELECT mx + 5 AS a FROM ${mapped}`
let paired = sql`SELECT mx + my AS b FROM ${mapped}`
""")
    raw = tl.open(f"{repo}:flow.tlane:records")
    data = [dict(id=i, x=i-19, y=i%5, z=2*i, label="same") for i in range(4103)]
    raw.append(data)

    def verify(expected_rows, expected_leases):
        def read(name, fields):
            return raw.sql(f'SELECT _pos, _id, {fields} FROM "flow.tlane:{name}" ORDER BY _pos')

        args = ("run", "flow.tlane", "single", "paired")
        result = invoke(repo, *args)
        assert result["status"] == "succeeded"
        origin = read("records", "id, x, y, z, label")
        assert origin == [dict(row, _pos=row["id"], _id=actual["_id"])
                          for row, actual in zip(data, origin, strict=True)]
        keys = [dict(_pos=r["_pos"], _id=r["_id"]) for r in origin]
        assert read("mapped", "mx, my, mz") == [
            dict(k, mx=r["x"]**2, my=r["y"]*3, mz=r["z"]+1) for k, r in zip(keys, data, strict=True)
        ]
        assert read("single", "a") == [dict(k, a=r["x"]**2+5) for k, r in zip(keys, data, strict=True)]
        assert read("paired", "b") == [
            dict(k, b=r["x"]**2+r["y"]*3) for k, r in zip(keys, data, strict=True)
        ]
        assert (result["completed_rows"], result["leases"]) == (expected_rows, expected_leases)
        hit = invoke(repo, *args)
        assert hit["leases"] == hit["completed_rows"] == 0

    verify(3*len(data), 3)
    # Verify live offsets in blocks with holes, including a changed last
    # position whose projected value stays equal.
    raw.delete([{"id": 0}, {"id": 2048}])
    data = [d for d in data if d["id"] not in (0, 2048)]
    verify(3*len(data), 3)
    for x, y, z, equal, label in [(1, 2049, 4096, 4102, 4095), (2051, 2052, 2053, 2054, 2055)]:
        by_id = {row["id"]: row for row in data}
        by_id[x]["x"] += 1
        by_id[y]["y"] -= 9
        by_id[z]["z"] += 2
        by_id[equal]["x"] *= -1
        by_id[label]["label"] = "unused"
        raw.upsert([by_id[i] for i in (label, equal, z, y, x)])
        # Four projected source rows, one changed square, two changed pairs.
        verify(4 + 1 + 2, 6 if x == 1 else 3)


def test_filter_changes_compact_survivors_and_stop_equal_rows(repo):
    pipeline(repo, """
external records: { key id: int, x: int, flag: int }
let kept = sql`SELECT x * 3 AS y FROM ${records} WHERE flag > 0`
let answer = sql`SELECT y+1 AS z FROM ${kept}`
""")
    raw = tl.open(f"{repo}:flow.tlane:records")
    answer = tl.open(f"{repo}:flow.tlane:answer")
    data = [dict(id=i, x=i % 5, flag=1) for i in range(2051)]
    raw.append(data)
    raw.delete([dict(id=i) for i in (0, 2048)])
    identities = raw.sql('SELECT _pos,_id FROM "flow.tlane:records" ORDER BY _pos')
    assert [r["_pos"] for r in identities] == [i for i in range(2051) if i not in (0, 2048)]

    def verify(expected_rows, expected_leases):
        job = answer.run()
        kept = [r for r in identities if data[r["_pos"]]["flag"] > 0]
        rows = answer.sql('SELECT _pos,_id,z FROM "flow.tlane:answer" ORDER BY _pos')
        assert rows == [dict(key, z=data[key["_pos"]]["x"]*3+1) for key in kept]
        assert (job["completed_rows"], job["leases"]) == (expected_rows, expected_leases)
        hit = answer.run()
        assert hit["leases"] == hit["completed_rows"] == 0

    verify(4098, 2)
    for i, flag, expected_rows, leases in [
        (1, 2, 1, 1),       # true remains true
        (1, -1, 2048, 2),   # drop the first row and trim the final block
        (1, 0, 0, 1),       # false remains false
        (1, 1, 2050, 2),    # re-enter with the original identity
    ]:
        data[i]["flag"] = flag
        raw.upsert(data[i])
        verify(expected_rows, leases)
    data[-1]["x"] = 82
    raw.upsert(data[-1])
    verify(2, 2)


def test_one_filter_input_page_can_change_two_output_pages(repo):
    from sdk_retry import invoke

    pipeline(repo, """
external records: { key id: int, x: int, y: int, label: int }
let kept = sql`SELECT x, y FROM ${records} WHERE id > 0`
let first = sql`SELECT x AS a FROM ${kept}`
let second = sql`SELECT y AS b FROM ${kept}`
""")
    raw = tl.open(f"{repo}:flow.tlane:records")
    data = [dict(id=i, x=i%7, y=i%3, label=0) for i in range(2053)]
    raw.append(data)
    raw.delete([dict(id=17)])
    args = ("run", "flow.tlane", "first", "second")
    assert invoke(repo, *args)["completed_rows"] == 3*2051
    keys = raw.sql('SELECT _pos,_id FROM "flow.tlane:records" WHERE id > 0 ORDER BY _pos')
    assert [r["_pos"] for r in keys] == [i for i in range(1, 2053) if i != 17]
    changes = {1:"x", 2048:"x", 2049:"y", 2051:"y", 2050:"label"}
    for i, field in changes.items():
        data[i][field] += 9
    raw.upsert([data[i] for i in reversed(changes)])
    result = invoke(repo, *args)
    for name, field, output in [("first", "x", "a"), ("second", "y", "b")]:
        rows = raw.sql(f'SELECT _pos, _id, {output} FROM "flow.tlane:{name}" ORDER BY _pos')
        assert rows == [dict(key, **{output:data[key["_pos"]][field]}) for key in keys]
    # Two source blocks. Both x changes land in one survivor block.
    # The y changes straddle the cut at survivor position 2048.
    assert (result["completed_rows"], result["leases"]) == (8, 5)
    assert invoke(repo, *args)["leases"] == 0
