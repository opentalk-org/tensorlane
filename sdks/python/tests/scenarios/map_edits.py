"""Map invalidation, allocation gaps and edit propagation through the client."""

import pytest

import tensorlane as tl
from sdk_project import edit_maps, pipeline, finish


def test_cell_edit_propagates_only_changed_results_across_three_maps(repo):
    db, source = edit_maps(repo)
    data = [dict(id=i, x=i-2, label="same") for i in range(7)]
    source.append(data)
    ids = db.sql('select _id, _pos from "flow.tlane:records" order by _pos').all()
    revisions = set()

    def compare(count, leases):
        result = finish(db.run("flow.tlane:answer"))
        assert (result["completed_rows"], result["leases"]) == (count, leases)
        assert result["git_sha"] not in revisions
        revisions.add(result["git_sha"])
        rows = db.sql('select _id, _pos, value from "flow.tlane:answer" order by _pos').all()
        assert rows == [dict(row, value=abs(record["x"])+14)
                        for row, record in zip(ids, data, strict=True)]
        assert db.plan("flow.tlane:answer")["stages"] == []

    compare(21, 3)
    compare(0, 0)
    data[2]["label"] = "different"
    source.upsert(data[2])
    compare(0, 0)
    data[0]["x"] = 2
    source.upsert(data[0])
    compare(1, 1)
    data[3]["x"] = 77
    source.upsert(data[3])
    compare(3, 3)
    data[0]["x"] = -2
    data[5]["x"] = -11
    source.upsert([data[0], data[5]])
    compare(4, 3)
    compare(0, 0)


@pytest.mark.parametrize("prefix", [4, 2048, 2052])
def test_appended_map_tail_preserves_existing_ids_and_allocation_gaps(repo, prefix):
    pipeline(repo, """
from "leaf.py" import shift
external records: { key id: int, x: int }
let m = shift(records.x)
let answer = shift(m.value)
""", """
def shift(x: int) -> int:
    return x + 7
""")
    db = tl.connect(repo)
    source = db.table("flow.tlane:records")
    data = [dict(id=i, x=i-2) for i in range(prefix+1)]
    source.append(data)
    original = db.sql('select _id from "flow.tlane:records" order by _pos').all()
    source.delete({"id": data.pop()["id"]})
    known = [row["_id"] for row in original]

    def compare(count):
        result = finish(db.run("flow.tlane:answer"))
        assert (result["state"], result["completed_rows"], result["leases"]) == (
            "succeeded", count * 2, 2 if count else 0)
        inputs = db.sql('select _id, _pos from "flow.tlane:records" order by _pos').all()
        ids = [row["_id"] for row in inputs]
        assert ids[:prefix] == known[:prefix]
        assert known[prefix] not in ids
        assert [row["_pos"] for row in inputs] == [i + (i >= prefix) for i in range(len(data))]
        assert len(set(ids)) == len(data)
        for name, add in (("m", 7), ("answer", 14)):
            rows = db.sql(f'select _id, _pos, value from "flow.tlane:{name}" order by _pos').all()
            assert rows == [dict(_id=ids[i], _pos=i + (i >= prefix), value=row["x"]+add)
                            for i, row in enumerate(data)]
        assert db.plan("flow.tlane:answer")["stages"] == []
        return ids

    compare(prefix)
    data.extend([dict(id=prefix+8, x=9), dict(id=prefix+10, x=2)])
    source.append(data[-2:])
    ids = compare(2)
    assert compare(0) == ids
    data.append(dict(id=prefix+19, x=9))
    source.upsert(data[-1])
    next_ids = compare(1)
    assert next_ids[:-1] == ids
    data[prefix]["x"] = 91
    source.upsert(data[prefix])
    assert compare(1) == next_ids
    assert compare(0) == next_ids


def test_mixed_upsert_and_multiple_appends_do_exact_work(repo):
    db, source = edit_maps(repo)
    data = [dict(id=i, x=i+2, label="same") for i in range(9)]
    source.append(data)

    def verify(expected):
        result = finish(db.run("flow.tlane:answer"))
        assert result["completed_rows"] == expected
        inputs = db.sql('select _id, _pos from "flow.tlane:records" order by _pos').all()
        for name, add in (("m", 0), ("n", 7), ("answer", 14)):
            rows = db.sql(f'select _id, _pos, value from "flow.tlane:{name}" order by _pos').all()
            assert rows == [dict(meta, value=abs(row["x"])+add)
                            for meta, row in zip(inputs, data, strict=True)]
        assert db.plan("flow.tlane:answer")["stages"] == []

    verify(27)
    for i in [31, 32]:
        data.append(dict(id=i, x=42, label="new"))
        source.append(data[-1])
    verify(6)
    data[2]["x"] *= -1
    data[0]["x"] += 4
    data.append(dict(id=33, x=-70, label="last"))
    source.upsert([data[0], data[2], data[-1]])
    verify(7)
    data[4]["x"] = 121
    data[-1]["x"] *= -1
    source.upsert([data[4], data[-1]])
    verify(4)
    verify(0)


def test_live_chain_follows_partial_parent_blocks_after_a_middle_delete(repo):
    # Deleting a middle row leaves records cut as 2047, 2048 and 1 rows. A map
    # of a still-streaming map packs full blocks, so it must be re-cut to its
    # parent's partial blocks before the strict live-layout check.
    pipeline(repo, """
from "leaf.py" import shift
external records: { key id: int, x: int }
let m = shift(records.x)
let answer = shift(m.value)
""", """
def shift(x: int) -> int:
    return x + 7
""")
    db = tl.connect(repo)
    source = db.table("flow.tlane:records")
    data = [dict(id=i, x=i % 97) for i in range(4097)]
    source.append(data)
    source.delete({"id": 5})
    del data[5]
    for expected in (2 * len(data), 0):
        result = finish(db.run("flow.tlane:answer"))
        assert (result["state"], result["completed_rows"]) == ("succeeded", expected)
        inputs = db.sql('select _id, _pos from "flow.tlane:records" order by _pos').all()
        for name, add in (("m", 7), ("answer", 14)):
            rows = db.sql(f'select _id, _pos, value from "flow.tlane:{name}" order by _pos').all()
            assert rows == [dict(meta, value=row["x"] + add)
                            for meta, row in zip(inputs, data, strict=True)]
        assert db.plan("flow.tlane:answer")["stages"] == []
