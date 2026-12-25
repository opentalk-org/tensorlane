"""Accepted edit counts and branch atomicity through the local owner."""
import json

import pytest
import tensorlane as tl
from sdk_project import pipeline


def test_edits_require_bound_repo_relative_table(repo):
    db = tl.connect(repo)
    for address in ("../pipeline.tlane:records", "/pipeline.tlane:records", "pipeline.tlane", ""):
        with pytest.raises(tl.TensorlaneError):
            db.table(address).append([{"id": 1}])


def test_editable_table_roundtrip_and_reject_derived_edits(repo):
    from sdk_retry import invoke

    def accepted(receipt, count):
        assert type(receipt["rows"]) is int
        assert receipt == {"rows": count, "commit": invoke(repo, "branch")[0]["commit"]}

    def command(action, row):
        receipt = invoke(repo, "edit", records.address, action, stdin=json.dumps(row))
        return {"rows": receipt["rows"], "commit": receipt["commit_id"]}

    pipeline(repo, """
type Entry {
  key id: str
  text: str
}
external records: Entry
let fixed = [1, 2]
""")
    db = tl.connect(repo)
    records = db.table("flow.tlane:records")
    accepted(records.append([{"id": "a", "text": "first"}, {"id": "b", "text": "second"}]), 2)
    query = 'select id, text from "flow.tlane:records" order by id'
    assert db.sql(query).all() == [{"id": "a", "text": "first"}, {"id": "b", "text": "second"}]
    accepted(command("upsert", {"id": "b", "text": "updated"}), 1)
    accepted(command("delete", {"id": "a"}), 1)
    accepted(records.upsert({"id": "b", "text": "updated"}), 1)
    accepted(records.delete([{"id": "a"}, {"id": "absent"}]), 2)
    assert db.sql(query).all() == [{"id": "b", "text": "updated"}]
    before = invoke(repo, "branch")
    with pytest.raises(tl.TensorlaneError, match="duplicate"):
        records.append({"id": "b", "text": "again"})
    with pytest.raises(tl.TensorlaneError, match="duplicate"):
        records.upsert([{"id": "b", "text": "x"}, {"id": "b", "text": "y"}])
    with pytest.raises(tl.TensorlaneError, match="duplicate"):
        records.delete([{"id": "b"}, {"id": "b"}])
    assert invoke(repo, "branch") == before
    assert db.sql(query).all() == [{"id": "b", "text": "updated"}]
    with pytest.raises(tl.TensorlaneError, match="editable"):
        db.table("flow.tlane:fixed").append({"value": 2})


def test_edit_receipt_spans_decoded_batches_and_requires_publication(repo):
    from itertools import chain
    from sdk_retry import invoke

    pipeline(repo, "external records: { value: int }")
    db = tl.connect(repo)
    records = db.table("flow.tlane:records")
    receipt = records.append({"value": i} for i in range(100_001))
    before = invoke(repo, "branch")
    assert receipt == {"rows": 100_001, "commit": before[0]["commit"]}
    with pytest.raises(tl.TensorlaneError, match="malformed edit row") as failed:
        records.append(chain(({"value": i} for i in range(100_000)), [{"value": "bad"}]))
    assert not {"commit", "rows"}.intersection(vars(failed.value))
    assert invoke(repo, "branch") == before
    assert db.sql('select count(*) as n from "flow.tlane:records"').all() == [{"n": 100_001}]


@pytest.mark.parametrize("key", ["", "key"])
def test_edit_by_id_preserves_sparse_membership(repo, key):
    pipeline(repo, f"external records: {{ {key} number: int, label: str }}")
    db = tl.connect(repo)
    records = db.table("flow.tlane:records")
    records.append(dict(number=i, label=str(i)) for i in range(4))
    query = 'SELECT _pos, _id, number, label FROM "flow.tlane:records" ORDER BY _pos'
    a, b, c, d = db.sql(query).all()
    removed = {"_id": b["_id"]}
    assert records.edit("DeleteId", removed)["rows"] == 1
    assert records.edit("DeleteId", removed)["rows"] == 1
    change = dict(_id=c["_id"], number=2, label="updated")
    assert records.edit("UpsertId", change)["rows"] == 1
    expected = [a, dict(c, label="updated"), d]
    assert db.sql(query).all() == expected
    with pytest.raises(tl.TensorlaneError, match="unknown or deleted"):
        records.edit("UpsertId", dict(change, **removed))
    with pytest.raises(tl.TensorlaneError, match="duplicate"):
        records.edit("DeleteId", [{"_id": a["_id"]}] * 2)
    if key:
        with pytest.raises(tl.TensorlaneError, match="key"):
            records.edit("UpsertId", dict(change, number=3))
    assert db.sql(query).all() == expected
    records.append(dict(number=1, label="new"))
    last = db.sql(query).all()[-1]
    assert last["_pos"] == 4 and last["_id"] != b["_id"]
