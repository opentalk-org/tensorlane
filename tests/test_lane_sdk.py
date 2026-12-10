"""Integration tests for the Pure Value-Edge Python SDK and .tlane integration."""

from pathlib import Path

import pytest

import fieldgraph as fg

ROOT = Path(__file__).resolve().parent.parent


def test_append_upsert_delete_where_replace_and_trace(tmp_path: Path) -> None:
    lane = tmp_path / "crud.tlane"
    lane.write_text("let shards $= {\n    id: str\n    val: int\n}\n")
    lane_s = str(lane)

    p = fg.project("lane_crud", store=str(tmp_path))
    p.append(lane_s, "shards", [{"id": "s1", "val": 10}, {"id": "s2", "val": 20}])

    p.upsert(lane_s, "shards", [{"id": "s2", "val": 200}, {"id": "s3", "val": 300}])
    rows = p.sql(lane_s, "SELECT _id, val FROM shards ORDER BY _id").to_pylist()
    assert rows == [{"_id": "s1", "val": 10}, {"_id": "s2", "val": 200}, {"_id": "s3", "val": 300}]

    p.delete(lane_s, "shards", where="val >= 200")
    rows = p.sql(lane_s, "SELECT _id, val FROM shards ORDER BY _id").to_pylist()
    assert rows == [{"_id": "s1", "val": 10}]

    p.replace(lane_s, "shards", [{"id": "s1", "val": 42}])
    inp = p.inputs(lane_s, "shards", id="s1")
    assert inp["val"] == 42
    tr = p.trace(lane_s, "shards", id="s1")
    assert tr["row"]["val"] == 42 and tr["errors"] == []

    # Strict schema validation against .tlane
    with pytest.raises(ValueError, match="unknown column"):
        p.append(lane_s, "shards", [{"id": "s9", "val": 1, "bogus": 2}])
    with pytest.raises(ValueError, match="not declared"):
        p.append(lane_s, "nonexistent", [{"id": "s9", "val": 1}])


def test_check_lane_and_plan_lane(tmp_path: Path) -> None:
    p = fg.project("lane_plan", store=str(tmp_path))
    lane_file = str(ROOT / "examples/pipelines/finance/p1_small_order_proto.tlane")

    chk = p.check_lane(lane_file)
    assert chk["ok"] is True
    assert "orders" in chk["tables"]
    assert "summary" in chk["values"]

    pln = p.plan_lane(lane_file)
    assert pln["new_nodes"] == 4
    assert pln["cached"] == 0
    assert pln["stale"] == 0
