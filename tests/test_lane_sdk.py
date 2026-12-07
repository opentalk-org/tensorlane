"""Integration tests for the cut-over slim Python SDK and .lane integration."""

from pathlib import Path

import fieldgraph as fg

ROOT = Path(__file__).resolve().parent.parent


def test_append_upsert_delete_where_replace_and_trace(tmp_path: Path) -> None:
    p = fg.project("lane_crud", store=str(tmp_path))
    p.append("shards", [{"id": "s1", "val": 10}, {"id": "s2", "val": 20}])

    p.upsert("shards", [{"id": "s2", "val": 200}, {"id": "s3", "val": 300}])
    rows = p.sql("SELECT _id, val FROM shards ORDER BY _id").to_pylist()
    assert rows == [{"_id": "s1", "val": 10}, {"_id": "s2", "val": 200}, {"_id": "s3", "val": 300}]

    p.delete("shards", where="val >= 200")
    rows = p.sql("SELECT _id, val FROM shards ORDER BY _id").to_pylist()
    assert rows == [{"_id": "s1", "val": 10}]

    p.replace("shards", [{"id": "s1", "val": 42}])
    inp = p.inputs("shards", id="s1")
    assert inp["val"] == 42
    tr = p.trace("shards", id="s1")
    assert tr["row"]["val"] == 42 and tr["errors"] == []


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
