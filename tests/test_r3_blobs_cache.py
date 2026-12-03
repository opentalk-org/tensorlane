"""Round 3 Batch 1-2 & pipeline-discovered regressions: blobs, Lance widening, 1→N cache/recovery, errors."""

import os
from collections.abc import Iterator
from pathlib import Path

import pytest

import fieldgraph as fg
from fieldgraph.blob import Blob

pytestmark = pytest.mark.mvp(4)


def _note(log: str, line: str) -> None:
    with open(log, "a") as f:
        f.write(line + "\n")


def _lines(log: str) -> list[str]:
    return open(log).read().split() if os.path.exists(log) else []


def make_blob(path: Path, out_dir: str) -> Path:
    dst = Path(out_dir) / "made.bin"
    dst.write_bytes(path.read_bytes() + b"!1to1")
    return dst


def seek_end(path: Path) -> int:
    with open(path, "rb") as f:
        return f.seek(0, 2)


def expand_blob(path: Path, out_dir: str) -> Iterator[dict]:
    dst = Path(out_dir) / "exp.bin"
    dst.write_bytes(path.read_bytes() + b"!exp")
    yield {"b": dst}


def stream_blob(sizes: Iterator[int], out_dir: str) -> Iterator[dict]:
    total = sum(sizes)
    dst = Path(out_dir) / "stream.bin"
    dst.write_bytes(f"stream:{total}".encode())
    yield {"b": dst}


def value_blob(sizes: Iterator[int], out_dir: str) -> Path:
    total = sum(sizes)
    dst = Path(out_dir) / "val.bin"
    dst.write_bytes(f"val:{total}".encode())
    return dst


def maybe_struct(k: int) -> dict | None:
    return None if k == 0 else {"n": k}


def maybe_list(k: int) -> list:
    return [] if k == 0 else [k, k + 1]


def flaky_expand(x: int, gate: str) -> Iterator[dict]:
    if x == 2 and not os.path.exists(gate):
        raise ValueError("transient expand failure")
    for j in range(2):
        yield {"v": x * 10 + j}


def zero_or_wide(x: int, log: str) -> Iterator[dict]:
    _note(log, f"run:{x}")
    if x == 0:
        return
    if x == 1:
        yield {"v": x, "extra": None}
    else:
        yield {"v": x, "extra": {"k": x}}


def add_file_val(x: int, path: str) -> int:
    return x + int(Path(path).read_text())


def kids_from_y(y: int) -> Iterator[dict]:
    yield {"v": y}
    yield {"v": y + 100}


def double_x(x: int) -> int:
    return x * 2


def fail_on_two(x: int) -> int:
    if x == 2:
        raise ValueError("bad cell 2")
    return x * 10


def sum_stream(xs: Iterator[int]) -> int:
    return sum(xs)


def sum_table_x(rows: Iterator[dict]) -> int:
    return sum(r["x"] for r in rows)


def logged_opt(v: float | None, log: str) -> float:
    _note(log, f"call:{v}")
    return -1.0 if v is None else float(v) * 2.0


def fail_stream(xs: Iterator[int]) -> int:
    _ = list(xs)
    raise RuntimeError("stream boom")


def test_blobs_get_sql_outputs_and_seek(p, tmp_path):
    payload = b"hello-blob-world"
    src = tmp_path / "in.bin"
    src.write_bytes(payload)
    out_dir = tmp_path / "out"
    out_dir.mkdir()

    t = p.table("t_blobs", [{"id": "1", "f": src, "nested": {"file": src, "items": [src]}}])

    got_col = p.get(t.f)
    assert len(got_col) == 1
    assert isinstance(got_col[0], Blob) and not isinstance(got_col[0], str)
    assert got_col[0].read_bytes() == payload

    [sql_row] = p.sql("SELECT nested FROM t_blobs").to_pylist()
    nested = sql_row["nested"]
    assert isinstance(nested["file"], str) and len(nested["file"]) == 64
    assert isinstance(nested["items"][0], str) and len(nested["items"][0]) == 64

    t["made"] = fg.op(make_blob)(t.f, str(out_dir))
    t["sz"] = fg.op(seek_end)(t.made)
    exp = p.table("exp_blobs", fg.op(expand_blob)(t.f, str(out_dir)))
    stm = p.table("stm_blobs", fg.op(stream_blob)(t.sz, str(out_dir)))
    val = fg.op(value_blob)(t.sz, str(out_dir))

    j = p.run(t.made, t.sz, exp, stm, val).wait()
    assert j.status == "succeeded"
    expected_sz = len(payload) + 5
    assert p.get(t.sz) == [expected_sz]

    exp_blobs = p.get(exp.b)
    assert len(exp_blobs) == 1 and isinstance(exp_blobs[0], Blob)
    assert exp_blobs[0].read_bytes() == payload + b"!exp"

    stm_blobs = p.get(stm.b)
    assert len(stm_blobs) == 1 and isinstance(stm_blobs[0], Blob)
    assert stm_blobs[0].read_bytes() == f"stream:{expected_sz}".encode()

    val_blob = p.get(val)
    assert isinstance(val_blob, Blob) and not isinstance(val_blob, str)
    assert val_blob.read_bytes() == f"val:{expected_sz}".encode()


def test_lance_null_to_struct_and_list_null_widening(p):
    t = p.table("widen_lit", [{"id": "1", "s": None, "xs": []}])
    t.append([{"id": "2", "s": {"a": 1, "b": "hi"}, "xs": [10, 20]}])
    rows = p.sql("SELECT _id, s, xs FROM widen_lit ORDER BY _id").to_pylist()
    assert rows == [
        {"_id": "1", "s": None, "xs": []},
        {"_id": "2", "s": {"a": 1, "b": "hi"}, "xs": [10, 20]},
    ]

    t2 = p.table("widen_col", [{"id": "1", "k": 0}])
    t2["s"] = fg.op(maybe_struct)(t2.k)
    t2["xs"] = fg.op(maybe_list)(t2.k)
    assert p.run(t2).wait().status == "succeeded"

    t2.append([{"id": "2", "k": 1}])
    assert p.run(t2).wait().status == "succeeded"
    rows2 = p.sql("SELECT _id, s, xs FROM widen_col ORDER BY _id").to_pylist()
    assert rows2 == [
        {"_id": "1", "s": None, "xs": []},
        {"_id": "2", "s": {"n": 1}, "xs": [1, 2]},
    ]


def test_expand_partial_failure_recovers_all_rows(p, tmp_path):
    t = p.table("flaky_src", [{"id": f"r{i}", "x": i} for i in range(4)])
    gate = tmp_path / "ok.gate"
    out = p.table("flaky_out", fg.op(flaky_expand, retries=1)(t.x, str(gate)))

    j1 = p.run(out).wait()
    assert j1.status in ("partial", "failed")

    gate.write_text("go")
    j2 = p.run(out).wait()
    assert j2.status == "succeeded"

    vals = sorted(r["v"] for r in p.sql("SELECT v FROM flaky_out").to_pylist())
    assert vals == [0, 1, 10, 11, 20, 21, 30, 31]


def test_expand_zero_child_parent_cache_hit_after_widening(p, tmp_path):
    log = str(tmp_path / "zero_cache.log")
    t = p.table("z_src", [{"id": "z", "x": 0}, {"id": "p", "x": 1}])
    out = p.table("z_out", fg.op(zero_or_wide)(t.x, log))

    assert p.run(out).wait().status == "succeeded"
    assert sorted(_lines(log)) == ["run:0", "run:1"]

    t.append([{"id": "w", "x": 2}])
    assert p.run(out).wait().status == "succeeded"

    calls = _lines(log)
    assert calls.count("run:0") == 1, f"0-child parent should be a cache hit, got {calls}"
    assert calls.count("run:1") == 1
    assert calls.count("run:2") == 1
    rows = p.sql("SELECT v, extra FROM z_out ORDER BY v").to_pylist()
    assert rows == [{"v": 1, "extra": None}, {"v": 2, "extra": {"k": 2}}]


def test_sliced_refresh_invalidates_downstream_expand(p, tmp_path):
    t = p.table("s_in", [{"id": "a", "x": 1}, {"id": "b", "x": 2}])
    bump = tmp_path / "bump.txt"
    bump.write_text("10")

    add_op = fg.op(add_file_val)
    t["y"] = add_op(t.x, str(bump))
    out = p.table("s_out", fg.op(kids_from_y)(t.y))

    assert p.run(t.y, out).wait().status == "succeeded"
    assert sorted(r["v"] for r in p.sql("SELECT v FROM s_out").to_pylist()) == [11, 12, 111, 112]

    bump.write_text("20")
    only_a = p.view("only_a", "SELECT _id FROM s_in WHERE _id = 'a'", store=False)
    assert p.run(t.y, out, refresh={add_op: only_a}).wait().status == "succeeded"

    assert p.get(t.y) == [21, 12]
    assert sorted(r["v"] for r in p.sql("SELECT v FROM s_out").to_pylist()) == [12, 21, 112, 121]


def test_unstored_column_read_by_expand(p):
    t = p.table("u_in", [{"id": "1", "x": 2}, {"id": "2", "x": 3}])
    tmp_col = fg.op(double_x, name="unstored_dbl")(t.x)
    out = p.table("u_out", fg.op(kids_from_y)(tmp_col))

    assert p.run(out).wait().status == "succeeded"
    assert sorted(r["v"] for r in p.sql("SELECT v FROM u_out").to_pylist()) == [4, 6, 104, 106]


def test_upstream_failed_cells_column_vs_table_stream(p):
    t = p.table("up_tbl", [{"id": "1", "x": 1}, {"id": "2", "x": 2}])
    t["y"] = fg.op(fail_on_two, retries=1)(t.x)
    t["ok"] = fg.op(double_x)(t.x)

    j_setup = p.run(t.y, t.ok).wait()
    assert j_setup.status == "partial"

    v_col = fg.op(sum_stream, retries=1)(t.y)
    j_col = p.run(v_col).wait()
    assert j_col.status == "failed"
    errs = p.sql("SELECT error_type, message FROM fg.errors WHERE job = ?", [j_col.id]).to_pylist()
    assert any(r["error_type"] == "UpstreamFailed" for r in errs), errs

    v_tbl = fg.op(sum_table_x, retries=1)(t)
    j_tbl = p.run(v_tbl).wait()
    assert j_tbl.status == "succeeded"
    assert p.get(v_tbl) == 3


def test_null_value_keys_survive_numeric_widening(p, tmp_path):
    log1 = str(tmp_path / "nk_null_f64.log")
    t1 = p.table("nk1", [{"id": "n", "v": None}])
    t1["out"] = fg.op(logged_opt, name="opt_nf")(t1.v, log1)
    assert p.run(t1.out).wait().status == "succeeded"
    assert _lines(log1) == ["call:None"]

    t1.append([{"id": "f", "v": 1.5}])
    assert p.run(t1.out).wait().status == "succeeded"
    assert _lines(log1) == ["call:None", "call:1.5"]

    log2 = str(tmp_path / "nk_i64_f64.log")
    t2 = p.table("nk2", [{"id": "n", "v": None}, {"id": "i", "v": 2}])
    t2["out"] = fg.op(logged_opt, name="opt_if")(t2.v, log2)
    assert p.run(t2.out).wait().status == "succeeded"
    assert sorted(_lines(log2)) == ["call:2", "call:None"]

    t2.append([{"id": "f", "v": 3.5}])
    assert p.run(t2.out).wait().status == "succeeded"
    calls2 = _lines(log2)
    assert calls2.count("call:None") == 1, f"null row should remain a cache hit, got {calls2}"
    assert calls2.count("call:3.5") == 1


def test_mixed_error_schemas_flush_cleanly(p):
    t = p.table("mix_err", [{"id": "1", "x": 1}, {"id": "2", "x": 2}])
    t["bad"] = fg.op(fail_on_two, retries=1)(t.x)
    v_up = fg.op(sum_stream, retries=1)(t.bad)
    v_boom = fg.op(fail_stream, retries=1)(t.x)

    j = p.run(t.bad, v_up, v_boom).wait()
    assert j.status in ("failed", "partial")
    errs = p.sql("SELECT op, error_type FROM fg.errors WHERE job = ?", [j.id]).to_pylist()
    ops = {r["op"] for r in errs}
    assert {"fail_on_two", "sum_stream", "fail_stream"} <= ops, errs
