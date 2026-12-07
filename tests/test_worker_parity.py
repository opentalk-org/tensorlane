"""Parity tests for `_native.link_seed` and Rust `call_rows` vs Python `worker.py` row loops."""

import asyncio
import json
import textwrap

import blake3
import pyarrow as pa
import pytest

from fieldgraph import _native, link, worker


def _ref_link_seed(call_key: str, state: bytes) -> int:
    h = blake3.blake3()
    for part in (b"fg-link", bytes.fromhex(call_key), blake3.blake3(state).digest()[:16]):
        h.update(len(part).to_bytes(4, "little") + part)
    key = h.digest()[:16]
    return int.from_bytes(blake3.blake3(b"fg-seed" + key).digest()[:8], "little")


def test_link_seed_matches_reference_and_validates_key():
    cases = [
        ("0" * 32, b""),
        ("0123456789abcdef0123456789abcdef", b"checkpoint-state"),
        ("deadbeef" * 4, bytes(range(256))),
    ]
    seen = set()
    for call_key, state in cases:
        got = link.link_seed(call_key, state)
        assert got == _native.link_seed(call_key, state) == _ref_link_seed(call_key, state)
        assert got == link.link_seed(call_key, state)
        seen.add(got)
    assert len(seen) == len(cases)
    assert link.link_seed("0" * 32, b"a") != link.link_seed("0" * 32, b"b")
    assert link.link_seed("0" * 32, b"a") != link.link_seed("1" * 32, b"a")
    for bad in ("", "0" * 31, "0" * 33, "A" * 32, "z" * 32):
        with pytest.raises(ValueError):
            link.link_seed(bad, b"state")


def _run_stream(entry: str, batch: pa.RecordBatch) -> list[tuple]:
    call = {"Call": {"entry": entry, "call_key": "0" * 32, "seed": 42}}
    incoming = [(call, batch)]
    sent: list[tuple] = []

    def recv():
        return incoming.pop(0) if incoming else None

    def send(meta, body=None):
        sent.append((meta, body))

    asyncio.run(worker.serve_stream(recv, send))
    return sent


def _collect_batches(sent: list[tuple]) -> tuple[list, list | None]:
    values: list = []
    errors: list | None = None
    for meta, body in sent:
        if meta != "Batch":
            continue
        vals = body.column("value").to_pylist()
        if "__fg_error" in body.schema.names:
            if errors is None:
                errors = [None] * len(values)
            errors.extend(body.column("__fg_error").to_pylist())
        elif errors is not None:
            errors.extend([None] * len(vals))
        values.extend(vals)
    return values, errors


def test_worker_serve_stream_parity(tmp_path):
    ops_py = tmp_path / "stream_ops.py"
    ops_py.write_text(
        textwrap.dedent("""\
            import random
            import numpy as np

            CALLS = [0]

            def sync_draw(x: int) -> list[float]:
                CALLS[0] += 1
                return [float(x), random.random(), float(np.random.random())]

            async def async_draw(x: int) -> list[float]:
                CALLS[0] += 1
                return [float(x), random.random(), float(np.random.random())]

            def sync_fail(x: int) -> int:
                if x % 2 == 1:
                    raise ValueError(f"bad:{x}")
                return x * 10

            async def async_fail(x: int) -> int:
                if x % 2 == 1:
                    raise ValueError(f"bad:{x}")
                return x * 10

            def sync_oom(x: int) -> int:
                if x == 1:
                    raise MemoryError(f"oom:{x}")
                return x

            async def async_oom(x: int) -> int:
                if x == 1:
                    raise MemoryError(f"oom:{x}")
                return x
        """)
    )

    # 1. Identical values and per-row RNG draws (random + numpy.random)
    seeds = pa.array([101, 202, 303, 404], pa.uint64())
    batch = pa.record_batch({"x": pa.array([0, 1, 2, 3], pa.int64()), "__fg_seed": seeds})
    s_vals, s_errs = _collect_batches(_run_stream(f"{ops_py}:sync_draw", batch))
    a_vals, a_errs = _collect_batches(_run_stream(f"{ops_py}:async_draw", batch))
    assert s_errs is None and a_errs is None
    assert s_vals == a_vals
    assert len({(row[1], row[2]) for row in s_vals}) == 4

    # 2. Multi-row per-row error capture
    s_vals, s_errs = _collect_batches(_run_stream(f"{ops_py}:sync_fail", batch))
    a_vals, a_errs = _collect_batches(_run_stream(f"{ops_py}:async_fail", batch))
    assert s_vals == a_vals == [0, None, 20, None]
    assert s_errs is not None and a_errs is not None
    for se, ae in zip(s_errs, a_errs, strict=True):
        if se is None:
            assert ae is None
        else:
            sp, ap = json.loads(se), json.loads(ae)
            assert sp["type_name"] == ap["type_name"] == "ValueError"
            assert sp["message"] == ap["message"]
            assert sp["traceback"] and ap["traceback"]

    # 3. Single-row error re-raises as stream Error instead of Batch __fg_error
    one = pa.record_batch({"x": pa.array([1], pa.int64()), "__fg_seed": pa.array([11], pa.uint64())})
    s_one = _run_stream(f"{ops_py}:sync_fail", one)
    a_one = _run_stream(f"{ops_py}:async_fail", one)
    assert not any(m == "Batch" for m, _ in s_one) and not any(m == "Batch" for m, _ in a_one)
    s_err = next(m["Error"] for m, _ in s_one if isinstance(m, dict) and "Error" in m)
    a_err = next(m["Error"] for m, _ in a_one if isinstance(m, dict) and "Error" in m)
    want = ("ValueError", "bad:1")
    assert (s_err["type_name"], s_err["message"]) == (a_err["type_name"], a_err["message"]) == want

    # 4. MemoryError re-raises even on multi-row batches
    s_oom = _run_stream(f"{ops_py}:sync_oom", batch)
    a_oom = _run_stream(f"{ops_py}:async_oom", batch)
    s_err = next(m["Error"] for m, _ in s_oom if isinstance(m, dict) and "Error" in m)
    a_err = next(m["Error"] for m, _ in a_oom if isinstance(m, dict) and "Error" in m)
    want = ("MemoryError", "oom:1")
    assert (s_err["type_name"], s_err["message"]) == (a_err["type_name"], a_err["message"]) == want

    # 5. Empty batch emits one empty Batch and never calls the op
    empty = pa.record_batch({"x": pa.array([], pa.int64()), "__fg_seed": pa.array([], pa.uint64())})
    s_empty = _run_stream(f"{ops_py}:sync_draw", empty)
    a_empty = _run_stream(f"{ops_py}:async_draw", empty)
    assert _collect_batches(s_empty) == ([], None)
    assert _collect_batches(a_empty) == ([], None)
    assert sum(1 for m, _ in s_empty if m == "Batch") == sum(1 for m, _ in a_empty if m == "Batch") == 1


def test_call_rows_lazy_seed_slot_and_base_exception():
    # Appending a new seed slot during row 0 (as `_SeedAtImport` does) must seed rows 1..n.
    late_slot = [None]
    slots: list = [[0]]
    seen: list[int | None] = []
    replies: list[tuple] = []

    def fn(x: int) -> int:
        if x == 0:
            late_slot[0] = slots[0][0]
            slots.append(late_slot)
        seen.append(late_slot[0])
        return x

    _native.call_rows(
        fn,
        ["x"],
        [[0, 1, 2]],
        [10, 20, 30],
        slots,
        lambda e: str(e),
        lambda v, e: replies.append((v, e)),
        lambda k: None,
        0.5,
        5.0,
        True,
    )
    assert seen == [10, 20, 30]
    assert replies == [([0, 1, 2], None)]

    # Non-Exception BaseException must propagate even when n > 1, matching `except Exception:`.
    class _Abort(BaseException):
        pass

    def abort_on_one(x: int) -> int:
        if x == 1:
            raise _Abort("stop")
        return x

    with pytest.raises(_Abort, match="stop"):
        _native.call_rows(
            abort_on_one,
            ["x"],
            [[0, 1, 2]],
            None,
            [],
            lambda e: str(e),
            lambda v, e: None,
            lambda k: None,
            0.5,
            5.0,
            True,
        )


def test_worker_parity_end_to_end(p, tmp_path):
    (tmp_path / "ops.py").write_text(
        textwrap.dedent("""\
            import random

            def sync_val(x: int) -> int:
                return x * 3 + 1

            async def async_val(x: int) -> int:
                return x * 3 + 1

            def sync_draw(x: int) -> float:
                return random.random()

            async def async_draw(x: int) -> float:
                return random.random()

            def sync_fail(x: int) -> int:
                if x % 2 == 1:
                    raise ValueError(f"bad:{x}")
                return x * 10

            async def async_fail(x: int) -> int:
                if x % 2 == 1:
                    raise ValueError(f"bad:{x}")
                return x * 10
        """)
    )
    lane = tmp_path / "parity.tlane"
    lane.write_text(
        textwrap.dedent("""\
            from python("./ops.py") import sync_val, async_val, sync_draw, async_draw, sync_fail, async_fail

            let items $= {
                id: str
                x: int
                y_sync $= sync_val(items.x)
                y_async $= async_val(items.x)
                r_sync $= sync_draw(items.x)
                r_async $= async_draw(items.x)
            }

            let errs $= {
                id: str
                x: int
                e_sync $= sync_fail(errs.x)
                e_async $= async_fail(errs.x)
            }
        """)
    )
    rows = [{"id": f"r{i}", "x": i} for i in range(6)]
    items_tbl, errs_tbl = f"{p.name}.parity.items", f"{p.name}.parity.errs"
    p.append(items_tbl, rows)
    p.append(errs_tbl, rows)

    assert p.run_lane(str(lane), target="items").wait(30).status == "succeeded"
    assert p.get(f"{items_tbl}.y_sync") == p.get(f"{items_tbl}.y_async") == [i * 3 + 1 for i in range(6)]
    first_sync = p.get(f"{items_tbl}.r_sync")
    first_async = p.get(f"{items_tbl}.r_async")
    assert len(set(first_sync)) == 6 and len(set(first_async)) == 6

    p.drop(items_tbl)
    p.drop("cache:sync_draw")
    p.drop("cache:async_draw")
    p.append(items_tbl, rows)
    assert p.run_lane(str(lane), target="items").wait(30).status == "succeeded"
    assert p.get(f"{items_tbl}.r_sync") == first_sync
    assert p.get(f"{items_tbl}.r_async") == first_async

    job = p.run_lane(str(lane), target="errs").wait(30)
    assert job.status == "partial"
    assert p.get(f"{errs_tbl}.e_sync") == p.get(f"{errs_tbl}.e_async") == [0, None, 20, None, 40, None]
    recorded = p.sql(
        "SELECT op, error_type, message, traceback FROM fg.errors WHERE job = $1 ORDER BY op, message",
        [job.id],
    ).to_pylist()
    by_op = {op: [r for r in recorded if r["op"] == op] for op in ("sync_fail", "async_fail")}
    assert [(r["error_type"], r["message"]) for r in by_op["sync_fail"]] == [
        ("ValueError", "bad:1"),
        ("ValueError", "bad:3"),
        ("ValueError", "bad:5"),
    ]
    assert [(r["error_type"], r["message"]) for r in by_op["async_fail"]] == [
        ("ValueError", "bad:1"),
        ("ValueError", "bad:3"),
        ("ValueError", "bad:5"),
    ]
    assert all(r["traceback"] for r in recorded)
