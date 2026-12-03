"""Pipeline 2: Supply-Chain Logistics Chaos & Execution Resilience.

Stress-tests:
- fg.Batch with skewed costs: cost=0.0, cost=0.001, cost > max_cost (oversized singleton)
- fg.Batch with raw cost column, UPSTREAM COMPUTED cost column, and dynamic cost=callable
- Simulated MemoryError OOM batch splitting down to single rows:
  - heavy rows that OOM when len(batch) > 1 but succeed at len(batch) == 1
  - toxic row that always raises MemoryError even at len(batch) == 1
  - innocent siblings succeed, downstream skips failed cell, rerun caches innocent rows
- Worker crash mid-batch via os._exit(9) + retries=:
  - flaky crasher succeeds on retry
  - permanent crasher isolates & fails only toxic row while innocent batch siblings succeed
- Per-attempt timeout= + retries=:
  - flaky timeout succeeds on retry
  - permanent timeout isolates & fails only toxic row while innocent siblings succeed
- Tight worker pool (count=1, memory="512MB") shared across a deep 5-stage diamond DAG
"""

from __future__ import annotations

import os
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path

import fieldgraph as fg

# ── Part 1: Skewed costs + computed cost + callable cost ────────────────────────


def compute_dynamic_cost(weight_kg: float, priority: int) -> float:
    """Upstream computed column used as Batch(cost='computed_cost')."""
    return round(weight_kg * (1.0 + 0.5 * priority), 4)


def pack_skewed_raw(ids: list[str], weight_cost: list[float]) -> list[dict]:
    """Batched op with raw skewed cost column (includes 0.0 and > max_cost)."""
    return [
        {"id": rid, "cost": c, "batch_len": len(ids), "fee": round(c * 1.25 + 1.0, 4)}
        for rid, c in zip(ids, weight_cost)
    ]


def pack_computed_cost(ids: list[str], computed_cost: list[float]) -> list[float]:
    """Batched op whose cost column is computed by an upstream op in the same run."""
    return [round(c * 2.0, 4) for c in computed_cost]


def pack_callable_cost(ids: list[str], weight_kg: list[float], fragile: list[bool]) -> list[str]:
    """Batched op using a dynamic callable cost(weight_kg=..., fragile=...)."""
    return [
        f"{rid}:{'F' if fr else 'S'}:{w:.2f}:b{len(ids)}"
        for rid, w, fr in zip(ids, weight_kg, fragile)
    ]


def callable_cost_fn(weight_kg: float, fragile: bool) -> float:
    return weight_kg * (2.5 if fragile else 1.0)


# ── Part 2: MemoryError OOM batch splitting ─────────────────────────────────────


def oom_scorer(
    ids: list[str],
    kind: list[str],
    weight_cost: list[float],
    counter_dir: str,
) -> list[str]:
    """Simulates OOM batch splitting + records call counts per row id."""
    cdir = Path(counter_dir)
    for rid in ids:
        p = cdir / f"oom_call_{rid}.txt"
        with open(p, "a") as f:
            f.write(f"{len(ids)}\n")

    if "toxic_oom" in kind:
        raise MemoryError("simulated permanent OOM on toxic_oom")
    if len(ids) > 1 and "heavy_pair" in kind:
        raise MemoryError(f"simulated OOM on batch size {len(ids)} containing heavy_pair")
    return [f"ok:{rid}:{k}:{c:.1f}" for rid, k, c in zip(ids, kind, weight_cost)]


def downstream_consumer(oom_res: str) -> str:
    """Consumes oom_scorer output; should NEVER see None for failed rows."""
    if oom_res is None:
        raise AssertionError("BUG: downstream received None for failed upstream row!")
    return f"downstream({oom_res})"


# ── Part 3: os._exit(9) worker crashes ──────────────────────────────────────────


def flaky_crash_batch(ids: list[str], tag: list[str], marker_dir: str) -> list[str]:
    """Calls os._exit(9) on first attempt for 'crash_once', succeeds on retry."""
    mdir = Path(marker_dir)
    for rid, t in zip(ids, tag):
        if t == "crash_once":
            m = mdir / f"crashed_{rid}.flag"
            if not m.exists():
                m.write_text("crashed")
                os._exit(9)
    return [f"survived:{rid}:{t}" for rid, t in zip(ids, tag)]


def perm_crash_batch(ids: list[str], tag: list[str]) -> list[str]:
    """Always calls os._exit(9) if 'crash_always' is in the batch."""
    if "crash_always" in tag:
        os._exit(9)
    return [f"safe:{rid}:{t}" for rid, t in zip(ids, tag)]


# ── Part 4: timeout= + retries= ─────────────────────────────────────────────────


def flaky_timeout_batch(ids: list[str], mode: list[str], marker_dir: str) -> list[str]:
    """Sleeps past timeout once for 'slow_once', always for 'slow_always'."""
    mdir = Path(marker_dir)
    if "slow_always" in mode:
        time.sleep(3.0)
    for rid, m in zip(ids, mode):
        if m == "slow_once":
            flag = mdir / f"timedout_{rid}.flag"
            if not flag.exists():
                flag.write_text("1")
                time.sleep(3.0)
    return [f"timely:{rid}:{m}" for rid, m in zip(ids, mode)]


# ── Part 5: Tight count=1 worker pool across deep 5-stage diamond DAG ───────────


def stage1_validate(sku: str, qty: int) -> dict:
    return {"sku": sku, "qty": qty, "valid": qty > 0}


def stage2a_air(val: dict) -> float:
    return round(val["qty"] * 4.5, 2)


def stage2b_sea(val: dict) -> float:
    return round(val["qty"] * 1.2, 2)


def stage3_customs(air: float, sea: float, sku: str) -> dict:
    cheaper = "sea" if sea <= air else "air"
    return {"sku": sku, "mode": cheaper, "cost": min(air, sea), "savings": round(abs(air - sea), 2)}


def stage4_expand(customs: dict) -> Iterator[dict]:
    for leg in ("origin_port", "dest_port"):
        yield {"sku": customs["sku"], "leg": leg, "mode": customs["mode"], "cost": customs["cost"]}


# ── Op wrappers ─────────────────────────────────────────────────────────────────

dyn_cost_op = fg.op(compute_dynamic_cost, name="compute_dynamic_cost")
raw_batch_op = fg.op(
    pack_skewed_raw,
    name="pack_skewed_raw",
    batch=fg.Batch(max_items=8, max_cost=100.0, cost="weight_cost", max_wait_ms=20),
)
comp_batch_op = fg.op(
    pack_computed_cost,
    name="pack_computed_cost",
    batch=fg.Batch(max_items=8, max_cost=50.0, cost="computed_cost", max_wait_ms=20),
)
call_batch_op = fg.op(
    pack_callable_cost,
    name="pack_callable_cost",
    batch=fg.Batch(max_items=8, max_cost=60.0, cost=callable_cost_fn, max_wait_ms=20),
)

oom_op = fg.op(
    oom_scorer,
    name="oom_scorer",
    batch=fg.Batch(max_items=16, max_cost=100.0, cost="weight_cost", max_wait_ms=20),
    retries=2,
)
downstream_op = fg.op(downstream_consumer, name="downstream_consumer", retries=1)

flaky_crash_op = fg.op(
    flaky_crash_batch,
    name="flaky_crash_batch",
    batch=fg.Batch(max_items=8, max_wait_ms=20),
    retries=3,
)
perm_crash_op = fg.op(
    perm_crash_batch,
    name="perm_crash_batch",
    batch=fg.Batch(max_items=8, max_wait_ms=20),
    retries=2,
)

timeout_op = fg.op(
    flaky_timeout_batch,
    name="flaky_timeout_batch",
    batch=fg.Batch(max_items=4, max_wait_ms=20),
    timeout=0.6,
    retries=3,
)

s1_op = fg.op(stage1_validate, name="stage1_validate")
s2a_op = fg.op(stage2a_air, name="stage2a_air")
s2b_op = fg.op(stage2b_sea, name="stage2b_sea")
s3_op = fg.op(stage3_customs, name="stage3_customs")
s4_op = fg.op(stage4_expand, name="stage4_expand", key=None)


def main():
    t0 = time.monotonic()
    findings: list[str] = []

    with tempfile.TemporaryDirectory() as tmp:
        p = fg.project("supply_chaos_r3", store=os.path.join(tmp, "store"))
        marker_dir = os.path.join(tmp, "markers")
        os.makedirs(marker_dir, exist_ok=True)

        # ── SUBTEST 1: Skewed costs (0.0, 0.001, >max_cost, computed cost, callable cost) ──
        t1 = time.monotonic()
        skew_rows = [
            {"id": "z0", "weight_cost": 0.0, "weight_kg": 0.0, "priority": 0, "fragile": False},
            {"id": "z1", "weight_cost": 0.0, "weight_kg": 0.0, "priority": 1, "fragile": True},
            {"id": "tiny", "weight_cost": 0.001, "weight_kg": 0.001, "priority": 0, "fragile": False},
            {"id": "oversized1", "weight_cost": 250.0, "weight_kg": 150.0, "priority": 2, "fragile": True},
            {"id": "oversized2", "weight_cost": 999.5, "weight_kg": 200.0, "priority": 1, "fragile": False},
        ] + [
            {
                "id": f"n{i}",
                "weight_cost": float((i * 17) % 95 + 1),
                "weight_kg": float((i * 7) % 30 + 1),
                "priority": i % 3,
                "fragile": (i % 4 == 0),
            }
            for i in range(25)
        ]
        parcels = p.table("parcels", skew_rows)
        parcels["computed_cost"] = dyn_cost_op(parcels.weight_kg, parcels.priority)
        parcels["raw_res"] = raw_batch_op(parcels.id, parcels.weight_cost)
        parcels["comp_res"] = comp_batch_op(parcels.id, parcels.computed_cost)
        parcels["call_res"] = call_batch_op(parcels.id, parcels.weight_kg, parcels.fragile)

        j1 = p.run(parcels).wait()
        print(f"[SUBTEST 1 - Skewed/Computed/Callable Batch] status={j1.status} ({time.monotonic() - t1:.2f}s)")
        if j1.status != "succeeded":
            errs = p.sql("SELECT op, _id, error_type, message FROM fg.errors WHERE job = $1", [j1.id]).to_pylist()
            findings.append(f"SUBTEST 1 FAILED: status={j1.status}, errs={errs}")
            print("  ERRORS:", errs)
        else:
            out1 = p.sql("SELECT _id, raw_res, comp_res, call_res FROM parcels ORDER BY _pos").to_pylist()
            assert len(out1) == 30
            assert all(r["raw_res"] is not None and r["comp_res"] is not None and r["call_res"] is not None for r in out1)
            over1 = [r for r in out1 if r["_id"] == "oversized1"][0]
            print(f"  [PASS] All 30 skewed rows computed; oversized1 batch_len={over1['raw_res']['batch_len']}")

        # ── SUBTEST 2: MemoryError OOM batch splitting & cache retention ──
        t2 = time.monotonic()
        oom_rows = []
        for i in range(28):
            oom_rows.append({"id": f"ok_{i}", "kind": "normal", "weight_cost": 5.0})
        for i in range(3):
            oom_rows.append({"id": f"heavy_{i}", "kind": "heavy_pair", "weight_cost": 10.0})
        oom_rows.append({"id": "toxic_0", "kind": "toxic_oom", "weight_cost": 10.0})

        oom_tbl = p.table("oom_tbl", oom_rows)
        oom_tbl["oom_out"] = oom_op(oom_tbl.id, oom_tbl.kind, oom_tbl.weight_cost, marker_dir)
        oom_tbl["ds_out"] = downstream_op(oom_tbl.oom_out)

        j2 = p.run(oom_tbl).wait()
        print(f"[SUBTEST 2 - MemoryError OOM Split] status={j2.status} ({time.monotonic() - t2:.2f}s)")
        oom_data = p.sql("SELECT _id, oom_out, ds_out FROM oom_tbl ORDER BY _pos").to_pylist()
        oom_errs = p.sql("SELECT op, _id, attempts, error_type, message FROM fg.errors WHERE job = $1", [j2.id]).to_pylist()
        print(f"  errors={oom_errs}")
        succeeded_innocent = [r for r in oom_data if r["_id"] != "toxic_0" and r["oom_out"] is not None and r["ds_out"] is not None]
        toxic_row = [r for r in oom_data if r["_id"] == "toxic_0"][0]
        print(f"  innocent succeeded={len(succeeded_innocent)}/31, toxic_row={toxic_row}")
        if j2.status != "partial":
            findings.append(f"SUBTEST 2: expected status='partial', got {j2.status}")
        if len(succeeded_innocent) != 31:
            findings.append(f"SUBTEST 2: expected 31 innocent rows succeeded, got {len(succeeded_innocent)}")
        if toxic_row["oom_out"] is not None or toxic_row["ds_out"] is not None:
            findings.append(f"SUBTEST 2: toxic_0 should be None in SQL, got {toxic_row}")

        # Rerun j2: innocent 31 rows MUST be 100% cache hits (no new lines appended to ok_0 counter file!)
        before_counts = {
            f.name: len(f.read_text().splitlines())
            for f in Path(marker_dir).glob("oom_call_*.txt")
        }
        j2b = p.run(oom_tbl).wait()
        after_counts = {
            f.name: len(f.read_text().splitlines())
            for f in Path(marker_dir).glob("oom_call_*.txt")
        }
        recomputed_innocent = [
            k for k, v in after_counts.items()
            if k != "oom_call_toxic_0.txt" and v > before_counts.get(k, 0)
        ]
        print(f"  [Rerun] status={j2b.status}, recomputed_innocent={recomputed_innocent}, toxic calls: {before_counts.get('oom_call_toxic_0.txt')} -> {after_counts.get('oom_call_toxic_0.txt')}")
        if recomputed_innocent:
            findings.append(f"SUBTEST 2 RERUN CACHE MISS: innocent rows recomputed: {recomputed_innocent}")

        # ── SUBTEST 3A: Flaky os._exit(9) worker crash + retry recovery ──
        t3a = time.monotonic()
        fc_rows = [{"id": f"fc_{i}", "tag": "crash_once" if i == 3 else "normal"} for i in range(12)]
        fc_tbl = p.table("flaky_crash_tbl", fc_rows)
        fc_tbl["res"] = flaky_crash_op(fc_tbl.id, fc_tbl.tag, marker_dir)
        j3a = p.run(fc_tbl).wait()
        print(f"[SUBTEST 3A - Flaky os._exit(9) Recovery] status={j3a.status} ({time.monotonic() - t3a:.2f}s)")
        fc_out = p.sql("SELECT _id, res FROM flaky_crash_tbl ORDER BY _pos").to_pylist()
        if j3a.status != "succeeded" or not all(r["res"] is not None for r in fc_out):
            errs3a = p.sql("SELECT op, _id, attempts, error_type, message FROM fg.errors WHERE job = $1", [j3a.id]).to_pylist()
            findings.append(f"SUBTEST 3A FAILED: status={j3a.status}, errs={errs3a}")
            print("  ERRORS:", errs3a)
        else:
            print("  [PASS] All 12 rows recovered after worker os._exit(9)!")

        # ── SUBTEST 3B: Permanent os._exit(9) crasher mixed with 15 innocent batch siblings ──
        t3b = time.monotonic()
        pc_rows = [{"id": f"pc_{i}", "tag": "crash_always" if i == 5 else "normal"} for i in range(16)]
        pc_tbl = p.table("perm_crash_tbl", pc_rows)
        pc_tbl["res"] = perm_crash_op(pc_tbl.id, pc_tbl.tag)
        j3b = p.run(pc_tbl).wait(timeout=30.0)
        print(f"[SUBTEST 3B - Permanent os._exit(9) Isolation] status={j3b.status} ({time.monotonic() - t3b:.2f}s)")
        pc_out = p.sql("SELECT _id, res FROM perm_crash_tbl ORDER BY _pos").to_pylist()
        pc_errs = p.sql("SELECT op, _id, attempts, error_type, message FROM fg.errors WHERE job = $1", [j3b.id]).to_pylist()
        pc_ok = [r for r in pc_out if r["_id"] != "pc_5" and r["res"] is not None]
        print(f"  innocent ok={len(pc_ok)}/15, errors={pc_errs}")
        if j3b.status != "partial":
            findings.append(f"SUBTEST 3B: expected status='partial', got {j3b.status}")
        if len(pc_ok) != 15:
            findings.append(f"SUBTEST 3B: expected 15 innocent siblings succeeded, got {len(pc_ok)} (errs={pc_errs})")

        # ── SUBTEST 4: timeout=0.6 + retries=3 (flaky + permanent + innocent siblings) ──
        t4 = time.monotonic()
        to_rows = []
        for i in range(12):
            mode = "slow_once" if i == 2 else ("slow_always" if i == 6 else "fast")
            to_rows.append({"id": f"to_{i}", "mode": mode})
        to_tbl = p.table("timeout_tbl", to_rows)
        to_tbl["res"] = timeout_op(to_tbl.id, to_tbl.mode, marker_dir)
        j4 = p.run(to_tbl).wait(timeout=30.0)
        print(f"[SUBTEST 4 - timeout=0.6 + retries=3] status={j4.status} ({time.monotonic() - t4:.2f}s)")
        to_out = p.sql("SELECT _id, res FROM timeout_tbl ORDER BY _pos").to_pylist()
        to_errs = p.sql("SELECT op, _id, attempts, error_type, message FROM fg.errors WHERE job = $1", [j4.id]).to_pylist()
        to_ok = [r for r in to_out if r["_id"] != "to_6" and r["res"] is not None]
        slow_once_row = [r for r in to_out if r["_id"] == "to_2"][0]
        print(f"  innocent+flaky ok={len(to_ok)}/11, slow_once={slow_once_row}, errors={to_errs}")
        if j4.status != "partial":
            findings.append(f"SUBTEST 4: expected status='partial', got {j4.status}")
        if len(to_ok) != 11:
            findings.append(f"SUBTEST 4: expected 11 ok rows (10 fast + 1 slow_once), got {len(to_ok)} (errs={to_errs})")

        # ── SUBTEST 5: Tight count=1 worker pool across deep 5-stage diamond DAG ──
        t5 = time.monotonic()
        orders = p.table("orders", [{"id": f"ord_{i}", "sku": f"SKU-{i%5}", "qty": i + 1} for i in range(25)])
        orders["val"] = s1_op(orders.sku, orders.qty)
        orders["air"] = s2a_op(orders.val)
        orders["sea"] = s2b_op(orders.val)
        orders["customs"] = s3_op(orders.air, orders.sea, orders.sku)
        legs = p.table("legs", s4_op(orders.customs))
        leg_summary = p.view(
            "leg_summary",
            "SELECT sku AS _id, sku, COUNT(*) AS leg_count, SUM(cost) AS total_cost FROM legs GROUP BY sku",
            store=True,
        )
        p.worker("tight_pool", ops=[s1_op, s2a_op, s2b_op, s3_op, s4_op], count=1, memory="512MB")

        j5 = p.run(orders, legs, leg_summary, name="tight_pool_dag").wait(timeout=30.0)
        print(f"[SUBTEST 5 - Tight count=1 Pool 5-Stage Diamond DAG] status={j5.status} ({time.monotonic() - t5:.2f}s)")
        if j5.status != "succeeded":
            errs5 = p.sql("SELECT op, _id, message FROM fg.errors WHERE job = $1", [j5.id]).to_pylist()
            findings.append(f"SUBTEST 5 FAILED: status={j5.status}, errs={errs5}")
            print("  ERRORS:", errs5)
        else:
            ls = p.sql("SELECT sku, leg_count, total_cost FROM leg_summary ORDER BY sku").to_pylist()
            assert len(ls) == 5 and all(r["leg_count"] == 10 for r in ls), ls
            print(f"  [PASS] 5-stage diamond DAG on tight count=1 pool succeeded: {ls}")

        elapsed = time.monotonic() - t0
        print(f"\nPipeline 2 finished in {elapsed:.2f}s; findings={len(findings)}")
        for f in findings:
            print("  [FINDING]", f)
        if findings:
            raise SystemExit(1)


if __name__ == "__main__":
    main()
