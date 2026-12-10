"""Pipeline 2: Supply-Chain Logistics Chaos & Execution Resilience."""

from __future__ import annotations

import os
import shutil
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


# ── Part 1: Skewed costs + computed cost + callable cost ────────────────────────


class SkewedPackResult(TypedDict):
    id: str
    cost: float
    batch_len: int
    fee: float


class OrderValidation(TypedDict):
    sku: str
    qty: int
    valid: bool


class CustomsInfo(TypedDict):
    sku: str
    mode: str
    cost: float
    savings: float


class ShipmentLeg(TypedDict):
    sku: str
    leg: str
    mode: str
    cost: float


def compute_dynamic_cost(weight_kg: float, priority: int) -> float:
    return round(weight_kg * (1.0 + 0.5 * priority), 4)


def pack_skewed_raw(ids: list[str], weight_cost: list[float]) -> list[SkewedPackResult]:
    return [
        {"id": rid, "cost": c, "batch_len": len(ids), "fee": round(c * 1.25 + 1.0, 4)}
        for rid, c in zip(ids, weight_cost)
    ]


def pack_computed_cost(computed_cost: list[float]) -> list[float]:
    return [round(c * 2.0, 4) for c in computed_cost]


def pack_callable_cost(ids: list[str], weight_kg: list[float], fragile: list[bool]) -> list[str]:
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
    cdir = Path(counter_dir)
    cdir.mkdir(parents=True, exist_ok=True)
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
    if oom_res is None:
        raise AssertionError("BUG: downstream received None for failed upstream row!")
    return f"downstream({oom_res})"


# ── Part 3: os._exit(9) worker crashes ──────────────────────────────────────────


def flaky_crash_batch(ids: list[str], tag: list[str], marker_dir: str) -> list[str]:
    mdir = Path(marker_dir)
    mdir.mkdir(parents=True, exist_ok=True)
    for rid, t in zip(ids, tag):
        if t == "crash_once":
            m = mdir / f"crashed_{rid}.flag"
            if not m.exists():
                m.write_text("crashed")
                os._exit(9)
    return [f"survived:{rid}:{t}" for rid, t in zip(ids, tag)]


def perm_crash_batch(ids: list[str], tag: list[str]) -> list[str]:
    if "crash_always" in tag:
        os._exit(9)
    return [f"safe:{rid}:{t}" for rid, t in zip(ids, tag)]


# ── Part 4: timeout= + retries= ─────────────────────────────────────────────────


def flaky_timeout_batch(ids: list[str], mode: list[str], marker_dir: str) -> list[str]:
    mdir = Path(marker_dir)
    mdir.mkdir(parents=True, exist_ok=True)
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


def stage1_validate(sku: str, qty: int) -> OrderValidation:
    return {"sku": sku, "qty": qty, "valid": qty > 0}


def stage2a_air(val: OrderValidation) -> float:
    return round(val["qty"] * 4.5, 2)


def stage2b_sea(val: OrderValidation) -> float:
    return round(val["qty"] * 1.2, 2)


def stage3_customs(air: float, sea: float, sku: str) -> CustomsInfo:
    cheaper = "sea" if sea <= air else "air"
    return {"sku": sku, "mode": cheaper, "cost": min(air, sea), "savings": round(abs(air - sea), 2)}


def stage4_expand(customs: CustomsInfo) -> Iterator[ShipmentLeg]:
    for leg in ("origin_port", "dest_port"):
        yield {"sku": customs["sku"], "leg": leg, "mode": customs["mode"], "cost": customs["cost"]}


# ── Seed Helpers ────────────────────────────────────────────────────────────────


def make_parcels() -> list[dict]:
    return [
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


def make_orders() -> list[dict]:
    return [{"id": f"ord{i}", "sku": f"SKU_{i % 3}", "qty": 10 + i * 5} for i in range(12)]


def main() -> None:
    t0 = time.monotonic()
    shutil.rmtree("/tmp/fg_p2_supply_markers", ignore_errors=True)
    os.makedirs("/tmp/fg_p2_supply_markers", exist_ok=True)

    with tempfile.TemporaryDirectory(prefix="fg_p2_supply_") as tmp:
        p = fg.project("supply_chaos_r3", store=os.path.join(tmp, "store"))
        ns = "supply_chaos_r3.pipeline2_supply_chain_chaos"
        p.append(_LANE, f"{ns}.parcels", make_parcels())
        p.append(_LANE, f"{ns}.orders", make_orders())
        p.append(
            _LANE, f"{ns}.flaky_crash_tbl",
            [{"id": f"fc{i}", "tag": "crash_once" if i == 2 else "ok"} for i in range(6)],
        )

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print(f"[plan] {pln}")

        j1 = p.run_lane(TRUN_PATH, target="subtest1_skewed").wait(60)
        assert j1.status == "succeeded", (
            f"subtest1_skewed failed: {j1.status}, errors={p.sql(_LANE, 'SELECT * FROM fg.errors').to_pylist()}"
        )
        j2 = p.run_lane(TRUN_PATH, target="subtest3a_flaky_crash").wait(60)
        assert j2.status == "succeeded", (
            f"subtest3a_flaky_crash failed: {j2.status}, errors={p.sql(_LANE, 'SELECT * FROM fg.errors').to_pylist()}"
        )
        j3 = p.run_lane(TRUN_PATH, target="tight_pool_dag").wait(60)
        assert j3.status == "succeeded", (
            f"tight_pool_dag failed: {j3.status}, errors={p.sql(_LANE, 'SELECT * FROM fg.errors').to_pylist()}"
        )

        out1 = p.sql(_LANE, f"SELECT _id FROM {ns}.parcels").to_pylist()
        legs = p.sql(_LANE, f"SELECT _id FROM {ns}.legs").to_pylist()
        print(f"SUPPLY CHAIN FINISHED in {time.monotonic() - t0:.2f}s (parcels={len(out1)}, legs={len(legs)})")


if __name__ == "__main__":
    main()
