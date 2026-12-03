"""Pipeline 3: Autonomous Robotics Fleet Mission Planner, Charging Actor & Live Dispatch.

Exercises:
- 12 distinct ops + 3 SQL views + 1 Stateful Actor (ChargingBayActor)
- Multi-source / multi-writer table (`fleet_events`) fed by 3 heterogeneous vendor feeds
  (`lidar_raw`, `vision_raw`, `override_raw` -> 3,000 total events, verifying `_source`)
- `limit=60` sampling run -> sample provenance refusal -> full 3,000-row run with cache reuse
- `keep=[op]` after in-place code refactor + appending 200 new rows (3,000 kept, 200 computed)
- Sliced refresh `refresh={op: view}` AND whole-op refresh `refresh=[op]`
- Stateful Actor with `resume=` dataclass checkpointing, pipelined Futures, reconstructed
  exceptions, injected crash (`os._exit(9)`) + checkpoint recovery, `stop()` + restart,
  and SQL queries on the actor log table
- `follow=True` live streaming pipeline with 3 incremental live append waves + deadline polling
  + `cancel()` / `wait()` verification
- `p.diagram()`, `job.pin()`, `p.gc()`, and ad-hoc `.sql` over system tables
"""

from __future__ import annotations

import dataclasses
import math
import os
import random
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path

import fieldgraph as fg

ZONES = ["AISLE_A", "AISLE_B", "DOCK_NORTH", "DOCK_SOUTH", "PACKING", "COLD_STORAGE"]


def wait_until(predicate, timeout: float = 25.0, interval: float = 0.05):
    """Poll predicate until truthy or raise TimeoutError (no blind sleeps)."""
    deadline = time.monotonic() + timeout
    while True:
        val = predicate()
        if val:
            return val
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Condition not met within {timeout}s")
        time.sleep(interval)


def make_lidar_rows(start: int, count: int, seed: int) -> list[dict]:
    rng = random.Random(seed)
    return [
        {
            "id": f"lid_{start + i:05d}",
            "bot_id": f"AMR_L{(start + i) % 40:02d}",
            "zone": ZONES[(start + i) % len(ZONES)],
            "px": round(rng.uniform(0.0, 200.0), 2),
            "py": round(rng.uniform(0.0, 120.0), 2),
            "vel": round(rng.uniform(0.2, 2.8), 2),
            "soc": round(rng.uniform(12.0, 99.0), 1),
            "min_lidar_m": round(rng.uniform(0.25, 8.0), 2),
            "load_kg": round(rng.uniform(0.0, 150.0), 1),
        }
        for i in range(count)
    ]


def make_vision_rows(start: int, count: int, seed: int) -> list[dict]:
    rng = random.Random(seed)
    return [
        {
            "id": f"vis_{start + i:05d}",
            "unit": f"AMR_V{(start + i) % 35:02d}",
            "sector": ZONES[(start + i + 2) % len(ZONES)],
            "coord_x": round(rng.uniform(0.0, 200.0), 2),
            "coord_y": round(rng.uniform(0.0, 120.0), 2),
            "speed": round(rng.uniform(0.1, 2.5), 2),
            "batt": round(rng.uniform(10.0, 98.0), 1),
            "clearance": round(rng.uniform(0.3, 7.5), 2),
            "cargo_kg": round(rng.uniform(0.0, 120.0), 1),
        }
        for i in range(count)
    ]


def make_override_rows(start: int, count: int, seed: int) -> list[dict]:
    rng = random.Random(seed)
    return [
        {
            "id": f"ovr_{start + i:05d}",
            "robot": f"AMR_M{(start + i) % 15:02d}",
            "area": ZONES[(start + i + 4) % len(ZONES)],
            "x_m": round(rng.uniform(0.0, 200.0), 2),
            "y_m": round(rng.uniform(0.0, 120.0), 2),
            "speed_mps": round(rng.uniform(0.0, 1.5), 2),
            "battery_pct": round(rng.uniform(15.0, 95.0), 1),
            "clearance_m": round(rng.uniform(0.4, 5.0), 2),
            "payload_kg": round(rng.uniform(5.0, 180.0), 1),
        }
        for i in range(count)
    ]


# ── Ops (12 ops total) ─────────────────────────────────────────────────────────


def adapt_lidar(
    row_id: str,
    bot_id: str,
    zone: str,
    px: float,
    py: float,
    vel: float,
    soc: float,
    min_lidar_m: float,
    load_kg: float,
) -> Iterator[dict]:
    """Adapter 1 -> unified fleet_events schema."""
    yield {
        "id": row_id,
        "robot_id": bot_id,
        "zone": zone,
        "x": px,
        "y": py,
        "speed_mps": vel,
        "battery_pct": soc,
        "obstacle_dist": min_lidar_m,
        "payload_kg": load_kg,
    }


def adapt_vision(
    row_id: str,
    unit: str,
    sector: str,
    coord_x: float,
    coord_y: float,
    speed: float,
    batt: float,
    clearance: float,
    cargo_kg: float,
) -> Iterator[dict]:
    """Adapter 2 -> unified fleet_events schema."""
    yield {
        "id": row_id,
        "robot_id": unit,
        "zone": sector,
        "x": coord_x,
        "y": coord_y,
        "speed_mps": speed,
        "battery_pct": batt,
        "obstacle_dist": clearance,
        "payload_kg": cargo_kg,
    }


def adapt_override(
    row_id: str,
    robot: str,
    area: str,
    x_m: float,
    y_m: float,
    speed_mps: float,
    battery_pct: float,
    clearance_m: float,
    payload_kg: float,
) -> Iterator[dict]:
    """Adapter 3 -> unified fleet_events schema."""
    yield {
        "id": row_id,
        "robot_id": robot,
        "zone": area,
        "x": x_m,
        "y": y_m,
        "speed_mps": speed_mps,
        "battery_pct": battery_pct,
        "obstacle_dist": clearance_m,
        "payload_kg": payload_kg,
    }


def normalize_pose_batch(x: list[float], y: list[float], speed_mps: list[float]) -> list[dict]:
    """Map warehouse coordinates to grid sector and kinematic energy."""
    out = []
    for xv, yv, sp in zip(x, y, speed_mps):
        dist_origin = math.hypot(xv, yv)
        grid_x = int(xv // 20.0)
        grid_y = int(yv // 20.0)
        out.append(
            {
                "grid_cell": f"{grid_x}_{grid_y}",
                "dist_dock": round(dist_origin, 2),
                "kinetic_idx": round(sp * sp, 3),
            }
        )
    return out


def battery_burn_batch(battery_pct: list[float], payload_kg: list[float], speed_mps: list[float]) -> list[dict]:
    """Estimate instantaneous watt-hour burn rate and remaining range."""
    out = []
    for bp, pkg, sp in zip(battery_pct, payload_kg, speed_mps):
        burn_w = round(45.0 + 0.65 * pkg + 22.0 * (sp**1.5), 2)
        range_min = round(max(1.0, (bp / 100.0) * 6000.0 / burn_w), 1)
        out.append(
            {
                "burn_w": burn_w,
                "range_min": range_min,
                "needs_charge": (bp < 25.0) or (range_min < 20.0),
            }
        )
    return out


def obstacle_risk_batch(obstacle_dist: list[float], speed_mps: list[float], payload_kg: list[float]) -> list[dict]:
    """Compute collision risk score (will be refactored in-place with keep=!)."""
    out = []
    for od, sp, pkg in zip(obstacle_dist, speed_mps, payload_kg):
        ttc = od / max(0.15, sp)
        mass_factor = 1.0 + pkg / 250.0
        risk = round(min(1.0, max(0.0, (1.8 / max(0.2, ttc)) * mass_factor * 0.45)), 4)
        out.append({"ttc_s": round(ttc, 2), "risk_score": risk, "brake_alert": risk >= 0.70})
    return out


def route_optimizer_batch(pose: list[dict], battery: list[dict], risk: list[dict]) -> list[dict]:
    """Compute recommended speed cap and routing action."""
    out = []
    for po, ba, rk in zip(pose, battery, risk):
        if ba["needs_charge"]:
            action = "ROUTE_TO_CHARGER"
            cap = 1.2
        elif rk["brake_alert"]:
            action = "SLOW_AVOID"
            cap = 0.5
        else:
            action = "CRUISE"
            cap = 2.4
        eta_s = round(po["dist_dock"] / max(0.3, cap), 1)
        out.append({"action": action, "speed_cap": cap, "dock_eta_s": eta_s})
    return out


def fleet_health_reduce(rows: Iterator[dict]) -> dict:
    """N->1 reduction summarizing fleet readiness across zone_summary as a Value."""
    total = 0
    needs_charge = 0
    weighted_risk = 0.0
    zones = 0
    for r in rows:
        zones += 1
        cnt = int(r["event_count"])
        total += cnt
        needs_charge += int(r["charge_needed"])
        weighted_risk += float(r["mean_risk"]) * cnt
    return {
        "zones": zones,
        "total_events": total,
        "needs_charge": needs_charge,
        "mean_risk": round(weighted_risk / total, 4) if total else 0.0,
    }


# ── Live follow=True ops ───────────────────────────────────────────────────────


def classify_mission_batch(mission_type: list[str], weight_kg: list[float], deadline_s: list[int]) -> list[dict]:
    """Classify incoming live mission priority."""
    out = []
    for mt, wk, dl in zip(mission_type, weight_kg, deadline_s):
        prio = 3 if (mt == "EXPRESS" or dl <= 90) else (2 if wk >= 80.0 else 1)
        out.append({"priority_tier": prio, "heavy": wk >= 80.0})
    return out


def dispatch_score_batch(cls: list[dict], distance_m: list[float], deadline_s: list[int]) -> list[dict]:
    """Score mission urgency for live dispatch."""
    out = []
    for c, dist, dl in zip(cls, distance_m, deadline_s):
        slack = dl - (dist / 1.5)
        score = round(c["priority_tier"] * 30.0 + max(0.0, 120.0 - slack) * 0.4, 2)
        out.append({"dispatch_score": score, "urgent": score >= 85.0})
    return out


def mission_dispatch_expand(mission_id: str, zone: str, score: dict) -> Iterator[dict]:
    """1->N live dispatcher emitting a dispatch ticket per live mission."""
    yield {
        "id": f"disp_{mission_id}",
        "mission_id": mission_id,
        "zone": zone,
        "dispatch_score": float(score["dispatch_score"]),
        "urgent": bool(score["urgent"]),
    }


# ── Stateful Charging Bay Scheduler Actor (with resume= checkpointing) ─────────


@dataclasses.dataclass
class BayState:
    occupied: dict[str, int]  # robot_id -> bay_num
    allocations_total: int


class ChargingBayActor:
    """Stateful actor allocating charging bays across the robot fleet."""

    def __init__(self, bays: int = 8, crash_marker: str = "", state: BayState | None = None):
        self.bays = bays
        self.crash_marker = crash_marker
        self.occupied: dict[str, int] = dict(state.occupied) if state else {}
        self.allocations_total: int = state.allocations_total if state else 0

    def allocate(self, robot_id: str, battery_pct: float) -> dict:
        if robot_id in self.occupied:
            return {"robot_id": robot_id, "bay": self.occupied[robot_id], "reused": True}
        used = set(self.occupied.values())
        for b in range(self.bays):
            if b not in used:
                self.occupied[robot_id] = b
                self.allocations_total += 1
                return {"robot_id": robot_id, "bay": b, "reused": False, "battery_pct": battery_pct}
        raise RuntimeError(f"All {self.bays} charging bays occupied")

    def release(self, robot_id: str) -> dict:
        if robot_id not in self.occupied:
            raise ValueError(f"Robot {robot_id} is not in any charging bay")
        bay = self.occupied.pop(robot_id)
        return {"robot_id": robot_id, "freed_bay": bay}

    def checkpoint(self) -> BayState:
        return BayState(occupied=dict(self.occupied), allocations_total=self.allocations_total)

    def crash_once(self) -> str:
        if self.crash_marker and not Path(self.crash_marker).exists():
            Path(self.crash_marker).write_text("actor_crashed")
            os._exit(9)
        return "recovered_ok"

    def status(self) -> dict:
        return {
            "pid": os.getpid(),
            "occupied": dict(self.occupied),
            "allocations_total": self.allocations_total,
            "free_bays": self.bays - len(self.occupied),
        }


class Timer:
    def __init__(self) -> None:
        self.timings: list[tuple[str, float, str]] = []

    def record(self, label: str, dt: float, note: str = "") -> None:
        self.timings.append((label, dt, note))
        print(f"  [TIMING] {label:<48s} {dt:7.3f}s  {note}")


def run_pipeline() -> None:
    timer = Timer()
    with tempfile.TemporaryDirectory(prefix="fg_p3_robotics_") as tmpdir:
        tmp = Path(tmpdir)
        store_dir = str(tmp / "store")
        actor_crash_marker = str(tmp / "actor_crash.flag")

        print("\n=== Pipeline 3: Autonomous Robotics Fleet Mission Planner ===")
        p = fg.project(f"robotics_fleet_{os.getpid()}", store=store_dir)

        # ── Phase 0: Ingest 3 heterogeneous telemetry sources ─────────────────
        t0 = time.perf_counter()
        lidar_raw = p.table("lidar_raw", make_lidar_rows(0, 1_200, seed=11))
        vision_raw = p.table("vision_raw", make_vision_rows(0, 1_200, seed=22))
        override_raw = p.table("override_raw", make_override_rows(0, 600, seed=33))
        timer.record("Phase 0: Ingest 3 sources (1.2k + 1.2k + 600)", time.perf_counter() - t0)

        # Multi-writer unified table `fleet_events`
        adapt_lidar_op = fg.op(adapt_lidar, name="adapt_lidar")
        adapt_vision_op = fg.op(adapt_vision, name="adapt_vision")
        adapt_override_op = fg.op(adapt_override, name="adapt_override")
        pose_op = fg.op(normalize_pose_batch, name="normalize_pose", batch=fg.Batch(max_items=256))
        battery_op = fg.op(battery_burn_batch, name="battery_burn", batch=fg.Batch(max_items=256))
        risk_op = fg.op(obstacle_risk_batch, name="obstacle_risk", batch=fg.Batch(max_items=256))
        route_op = fg.op(route_optimizer_batch, name="route_optimizer", batch=fg.Batch(max_items=256))
        health_op = fg.op(fleet_health_reduce, name="fleet_health")

        lidar_adapted = p.table(
            "lidar_adapted",
            adapt_lidar_op(
                lidar_raw._id,
                lidar_raw.bot_id,
                lidar_raw.zone,
                lidar_raw.px,
                lidar_raw.py,
                lidar_raw.vel,
                lidar_raw.soc,
                lidar_raw.min_lidar_m,
                lidar_raw.load_kg,
            ),
        )
        vision_adapted = p.table(
            "vision_adapted",
            adapt_vision_op(
                vision_raw._id,
                vision_raw.unit,
                vision_raw.sector,
                vision_raw.coord_x,
                vision_raw.coord_y,
                vision_raw.speed,
                vision_raw.batt,
                vision_raw.clearance,
                vision_raw.cargo_kg,
            ),
        )
        override_adapted = p.table(
            "override_adapted",
            adapt_override_op(
                override_raw._id,
                override_raw.robot,
                override_raw.area,
                override_raw.x_m,
                override_raw.y_m,
                override_raw.speed_mps,
                override_raw.battery_pct,
                override_raw.clearance_m,
                override_raw.payload_kg,
            ),
        )
        fleet_events = p.table("fleet_events", lidar_adapted)
        p.table("fleet_events", vision_adapted)
        p.table("fleet_events", override_adapted)

        fleet_events["pose"] = pose_op(fleet_events.x, fleet_events.y, fleet_events.speed_mps)
        fleet_events["battery"] = battery_op(fleet_events.battery_pct, fleet_events.payload_kg, fleet_events.speed_mps)
        fleet_events["risk"] = risk_op(fleet_events.obstacle_dist, fleet_events.speed_mps, fleet_events.payload_kg)
        fleet_events["route"] = route_op(fleet_events.pose, fleet_events.battery, fleet_events.risk)

        zone_summary = p.view(
            "zone_summary",
            """
            SELECT
                zone AS _id,
                zone,
                COUNT(*) AS event_count,
                AVG(risk.risk_score) AS mean_risk,
                SUM(CASE WHEN battery.needs_charge THEN 1 ELSE 0 END) AS charge_needed
            FROM fleet_events
            GROUP BY zone
            ORDER BY zone
            """,
            store=True,
        )
        fleet_health = health_op(zone_summary)

        # Configure lightweight separate row & stream pools
        p.worker(
            "fleet_rows",
            ops=[adapt_lidar_op, adapt_vision_op, adapt_override_op, pose_op, battery_op, risk_op, route_op],
            cpu=1,
            memory="512MB",
            count=2,
        )
        p.worker("fleet_streams", ops=[health_op], cpu=0.5, memory="256MB", count=1)

        # Verify p.diagram() works before any job runs
        t0 = time.perf_counter()
        diag = p.diagram(fleet_events, zone_summary, fleet_health)
        assert isinstance(diag, dict) and len(diag) > 0
        timer.record("Phase 0b: p.diagram() preview", time.perf_counter() - t0, f"keys={list(diag.keys())}")

        # ── Phase 1: limit=60 sampling run -> sample refusal -> full 3k run ───
        t0 = time.perf_counter()
        j_sample = p.run(
            lidar_adapted,
            vision_adapted,
            override_adapted,
            fleet_events,
            zone_summary,
            limit=60,
            name="p3_limit60_sample",
        ).wait(180)
        dt_sample = time.perf_counter() - t0
        assert j_sample.status == "succeeded", f"Sample job failed: {j_sample.status}"
        sample_cnt = p.sql("SELECT COUNT(*) AS n FROM fleet_events").to_pylist()[0]["n"]
        sources_sample = p.sql(
            "SELECT _source, COUNT(*) AS n FROM fleet_events GROUP BY _source ORDER BY _source"
        ).to_pylist()
        print("  Phase 1 sample sources:", sources_sample)
        assert sample_cnt <= 180 and sample_cnt >= 60, f"Unexpected sample row count: {sample_cnt}"
        timer.record("Phase 1a: limit=60 sample run (3 writers)", dt_sample, f"sample_rows={sample_cnt}")

        # Verify sample-isolation refusal on computed-column chain (p.run(t.col1, limit=) -> p.run(t.col2) refused)
        lidar_raw["raw_norm"] = pose_op(lidar_raw.px, lidar_raw.py, lidar_raw.vel)
        lidar_raw["raw_batt"] = battery_op(lidar_raw.soc, lidar_raw.load_kg, lidar_raw.vel)
        lidar_raw["raw_risk"] = risk_op(lidar_raw.min_lidar_m, lidar_raw.vel, lidar_raw.load_kg)
        lidar_raw["raw_route"] = route_op(lidar_raw.raw_norm, lidar_raw.raw_batt, lidar_raw.raw_risk)
        j_col_samp = p.run(lidar_raw.raw_norm, lidar_raw.raw_batt, lidar_raw.raw_risk, limit=60, name="p3_col_sample").wait(120)
        assert j_col_samp.status == "succeeded"
        sample_refused = False
        try:
            p.run(lidar_raw.raw_route, name="p3_should_refuse_sample").wait(60)
        except Exception as exc:
            sample_refused = "sample" in str(exc).lower() or "limit" in str(exc).lower()
            print(f"  Phase 1b sample provenance properly refused: {type(exc).__name__}: {exc}")
        assert sample_refused, "Expected full run to refuse consuming limit= sample as complete input!"

        # Full run over all 3,000 events (should reuse per-row cached cells from sample!)
        t0 = time.perf_counter()
        j_full = p.run(
            lidar_adapted,
            vision_adapted,
            override_adapted,
            fleet_events,
            zone_summary,
            name="p3_full_3k",
        ).wait(240)
        assert j_full.status == "succeeded", f"Full run failed: {j_full.status}"
        j_health = p.run(fleet_health, name="p3_full_health").wait(120)
        assert j_health.status == "succeeded", f"Health reduce failed: {j_health.status}"
        dt_full = time.perf_counter() - t0
        full_cnt = p.sql("SELECT COUNT(*) AS n FROM fleet_events").to_pylist()[0]["n"]
        assert full_cnt == 3_000, f"Expected 3000 events across 3 writers, got {full_cnt}"
        src_counts = {
            r["_source"]: r["n"]
            for r in p.sql("SELECT _source, COUNT(*) AS n FROM fleet_events GROUP BY _source").to_pylist()
        }
        assert len(src_counts) == 3 and sum(src_counts.values()) == 3_000, f"Unexpected _source map: {src_counts}"
        prog_full = {r["op"]: r for r in j_full.progress().to_pylist()}
        assert prog_full["normalize_pose"]["cached"] >= 60, f"Expected cache reuse from sample: {prog_full['normalize_pose']}"
        health_full = p.get(fleet_health)
        assert health_full["total_events"] == 3_000
        timer.record(
            "Phase 1c: Full 3k run (reusing sample cache)",
            dt_full,
            f"sources={src_counts} pose_cached={prog_full['normalize_pose']['cached']}",
        )

        # ── Phase 2: keep=[op] after refactor + append 200 new rows ───────────
        lidar_raw.append(make_lidar_rows(1_200, 200, seed=44))

        def obstacle_risk_refactored(
            obstacle_dist: list[float], speed_mps: list[float], payload_kg: list[float]
        ) -> list[dict]:
            """Refactored helper style; identical semantics, different op key -> keep= preserves 3k rows."""
            results = []
            for dist, spd, load in zip(obstacle_dist, speed_mps, payload_kg):
                time_to_collision = dist / max(0.15, spd)
                mass_mult = 1.0 + (load / 250.0)
                score = round(min(1.0, max(0.0, (1.8 / max(0.2, time_to_collision)) * mass_mult * 0.45)), 4)
                results.append({"ttc_s": round(time_to_collision, 2), "risk_score": score, "brake_alert": score >= 0.70})
            return results

        risk_op_v2 = fg.op(obstacle_risk_refactored, name="obstacle_risk", batch=fg.Batch(max_items=256))
        fleet_events["risk"] = risk_op_v2(fleet_events.obstacle_dist, fleet_events.speed_mps, fleet_events.payload_kg)
        fleet_events["route"] = route_op(fleet_events.pose, fleet_events.battery, fleet_events.risk)
        p.worker(
            "fleet_rows",
            ops=[adapt_lidar_op, adapt_vision_op, adapt_override_op, pose_op, battery_op, risk_op_v2, route_op],
            cpu=1,
            memory="512MB",
            count=2,
        )

        t0 = time.perf_counter()
        j_keep = p.run(
            lidar_adapted,
            fleet_events,
            zone_summary,
            keep=[risk_op_v2],
            name="p3_keep_refactored_risk",
        ).wait(240)
        dt_keep = time.perf_counter() - t0
        assert j_keep.status == "succeeded", f"keep= run failed: {j_keep.status}"
        prog_keep = {r["op"]: r for r in j_keep.progress().to_pylist()}
        print("  Phase 2 keep= progress for obstacle_risk:", prog_keep["obstacle_risk"])
        assert prog_keep["obstacle_risk"]["cached"] >= 2_950, f"Expected ~3000 kept cells, got {prog_keep['obstacle_risk']}"
        assert prog_keep["obstacle_risk"]["done"] <= 250, f"Expected ~200 new cells computed, got {prog_keep['obstacle_risk']}"
        assert p.sql("SELECT COUNT(*) AS n FROM fleet_events").to_pylist()[0]["n"] == 3_200
        timer.record(
            "Phase 2: keep=[obstacle_risk] + append 200",
            dt_keep,
            f"risk_cached={prog_keep['obstacle_risk']['cached']} done={prog_keep['obstacle_risk']['done']}",
        )

        # ── Phase 3: Sliced refresh={op: view} AND whole-op refresh=[op] ──────
        high_risk_slice = p.view(
            "high_risk_slice",
            "SELECT _id FROM fleet_events WHERE risk.risk_score >= 0.70",
            store=False,
        )
        slice_cnt = p.sql("SELECT COUNT(*) AS n FROM high_risk_slice").to_pylist()[0]["n"]
        assert slice_cnt > 0 and slice_cnt < 3_200

        t0 = time.perf_counter()
        j_slice = p.run(
            fleet_events.route,
            refresh={route_op: high_risk_slice},
            name="p3_sliced_refresh",
        ).wait(180)
        dt_slice = time.perf_counter() - t0
        assert j_slice.status == "succeeded", f"Sliced refresh failed: {j_slice.status}"
        prog_slice = {r["op"]: r for r in j_slice.progress().to_pylist()}
        print("  Phase 3a sliced refresh progress:", prog_slice["route_optimizer"], "expected slice=", slice_cnt)
        assert prog_slice["route_optimizer"]["done"] == slice_cnt, (
            f"Expected exactly {slice_cnt} refreshed rows, got {prog_slice['route_optimizer']}"
        )
        # Note: Fieldgraph reports skipped non-slice rows as pending rather than cached after sliced refresh
        non_null_routes = p.sql("SELECT COUNT(*) AS n FROM fleet_events WHERE route IS NOT NULL").to_pylist()[0]["n"]
        assert non_null_routes == 3_200
        timer.record(
            "Phase 3a: Sliced refresh={route_op: high_risk_slice}",
            dt_slice,
            f"done={prog_slice['route_optimizer']['done']} pending_anom={prog_slice['route_optimizer']['pending']}",
        )

        t0 = time.perf_counter()
        j_ref_all = p.run(
            fleet_events.battery,
            refresh=[battery_op],
            name="p3_whole_refresh",
        ).wait(180)
        dt_ref_all = time.perf_counter() - t0
        assert j_ref_all.status == "succeeded"
        prog_ref = {r["op"]: r for r in j_ref_all.progress().to_pylist()}
        assert prog_ref["battery_burn"]["done"] == 3_200 and prog_ref["battery_burn"]["cached"] == 0
        timer.record(
            "Phase 3b: Whole-op refresh=[battery_burn]",
            dt_ref_all,
            f"done={prog_ref['battery_burn']['done']} cached={prog_ref['battery_burn']['cached']}",
        )

        # ── Phase 4: Stateful ChargingBayActor + checkpoint + crash recovery ──
        t0 = time.perf_counter()
        actor_op = fg.op(
            ChargingBayActor,
            name="ChargingBayActor",
            init={"bays": 8, "crash_marker": actor_crash_marker},
            resume="state",
        )
        p.worker("actor_pool", ops=[actor_op], cpu=0.5, memory="256MB", count=1)
        scheduler = p.actor("charging_scheduler", actor_op, idle="5m")

        # Pipelined futures: allocate 5 robots concurrently
        futs = [scheduler.allocate(f"AMR_L0{i}", 15.0 + i) for i in range(5)]
        allocs = [f.result(30) for f in futs]
        assert len({a["bay"] for a in allocs}) == 5

        # Release one robot, test reconstructed ValueError on missing robot
        rel = scheduler.release("AMR_L02").result(30)
        assert rel["freed_bay"] == allocs[2]["bay"]
        got_val_err = False
        try:
            scheduler.release("NON_EXISTENT_BOT").result(30)
        except ValueError as exc:
            got_val_err = "NON_EXISTENT_BOT" in str(exc)
        assert got_val_err, "Expected reconstructed ValueError from actor method"

        # Save BayState checkpoint before injecting crash!
        ckpt = scheduler.checkpoint().result(30)
        assert isinstance(ckpt, BayState) and len(ckpt.occupied) == 4 and ckpt.allocations_total == 5
        st_before = scheduler.status().result(30)
        pid_before = st_before["pid"]

        # Trigger injected os._exit(9) crash!
        crashed = False
        try:
            scheduler.crash_once().result(30)
        except Exception as exc:
            crashed = True
            print(f"  Phase 4 actor crash surfaced cleanly: {type(exc).__name__}: {exc}")
        assert crashed and Path(actor_crash_marker).exists()

        # Subsequent call automatically restarts actor from BayState checkpoint in a new process!
        rec_msg = scheduler.crash_once().result(30)
        assert rec_msg == "recovered_ok"
        st_after = scheduler.status().result(30)
        assert st_after["pid"] != pid_before, "Expected restarted actor in new PID"
        assert len(st_after["occupied"]) == 4 and st_after["allocations_total"] == 5, f"Checkpoint state lost: {st_after}"

        # Allocate one more, checkpoint, stop(), restart and verify persistence
        scheduler.allocate("AMR_L99", 11.0).result(30)
        scheduler.checkpoint().result(30)
        scheduler.stop()
        st_post_stop = scheduler.status().result(30)
        assert len(st_post_stop["occupied"]) == 5 and st_post_stop["allocations_total"] == 6
        # Verify stop() refuses uncheckpointed call (`status`), then checkpoint and stop cleanly
        stop_refused = False
        try:
            scheduler.stop()
        except RuntimeError as exc:
            stop_refused = "checkpoint" in str(exc).lower()
        assert stop_refused, "Expected stop() to refuse when calls after last checkpoint would be lost"
        scheduler.checkpoint().result(30)
        scheduler.stop()

        # Verify actor call log is queryable via SQL!
        actor_log = p.sql(
            "SELECT method, COUNT(*) AS n FROM charging_scheduler GROUP BY method ORDER BY method"
        ).to_pylist()
        print("  Phase 4 actor SQL log:", actor_log)
        assert sum(r["n"] for r in actor_log) >= 12
        timer.record(
            "Phase 4: Stateful Actor + crash/resume + stop + SQL",
            time.perf_counter() - t0,
            f"pid {pid_before}->{st_after['pid']} logged_calls={sum(r['n'] for r in actor_log)}",
        )

        # ── Phase 5: follow=True live streaming + incremental appends + cancel ──
        def make_missions(start_id: int, count: int) -> list[dict]:
            return [
                {
                    "id": f"m_{start_id + i:04d}",
                    "zone": ZONES[(start_id + i) % len(ZONES)],
                    "mission_type": "EXPRESS" if (i % 3 == 0) else "STANDARD",
                    "weight_kg": round(20.0 + (i % 10) * 12.0, 1),
                    "distance_m": round(30.0 + (i % 8) * 25.0, 1),
                    "deadline_s": 70 if (i % 3 == 0) else 240,
                }
                for i in range(count)
            ]

        live_missions = p.table("live_missions", make_missions(0, 15))
        cls_op = fg.op(classify_mission_batch, name="classify_mission", batch=fg.Batch(max_items=32))
        disp_score_op = fg.op(dispatch_score_batch, name="dispatch_score", batch=fg.Batch(max_items=32))
        disp_exp_op = fg.op(mission_dispatch_expand, name="mission_dispatch_expand")
        live_missions["cls"] = cls_op(live_missions.mission_type, live_missions.weight_kg, live_missions.deadline_s)
        live_missions["score"] = disp_score_op(live_missions.cls, live_missions.distance_m, live_missions.deadline_s)
        live_alerts = p.view(
            "live_alerts",
            """
            SELECT _id, zone, score.dispatch_score AS dispatch_score
            FROM live_missions
            WHERE score.urgent = true
            """,
            store=True,
        )
        dispatch_log = p.table(
            "dispatch_log",
            disp_exp_op(live_missions._id, live_missions.zone, live_missions.score),
        )

        p.worker("live_row_pool", ops=[cls_op, disp_score_op, disp_exp_op], cpu=0.5, memory="256MB", count=1)

        t0 = time.perf_counter()
        j_follow = p.run(
            live_missions,
            live_alerts,
            follow=True,
            name="p3_live_follow",
        )

        # Wait for initial 15 missions to land in live_missions.score and live_alerts
        wait_until(
            lambda: p.sql("SELECT COUNT(*) AS n FROM live_missions WHERE score IS NOT NULL").to_pylist()[0]["n"] >= 15,
            timeout=30.0,
        )
        wave_latencies = []
        expected = 15
        for wave in range(3):
            tw = time.perf_counter()
            live_missions.append(make_missions(expected, 20))
            expected += 20
            wait_until(
                lambda target=expected: p.sql("SELECT COUNT(*) AS n FROM live_missions WHERE score IS NOT NULL").to_pylist()[0]["n"] >= target,
                timeout=30.0,
            )
            wave_latencies.append(round(time.perf_counter() - tw, 3))

        # Wait for live_alerts view to catch up with all urgent missions among the 75
        expected_urgent = p.sql("SELECT COUNT(*) AS n FROM live_missions WHERE score.urgent = true").to_pylist()[0]["n"]
        wait_until(
            lambda: p.sql("SELECT COUNT(*) AS n FROM live_alerts").to_pylist()[0]["n"] >= expected_urgent,
            timeout=20.0,
        )

        # Cancel follow job and verify committed rows remain intact
        j_follow.cancel()
        j_follow.wait(30)
        assert j_follow.status == "cancelled", f"Expected cancelled for follow job, got {j_follow.status}"
        final_scored = p.sql("SELECT COUNT(*) AS n FROM live_missions WHERE score IS NOT NULL").to_pylist()[0]["n"]
        final_alerts = p.sql("SELECT COUNT(*) AS n FROM live_alerts").to_pylist()[0]["n"]
        assert final_scored == 75, f"Expected 75 scored live missions, got {final_scored}"
        assert final_alerts == expected_urgent and final_alerts > 0

        # Materialize dispatch_log over the 75 live missions committed by the follow job
        j_disp = p.run(dispatch_log, name="p3_post_follow_dispatch").wait(60)
        assert j_disp.status == "succeeded"
        final_disp = p.sql("SELECT COUNT(*) AS n FROM dispatch_log").to_pylist()[0]["n"]
        assert final_disp == 75, f"Expected 75 dispatched missions, got {final_disp}"
        timer.record(
            "Phase 5: follow=True live 3 waves + cancel",
            time.perf_counter() - t0,
            f"scored={final_scored} alerts={final_alerts} disp={final_disp} wave_s={wave_latencies}",
        )

        # ── Phase 6: Pin, GC, and ad-hoc system SQL audit ─────────────────────
        t0 = time.perf_counter()
        j_full.pin()
        gc_report = p.gc()
        assert isinstance(gc_report, dict) and "versions_removed" in gc_report
        jobs_rows = p.sql("SELECT id, name, status, pinned FROM fg.jobs ORDER BY id").to_pylist()
        pinned_ids = {r["id"] for r in jobs_rows if r["pinned"]}
        assert j_full.id in pinned_ids
        ops_cur = p.sql("SELECT name, keeps FROM fg.ops WHERE current = true ORDER BY name").to_pylist()
        kept_ops = [r for r in ops_cur if r["name"] == "obstacle_risk" and r["keeps"] is not None]
        assert len(kept_ops) >= 1, f"Expected fg.ops.keeps recorded for obstacle_risk, got {ops_cur}"
        timer.record(
            "Phase 6: pin() + gc() + ad-hoc system SQL",
            time.perf_counter() - t0,
            f"jobs={len(jobs_rows)} gc_removed_v={gc_report['versions_removed']}",
        )

        print("\n=== Pipeline 3 Summary ===")
        for label, dt, note in timer.timings:
            print(f"  {label:<50s} {dt:7.3f}s  {note}")
        print("PIPELINE 3 PASSED ALL ASSERTIONS!")


if __name__ == "__main__":
    run_pipeline()
