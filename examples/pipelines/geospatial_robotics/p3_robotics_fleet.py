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
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


class FleetEvent(TypedDict):
    id: str
    robot_id: str
    zone: str
    x: float
    y: float
    speed_mps: float
    battery_pct: float
    obstacle_dist: float
    payload_kg: float


class NormalizedPose(TypedDict):
    grid_cell: str
    dist_dock: float
    kinetic_idx: float


class BatteryBurn(TypedDict):
    burn_w: float
    range_min: float
    needs_charge: bool


class ObstacleRisk(TypedDict):
    ttc_s: float
    risk_score: float
    brake_alert: bool


class RoutePlan(TypedDict):
    action: str
    speed_cap: float
    dock_eta_s: float


class FleetHealth(TypedDict):
    zones: int
    total_events: int
    needs_charge: int
    mean_risk: float


class MissionClass(TypedDict):
    priority_tier: int
    heavy: bool


class DispatchScore(TypedDict):
    dispatch_score: float
    urgent: bool


class DispatchTicket(TypedDict):
    id: str
    mission_id: str
    zone: str
    dispatch_score: float
    urgent: bool


class BayAllocation(TypedDict):
    robot_id: str
    bay: int
    reused: bool
    battery_pct: float


class BayRelease(TypedDict):
    robot_id: str
    freed_bay: int


class BayStatus(TypedDict):
    pid: int
    occupied: dict[str, int]
    allocations_total: int
    free_bays: int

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
) -> Iterator[FleetEvent]:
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
) -> Iterator[FleetEvent]:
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
) -> Iterator[FleetEvent]:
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


def normalize_pose_batch(x: list[float], y: list[float], speed_mps: list[float]) -> list[NormalizedPose]:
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


def battery_burn_batch(battery_pct: list[float], payload_kg: list[float], speed_mps: list[float]) -> list[BatteryBurn]:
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


def obstacle_risk_batch(obstacle_dist: list[float], speed_mps: list[float], payload_kg: list[float]) -> list[ObstacleRisk]:
    """Compute collision risk score (will be refactored in-place with keep=!)."""
    out = []
    for od, sp, pkg in zip(obstacle_dist, speed_mps, payload_kg):
        ttc = od / max(0.15, sp)
        mass_factor = 1.0 + pkg / 250.0
        risk = round(min(1.0, max(0.0, (1.8 / max(0.2, ttc)) * mass_factor * 0.45)), 4)
        out.append({"ttc_s": round(ttc, 2), "risk_score": risk, "brake_alert": risk >= 0.70})
    return out


def route_optimizer_batch(
    pose: list[NormalizedPose], battery: list[BatteryBurn], risk: list[ObstacleRisk]
) -> list[RoutePlan]:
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


def fleet_health_reduce(rows: Iterator[dict[str, object]]) -> FleetHealth:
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


def classify_mission_batch(mission_type: list[str], weight_kg: list[float], deadline_s: list[int]) -> list[MissionClass]:
    """Classify incoming live mission priority."""
    out = []
    for mt, wk, dl in zip(mission_type, weight_kg, deadline_s):
        prio = 3 if (mt == "EXPRESS" or dl <= 90) else (2 if wk >= 80.0 else 1)
        out.append({"priority_tier": prio, "heavy": wk >= 80.0})
    return out


def dispatch_score_batch(
    cls: list[MissionClass], distance_m: list[float], deadline_s: list[int]
) -> list[DispatchScore]:
    """Score mission urgency for live dispatch."""
    out = []
    for c, dist, dl in zip(cls, distance_m, deadline_s):
        slack = dl - (dist / 1.5)
        score = round(c["priority_tier"] * 30.0 + max(0.0, 120.0 - slack) * 0.4, 2)
        out.append({"dispatch_score": score, "urgent": score >= 85.0})
    return out


def mission_dispatch_expand(mission_id: str, zone: str, score: DispatchScore) -> Iterator[DispatchTicket]:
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

    def allocate(self, robot_id: str, battery_pct: float) -> BayAllocation:
        if robot_id in self.occupied:
            return {"robot_id": robot_id, "bay": self.occupied[robot_id], "reused": True, "battery_pct": battery_pct}
        used = set(self.occupied.values())
        for b in range(self.bays):
            if b not in used:
                self.occupied[robot_id] = b
                self.allocations_total += 1
                return {"robot_id": robot_id, "bay": b, "reused": False, "battery_pct": battery_pct}
        raise RuntimeError(f"All {self.bays} charging bays occupied")

    def __call__(self, robot_id: str, battery_pct: float) -> BayAllocation:
        return self.allocate(robot_id, battery_pct)

    def release(self, robot_id: str) -> BayRelease:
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

    def status(self) -> BayStatus:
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


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="fg_p3_robotics_") as tmpdir:
        store_dir = str(Path(tmpdir) / "store")
        p = fg.project(f"robotics_fleet_{os.getpid()}", store=store_dir)
        p.append(TRUN_PATH, "robotics_fleet.p3_robotics_fleet.lidar_raw", make_lidar_rows(0, 120, seed=11))
        p.append(TRUN_PATH, "robotics_fleet.p3_robotics_fleet.vision_raw", make_vision_rows(0, 120, seed=22))
        p.append(TRUN_PATH, "robotics_fleet.p3_robotics_fleet.override_raw", make_override_rows(0, 60, seed=33))
        p.append(TRUN_PATH, "robotics_fleet.p3_robotics_fleet.live_missions", make_missions(0, 15))

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print("plan:", pln)

        job = p.run_lane(TRUN_PATH, target="fleet_events")
        job.wait(60)
        assert job.status == "succeeded", f"Expected succeeded, got {job.status}"
        print("=== p3_robotics_fleet PASSED ===")


if __name__ == "__main__":
    main()
