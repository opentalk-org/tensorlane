from __future__ import annotations

import math
from collections.abc import Iterator

from ops._types import (
    BatteryBurn,
    BayAllocation,
    DispatchScore,
    DispatchTicket,
    FleetEvent,
    FleetHealth,
    LidarReading,
    MissionClass,
    NormalizedPose,
    ObstacleRisk,
    OverrideReading,
    RoutePlan,
    VisionReading,
    ZoneSummary,
)


def adapt_lidar(row: LidarReading) -> FleetEvent:
    return FleetEvent(
        row.id, row.bot_id, row.zone, row.px, row.py, row.vel, row.soc, row.min_lidar_m, row.load_kg
    )


def adapt_vision(row: VisionReading) -> FleetEvent:
    return FleetEvent(
        row.id,
        row.unit,
        row.sector,
        row.coord_x,
        row.coord_y,
        row.speed,
        row.batt,
        row.clearance,
        row.cargo_kg,
    )


def adapt_override(row: OverrideReading) -> FleetEvent:
    return FleetEvent(
        row.id,
        row.robot,
        row.area,
        row.x_m,
        row.y_m,
        row.speed_mps,
        row.battery_pct,
        row.clearance_m,
        row.payload_kg,
    )


def normalize_pose_batch(x: list[float], y: list[float], speed_mps: list[float]) -> list[NormalizedPose]:
    """Map warehouse coordinates to grid sector and kinematic energy."""
    out = []
    for xv, yv, sp in zip(x, y, speed_mps, strict=True):
        dist_origin = math.hypot(xv, yv)
        grid_x = int(xv // 20.0)
        grid_y = int(yv // 20.0)
        out.append(
            NormalizedPose(
                grid_cell=f"{grid_x}_{grid_y}", dist_dock=round(dist_origin, 2), kinetic_idx=round(sp * sp, 3)
            )
        )
    return out


def battery_burn_batch(
    battery_pct: list[float], payload_kg: list[float], speed_mps: list[float]
) -> list[BatteryBurn]:
    """Estimate instantaneous watt-hour burn rate and remaining range."""
    out = []
    for bp, pkg, sp in zip(battery_pct, payload_kg, speed_mps, strict=True):
        burn_w = round(45.0 + 0.65 * pkg + 22.0 * sp**1.5, 2)
        range_min = round(max(1.0, bp / 100.0 * 6000.0 / burn_w), 1)
        out.append(
            BatteryBurn(burn_w=burn_w, range_min=range_min, needs_charge=bp < 25.0 or range_min < 20.0)
        )
    return out


def obstacle_risk_batch(
    obstacle_dist: list[float], speed_mps: list[float], payload_kg: list[float]
) -> list[ObstacleRisk]:
    """Compute collision risk score."""
    out = []
    for od, sp, pkg in zip(obstacle_dist, speed_mps, payload_kg, strict=True):
        ttc = od / max(0.15, sp)
        mass_factor = 1.0 + pkg / 250.0
        risk = round(min(1.0, max(0.0, 1.8 / max(0.2, ttc) * mass_factor * 0.45)), 4)
        out.append(ObstacleRisk(ttc_s=round(ttc, 2), risk_score=risk, brake_alert=risk >= 0.7))
    return out


def route_optimizer_batch(
    pose: list[NormalizedPose],
    battery: list[BatteryBurn],
    risk: list[ObstacleRisk],
    ids: list[str],
    robots: list[str],
    zones: list[str],
    charge: list[float],
) -> list[RoutePlan]:
    """Compute recommended speed cap and routing action."""
    out = []
    for po, ba, rk, rid, robot, zone, pct in zip(
        pose, battery, risk, ids, robots, zones, charge, strict=True
    ):
        # Braking takes priority even when the robot needs charging.
        if rk.brake_alert:
            action = "SLOW_AVOID"
            cap = 0.5
        elif ba.needs_charge:
            action = "ROUTE_TO_CHARGER"
            cap = 1.2
        else:
            action = "CRUISE"
            cap = 2.4
        eta_s = round(po.dist_dock / max(0.3, cap), 1)
        out.append(
            RoutePlan(
                id=rid,
                robot_id=robot,
                zone=zone,
                battery_pct=pct,
                risk_score=rk.risk_score,
                needs_charge=ba.needs_charge,
                action=action,
                speed_cap=cap,
                dock_eta_s=eta_s,
            )
        )
    return out


def fleet_health_reduce(rows: Iterator[ZoneSummary]) -> FleetHealth:
    """Weight zone risk by the number of events in each zone."""
    total = 0
    needs_charge = 0
    weighted_risk = 0.0
    zones = 0
    for r in rows:
        zones += 1
        cnt = int(r.event_count)
        total += cnt
        needs_charge += int(r.charge_needed or 0)
        weighted_risk += float(r.mean_risk or 0.0) * cnt
    return FleetHealth(
        zones=zones,
        total_events=total,
        needs_charge=needs_charge,
        mean_risk=round(weighted_risk / total, 4) if total else 0.0,
    )


def classify_mission_batch(
    mission_type: list[str], weight_kg: list[float], deadline_s: list[int]
) -> list[MissionClass]:
    """Classify incoming live mission priority."""
    out = []
    for mt, wk, dl in zip(mission_type, weight_kg, deadline_s, strict=True):
        prio = 3 if mt == "EXPRESS" or dl <= 90 else 2 if wk >= 80.0 else 1
        out.append(MissionClass(priority_tier=prio, heavy=wk >= 80.0))
    return out


def dispatch_score_batch(
    cls: list[MissionClass], distance_m: list[float], deadline_s: list[int]
) -> list[DispatchScore]:
    """Score mission urgency for live dispatch."""
    out = []
    for c, dist, dl in zip(cls, distance_m, deadline_s, strict=True):
        slack = dl - dist / 1.5
        score = round(c.priority_tier * 30.0 + max(0.0, 120.0 - slack) * 0.4, 2)
        out.append(DispatchScore(dispatch_score=score, urgent=score >= 85.0))
    return out


def mission_dispatch_expand(mission_id: str, zone: str, score: DispatchScore) -> Iterator[DispatchTicket]:
    """Emit a dispatch ticket for each incoming mission."""
    yield DispatchTicket(
        id=f"disp_{mission_id}",
        mission_id=mission_id,
        zone=zone,
        dispatch_score=float(score.dispatch_score),
        urgent=bool(score.urgent),
    )


class ChargingBayActor:
    def __init__(self, bays: int) -> None:
        self.bays = bays
        self.occupied: dict[str, int] = {}

    def __call__(self, robot_id: str, battery_pct: float | None) -> BayAllocation:
        if battery_pct is None:
            raise ValueError("Missing state of charge")
        if robot_id in self.occupied:
            return BayAllocation(robot_id, self.occupied[robot_id], True, battery_pct)
        used = set(self.occupied.values())
        for bay in range(self.bays):
            if bay not in used:
                self.occupied[robot_id] = bay
                return BayAllocation(robot_id, bay, False, battery_pct)
        raise RuntimeError(f"All {self.bays} charging bays occupied")

    def release(self, robot_id: str) -> int:
        return self.occupied.pop(robot_id)
