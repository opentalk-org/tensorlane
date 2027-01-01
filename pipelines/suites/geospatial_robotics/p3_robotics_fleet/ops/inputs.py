from __future__ import annotations

import random

from ops._types import LidarReading, LiveMission, OverrideReading, VisionReading

ZONES = ("AISLE_A", "AISLE_B", "DOCK_NORTH", "DOCK_SOUTH", "PACKING", "COLD_STORAGE")


def make_lidar_rows(start: int, count: int, seed: int) -> list[LidarReading]:
    rng = random.Random(seed)
    return [
        LidarReading(
            id=f"lid_{start + i:05d}",
            bot_id=f"AMR_L{(start + i) % 40:02d}",
            zone=ZONES[(start + i) % len(ZONES)],
            px=round(rng.uniform(0.0, 200.0), 2),
            py=round(rng.uniform(0.0, 120.0), 2),
            vel=round(rng.uniform(0.2, 2.8), 2),
            soc=round(rng.uniform(12.0, 99.0), 1),
            min_lidar_m=round(rng.uniform(0.25, 8.0), 2),
            load_kg=round(rng.uniform(0.0, 150.0), 1),
        )
        for i in range(count)
    ]


def make_vision_rows(start: int, count: int, seed: int) -> list[VisionReading]:
    rng = random.Random(seed)
    return [
        VisionReading(
            id=f"vis_{start + i:05d}",
            unit=f"AMR_V{(start + i) % 35:02d}",
            sector=ZONES[(start + i + 2) % len(ZONES)],
            coord_x=round(rng.uniform(0.0, 200.0), 2),
            coord_y=round(rng.uniform(0.0, 120.0), 2),
            speed=round(rng.uniform(0.1, 2.5), 2),
            batt=round(rng.uniform(10.0, 98.0), 1),
            clearance=round(rng.uniform(0.3, 7.5), 2),
            cargo_kg=round(rng.uniform(0.0, 120.0), 1),
        )
        for i in range(count)
    ]


def make_override_rows(start: int, count: int, seed: int) -> list[OverrideReading]:
    rng = random.Random(seed)
    return [
        OverrideReading(
            id=f"ovr_{start + i:05d}",
            robot=f"AMR_M{(start + i) % 15:02d}",
            area=ZONES[(start + i + 4) % len(ZONES)],
            x_m=round(rng.uniform(0.0, 200.0), 2),
            y_m=round(rng.uniform(0.0, 120.0), 2),
            speed_mps=round(rng.uniform(0.0, 1.5), 2),
            battery_pct=round(rng.uniform(15.0, 95.0), 1),
            clearance_m=round(rng.uniform(0.4, 5.0), 2),
            payload_kg=round(rng.uniform(5.0, 180.0), 1),
        )
        for i in range(count)
    ]


def make_missions(start_id: int, count: int) -> list[LiveMission]:
    return [
        LiveMission(
            id=f"m_{start_id + i:04d}",
            zone=ZONES[(start_id + i) % len(ZONES)],
            mission_type="EXPRESS" if i % 3 == 0 else "STANDARD",
            weight_kg=round(20.0 + i % 10 * 12.0, 1),
            distance_m=round(30.0 + i % 8 * 25.0, 1),
            deadline_s=70 if i % 3 == 0 else 240,
        )
        for i in range(count)
    ]
