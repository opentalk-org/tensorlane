from __future__ import annotations

import hashlib
import random

from ops._types import SatelliteTile

REGIONS = ("CentralValley", "MississippiDelta", "GreatPlains", "ColumbiaBasin", "ImperialValley")
CROPS = ("corn", "soybean", "wheat", "alfalfa", "rice", "almonds")


def make_tiles(n: int = 60, start: int = 0, seed: int = 77) -> list[SatelliteTile]:
    rng = random.Random(seed + start)
    size_choices_kb = [8, 16, 32, 64, 128, 256, 512]
    rows = []
    for i in range(start, start + n):
        tid = f"T{i:04d}"
        size_kb = size_choices_kb[i % len(size_choices_kb)]
        poison = "none"
        if tid == "T0017":
            poison = "perm_cal_fail"
        elif tid == "T0042":
            poison = "batch_oom"
        elif tid in {"T0009", "T0023", "T0037"}:
            poison = "flaky_twice"
        rows.append(
            SatelliteTile(
                id=tid,
                region=REGIONS[i % len(REGIONS)],
                crop_type=CROPS[i % len(CROPS)],
                cloud_pct=round(rng.uniform(0.0, 0.65), 3),
                lat=round(rng.uniform(32.0, 47.0), 4),
                lon=round(rng.uniform(-122.0, -88.0), 4),
                captured_day=100 + i % 14,
                payload_bytes=size_kb * 1024,
                poison_mode=poison,
            )
        )
    return rows


def make_raster_payload(id: str, payload_bytes: int) -> bytes:
    """Repeat the same sensor pattern for a known number of bytes."""
    tile_idx = int(id[1:])
    size_kb = payload_bytes // 1024
    seed_block = hashlib.sha256(f"tile-raster-{tile_idx}-{size_kb}".encode()).digest()
    repeats, tail = divmod(payload_bytes, len(seed_block))
    return seed_block * repeats + seed_block[:tail]
