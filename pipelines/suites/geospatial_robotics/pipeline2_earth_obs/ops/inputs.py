from __future__ import annotations

import struct
from collections.abc import Iterator

import numpy as np

from ops._types import EarthObsParcel

MAGIC = b"EO4B"
REGIONS = ("central_valley", "pampas", "loire", "murray_darling")
CROPS = ("wheat", "corn", "soy", "vineyard")


def make_parcel_rows(start_idx: int, count: int, seed: int) -> Iterator[EarthObsParcel]:
    for i in range(start_idx, start_idx + count):
        if i % 10 == 0:
            tier, n_pixels = "large", 262_144  # ~2.0 MB
        elif i % 10 == 5:
            tier, n_pixels = "medium", 51_200  # ~400 KB
        else:
            tier, n_pixels = "small", 8_192  # ~64 KB

        tile_mb = round((12 + 8 * n_pixels) / 1048576, 4)
        yield EarthObsParcel(
            f"PRC-{i:04d}",
            REGIONS[i % len(REGIONS)],
            CROPS[(i // len(REGIONS)) % len(CROPS)],
            round(15.0 + (i % 20) * 12.5, 1),
            tier,
            tile_mb,
            n_pixels,
            seed + i,
        )


def render_tile(seed: int, n_pixels: int) -> bytes:
    """Encode four interleaved uint16 bands in the EO4B file format."""
    rng = np.random.default_rng(seed)
    # 4 bands * uint16 = 8 bytes per pixel
    # n_pixels=8192 -> 64 KB; n_pixels=51200 -> 400 KB; n_pixels=262144 -> 2.0 MB
    red = rng.integers(800, 2600, size=n_pixels, dtype=np.uint16)
    green = rng.integers(1000, 3000, size=n_pixels, dtype=np.uint16)
    blue = rng.integers(600, 1800, size=n_pixels, dtype=np.uint16)
    nir = rng.integers(2400, 6500, size=n_pixels, dtype=np.uint16)
    stacked = np.stack([red, green, blue, nir], axis=1)  # shape (n_pixels, 4)

    return struct.pack("<4sII", MAGIC, n_pixels, 4) + stacked.astype("<u2", copy=False).tobytes()


def preview(id: str) -> bytes:
    idx = int(id.split("-")[1])
    return bytes((idx + j) % 256 for j in range(256)) * 16
