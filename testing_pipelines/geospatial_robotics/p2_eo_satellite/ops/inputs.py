from __future__ import annotations

import io
import random
from collections.abc import Iterator

import numpy as np

from ops._types import LandParcel, SatelliteScene, WeatherStation

REGIONS = tuple(f"REG_{i}" for i in range(8))
BIOMES = (
    "BOREAL_FOREST",
    "MEDITERRANEAN",
    "CROPLAND",
    "CHAPARRAL",
    "SAVANNA",
    "ALPINE",
    "TEMPERATE",
    "SEMI_ARID",
)


def stations() -> list[WeatherStation]:
    weather = []
    for i, reg in enumerate(REGIONS):
        weather.append(
            WeatherStation(
                id=f"wx_{reg}",
                region=reg,
                biome=BIOMES[i],
                temp_c=round(18.0 + 3.2 * i, 1),
                humidity_pct=round(62.0 - 5.5 * i, 1),
                wind_kph=round(8.0 + 4.1 * (i % 5), 1),
                drought_index=round(0.2 + 0.1 * i, 2),
            )
        )
    return weather


def land_parcels(count: int, seed: int) -> list[LandParcel]:
    py_rng = random.Random(seed)
    parcels = []
    for i in range(count):
        reg = REGIONS[i % len(REGIONS)]
        parcels.append(
            LandParcel(
                id=f"parcel_{i:04d}",
                region=reg,
                land_use=["TIMBER", "WHEAT", "VINEYARD", "ORCHARD", "RESERVE"][i % 5],
                area_ha=round(py_rng.uniform(25.0, 850.0), 1),
                fuel_load=round(py_rng.uniform(0.2, 0.95), 3),
                grid_cell=i % 16,
            )
        )
    return parcels


def observations(n_scenes: int) -> Iterator[SatelliteScene]:
    for i in range(n_scenes):
        reg = REGIONS[i % len(REGIONS)]
        day = i // len(REGIONS)
        yield SatelliteScene(
            id=f"scene_{i:04d}",
            region=reg,
            day=day,
            solar_zenith=round(22.0 + 0.6 * day + i % 5, 2),
            sensor="SENTINEL2_L1C" if i % 2 == 0 else "LANDSAT9_L1",
            corrupted=i == 137,
            ordinal=i,
        )


def render_scene(i: int, day: int, seed: int) -> bytes:
    rng = np.random.default_rng([seed, i])
    dryness = 0.15 + 0.08 * (i % len(REGIONS)) + 0.008 * day
    blue = rng.uniform(0.05, 0.18, size=(64, 64)).astype(np.float32)
    red = rng.uniform(0.08, 0.25 + 0.15 * dryness, size=(64, 64)).astype(np.float32)
    nir = rng.uniform(0.35 - 0.18 * dryness, 0.78 - 0.2 * dryness, size=(64, 64)).astype(np.float32)
    swir = rng.uniform(0.1 + 0.18 * dryness, 0.35 + 0.28 * dryness, size=(64, 64)).astype(np.float32)
    if i % 7 == 0:
        blue[8:40, 8:40] = 0.85
        red[8:40, 8:40] = 0.82
    n_hot = i % 4 + 1
    for h in range(n_hot):
        r0 = (h * 14 + i % 7 * 2) % 48
        c0 = (h * 11 + i % 5 * 3) % 48
        swir[r0 : r0 + 10, c0 : c0 + 10] += 0.35
        nir[r0 : r0 + 10, c0 : c0 + 10] = np.clip(nir[r0 : r0 + 10, c0 : c0 + 10] - 0.22, 0.02, 1.0)
    tile = io.BytesIO()
    np.savez(tile, blue=blue, red=red, nir=nir, swir=swir)
    return tile.getvalue()
