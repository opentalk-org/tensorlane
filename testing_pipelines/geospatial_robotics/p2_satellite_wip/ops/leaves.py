from __future__ import annotations

import asyncio
import math
from collections.abc import Iterator

from ops._types import (
    BasinInputRow,
    BasinReport,
    ParcelRow,
    SpectralIndices,
    WeatherContext,
)


async def fetch_weather_context(id: str, lat: float, lon: float, captured_day: int) -> WeatherContext:
    """Async meteorological lookup with simulated 20-45ms API latency."""
    delay_ms = 20 + sum(ord(c) for c in id) % 26
    await asyncio.sleep(delay_ms / 1000.0)
    rain_mm = round(max(0.0, 18.0 * math.sin(lat * 0.2 + captured_day * 0.3) + 12.0), 2)
    temp_c = round(24.0 - 0.35 * (lat - 32.0) + 2.0 * math.cos(lon * 0.1), 2)
    et0 = round(max(1.5, 0.22 * temp_c - 0.05 * rain_mm), 2)
    return WeatherContext(rain_mm=rain_mm, temp_c=temp_c, et0=et0)


def compute_ndvi_batch(raster: list[bytes]) -> list[SpectralIndices]:
    """Variable-cost batched spectral index computation over raw raster bytes."""
    results: list[SpectralIndices] = []
    for buf in raster:
        # An odd stride visits every position of the repeating 32-byte sensor pattern.
        step = max(1, len(buf) // 512) | 1
        sample = buf[::step]
        nir = sum(sample[0::3]) / max(1, len(sample[0::3]))
        red = sum(sample[1::3]) / max(1, len(sample[1::3]))
        swir = sum(sample[2::3]) / max(1, len(sample[2::3]))
        ndvi = round((nir - red) / max(1.0, nir + red), 4)
        ndwi = round((nir - swir) / max(1.0, nir + swir), 4)
        results.append(SpectralIndices(ndvi=ndvi, ndwi=ndwi, n_bytes=float(len(buf))))
    return results


def calibrate_reflectance(id: str, spectral: SpectralIndices, poison_mode: str, attempts: int) -> float:
    if poison_mode == "perm_cal_fail":
        raise RuntimeError(f"sensor calibration saturation on {id}")
    if poison_mode == "flaky_twice" and attempts < 3:
        raise ConnectionError(f"transient calibration timeout on {id} after {attempts} attempts")
    ndvi = float(spectral.ndvi)
    return round(max(-1.0, min(1.0, ndvi * 1.12 + 0.38)), 4)


def cloud_adjusted_ndvi(cal_ndvi: float, cloud_pct: float) -> float:
    penalty = 0.25 * cloud_pct
    return round(max(0.0, min(1.0, cal_ndvi * (1.0 - penalty) + 0.15)), 4)


def compute_flood_mask_batch(
    id: list[str], spectral: list[SpectralIndices], weather: list[WeatherContext], poison_mode: list[str]
) -> list[float]:
    """Batched flood-fraction estimator; throws MemoryError when a batch contains batch_oom."""
    for tid, pm in zip(id, poison_mode, strict=True):
        if pm == "batch_oom":
            raise MemoryError(f"simulated OOM decoding corrupted SWIR band in {tid}")
    out = []
    for sp, w in zip(spectral, weather, strict=True):
        ndwi = float(sp.ndwi)
        rain = float(w.rain_mm)
        frac = max(0.0, min(1.0, 0.25 + 0.45 * ndwi + rain / 60.0 * 0.4))
        out.append(round(frac, 4))
    return out


def soil_moisture_index(weather: WeatherContext, flood_frac: float, adj_ndvi: float) -> float:
    rain = float(weather.rain_mm)
    et0 = float(weather.et0)
    raw = rain / max(1.0, et0 * 4.0) * 0.45 + flood_frac * 0.35 + adj_ndvi * 0.2
    return round(max(0.0, min(1.0, raw)), 4)


def tile_health_grade(adj_ndvi: float, moisture: float, flood_frac: float) -> str:
    if flood_frac > 0.62:
        return "FLOODED"
    if adj_ndvi >= 0.55 and 0.25 <= moisture <= 0.75:
        return "HEALTHY"
    if adj_ndvi >= 0.35:
        return "STRESSED"
    return "CRITICAL"


def tile_alert_flag(grade: str, cloud_pct: float) -> bool:
    return bool(grade in {"FLOODED", "CRITICAL"} or cloud_pct > 0.58)


def segment_parcels(
    id: str, region: str, crop_type: str, adj_ndvi: float, moisture: float, flood_frac: float, grade: str
) -> Iterator[ParcelRow]:
    """Segment each satellite tile into 2-4 agricultural field parcels."""
    n_parcels = 4 if grade in {"FLOODED", "CRITICAL"} else 3 if grade == "STRESSED" else 2
    for k in range(n_parcels):
        jitter = (k - 1) * 0.04
        yield ParcelRow(
            id=f"{id}_P{k}",
            tile_id=id,
            region=region,
            crop_type=crop_type,
            parcel_ndvi=round(max(0.0, min(1.0, adj_ndvi + jitter)), 4),
            parcel_moisture=round(max(0.0, min(1.0, moisture - jitter * 0.5)), 4),
            parcel_flood=round(max(0.0, min(1.0, flood_frac + jitter * 0.6)), 4),
            acreage=round(40.0 + 18.5 * (k + 1), 1),
        )


def parcel_water_stress(parcel_moisture: float, crop_type: str) -> float:
    target = {"rice": 0.72, "almonds": 0.52, "corn": 0.58, "soybean": 0.5, "wheat": 0.42, "alfalfa": 0.55}[
        crop_type
    ]
    deficit = max(0.0, target - parcel_moisture)
    return round(min(1.0, deficit * 2.2), 4)


def parcel_flood_damage(parcel_flood: float, crop_type: str) -> float:
    tol = 0.75 if crop_type == "rice" else 0.38
    excess = max(0.0, parcel_flood - tol)
    return round(min(1.0, excess * 2.5), 4)


def parcel_yield_forecast_v2(
    parcel_ndvi: float, water_stress: float, flood_dmg: float, acreage: float
) -> float:
    """Yield forecast v2 (nonlinear flood penalty + updated NDVI curve)."""
    base_per_acre = 4.6 * (0.35 + 0.65 * math.sqrt(max(0.0, parcel_ndvi)))
    factor = max(0.05, 1.0 - 0.45 * water_stress - 0.85 * flood_dmg**1.2)
    return round(base_per_acre * factor * acreage, 2)


def parcel_irrigation_plan(water_stress: float, flood_dmg: float, acreage: float) -> str:
    if flood_dmg >= 0.3:
        return "DRAINAGE_PRIORITY"
    if water_stress >= 0.45:
        liters = int(acreage * water_stress * 1200)
        return f"IRRIGATE_{liters}L"
    return "HOLD"


def parcel_risk_summary(region: str, crop_type: str, yield_tons: float, plan: str) -> str:
    return f"{region}/{crop_type}:yield={yield_tons:.1f}t:{plan}"


def spot_check_anomaly(parcel_ndvi: float, water_stress: float, yield_tons: float) -> str:
    if yield_tons < 120.0 and parcel_ndvi > 0.5:
        return "CHECK_FLOOD_OR_PEST"
    if water_stress > 0.6:
        return "SEVERE_DROUGHT"
    return "NORMAL"


def basin_report(rows: Iterator[BasinInputRow]) -> BasinReport:
    total_parcels = 0
    total_tons = 0.0
    drainage = 0
    irrigate = 0
    for r in rows:
        total_parcels += 1
        total_tons += float(r.parcel_yield_forecast)
        plan = r.parcel_irrigation_plan
        if plan == "DRAINAGE_PRIORITY":
            drainage += 1
        elif plan.startswith("IRRIGATE_"):
            irrigate += 1
    return BasinReport(
        total_parcels=total_parcels,
        total_yield_tons=round(total_tons, 2),
        drainage_count=drainage,
        irrigate_count=irrigate,
    )
