from __future__ import annotations

import asyncio
import io
import math
from collections.abc import Iterator

import numpy as np

from ops._types import (
    AnomalyResult,
    ChangeAlert,
    CloudMask,
    ElevationInfo,
    HotspotPatch,
    PatchSeverity,
    RegionalBaseline,
    RegionBaselineStats,
    RegionRiskSummary,
    SatelliteScene,
    SpectralIndices,
    ThermalAnomaly,
)


class RadiometricCalibrator:
    """Batch calibrates raw .npz satellite tiles and emits calibrated .npz blobs."""

    def __init__(self, gain: float = 1.02, offset: float = -0.01) -> None:
        self.gain = gain
        self.offset = offset

    def __call__(self, tile_blob: list[bytes], corrupted: list[bool], sensor: list[str]) -> list[bytes]:
        if any(corrupted):
            raise RuntimeError("Corrupted L1C telemetry header detected in batch")
        out: list[bytes] = []
        for blob, sens in zip(tile_blob, sensor, strict=True):
            with np.load(io.BytesIO(blob), allow_pickle=False) as data:
                scale = self.gain * (1.0 if sens == "SENTINEL2_L1C" else 0.98)
                blue = np.clip(data["blue"] * scale + self.offset, 0.0, 1.0).astype(np.float32)
                red = np.clip(data["red"] * scale + self.offset, 0.0, 1.0).astype(np.float32)
                nir = np.clip(data["nir"] * scale + self.offset, 0.0, 1.0).astype(np.float32)
                swir = np.clip(data["swir"] * scale + self.offset, 0.0, 1.0).astype(np.float32)
            tile = io.BytesIO()
            np.savez(tile, blue=blue, red=red, nir=nir, swir=swir)
            out.append(tile.getvalue())
        return out


def cloud_mask_batch(cal_blob: list[bytes]) -> list[CloudMask]:
    """Compute cloud cover fraction from calibrated blue/red reflectance."""
    out = []
    for blob in cal_blob:
        with np.load(io.BytesIO(blob), allow_pickle=False) as data:
            cloud_px = (data["blue"] > 0.65) & (data["red"] > 0.6)
            frac = float(cloud_px.mean())
        out.append(CloudMask(cloud_frac=round(frac, 4), usable=frac < 0.65))
    return out


def spectral_indices_batch(cal_blob: list[bytes], cloud: list[CloudMask]) -> list[SpectralIndices]:
    """Compute NDVI, NBR, and an 8x8 downsampled burn-severity numpy grid."""
    out = []
    for blob, cl in zip(cal_blob, cloud, strict=True):
        with np.load(io.BytesIO(blob), allow_pickle=False) as data:
            red = data["red"]
            nir = data["nir"]
            swir = data["swir"]
            ndvi = (nir - red) / (nir + red + 1e-05)
            nbr = (nir - swir) / (nir + swir + 1e-05)
            burn_grid = (1.0 - nbr).reshape(8, 8, 8, 8).mean(axis=(1, 3)).astype(np.float32)
        out.append(
            SpectralIndices(
                ndvi_mean=round(float(ndvi.mean()), 4),
                ndvi_p10=round(float(np.percentile(ndvi, 10)), 4),
                nbr_mean=round(float(nbr.mean()), 4),
                nbr_min=round(float(nbr.min()), 4),
                burn_peak=round(float(burn_grid.max()), 4),
                usable=bool(cl.usable),
                burn_grid=burn_grid.flatten().tolist(),
            )
        )
    return out


def thermal_anomaly_batch(spectral: list[SpectralIndices], solar_zenith: list[float]) -> list[ThermalAnomaly]:
    """Combine spectral burn peak with solar geometry to estimate surface thermal anomaly."""
    out = []
    for sp, zen in zip(spectral, solar_zenith, strict=True):
        cos_z = max(0.25, math.cos(math.radians(zen)))
        thermal_idx = round((sp.burn_peak * 0.65 + (1.0 - sp.ndvi_p10) * 0.35) / cos_z, 4)
        out.append(
            ThermalAnomaly(
                ndvi_mean=sp.ndvi_mean,
                nbr_mean=sp.nbr_mean,
                burn_peak=sp.burn_peak,
                thermal_idx=thermal_idx,
                usable=sp.usable,
            )
        )
    return out


async def fetch_elevation(scene_id: str, region: str) -> ElevationInfo:
    """Async simulated DEM elevation & slope lookup."""
    await asyncio.sleep(0.003)
    h = sum(ord(c) for c in f"{scene_id}:{region}")
    elev_m = 150.0 + h % 2400
    slope_deg = round(h % 350 / 10.0, 1)
    return ElevationInfo(elev_m=elev_m, slope_deg=slope_deg, steep=slope_deg >= 20.0)


def regional_baseline_reduce(ndvi: Iterator[float], thermal: Iterator[float]) -> RegionBaselineStats:
    vegetation = temperature = 0.0
    count = 0
    for value, index in zip(ndvi, thermal, strict=True):
        vegetation += value
        temperature += index
        count += 1
    if not count:
        raise ValueError("Missing regional measurements")
    return RegionBaselineStats(round(vegetation / count, 4), round(temperature / count, 4), count)


class AnomalyDetector:
    def __init__(self, steep_factor: float) -> None:
        self.steep_factor = steep_factor

    def __call__(
        self,
        scenes: list[SatelliteScene],
        analysis: list[ThermalAnomaly],
        grids: list[list[float]],
        dem: list[ElevationInfo],
        baselines: list[RegionalBaseline],
    ) -> list[AnomalyResult]:
        lookup = {row.region: row for row in baselines}
        results = []
        for scene, measurement, grid, terrain in zip(scenes, analysis, grids, dem, strict=True):
            base = lookup[scene.region]
            drop = round(base.base_ndvi - measurement.ndvi_mean, 4)
            excess = round(measurement.thermal_idx - base.base_thermal, 4)
            slope = self.steep_factor if terrain.steep else 1.0
            score = round(max(0.0, (drop * 1.4 + excess * 0.8 + 0.35 * measurement.burn_peak) * slope), 4)
            results.append(
                AnomalyResult(
                    scene.id,
                    scene.region,
                    scene.day,
                    measurement.usable,
                    measurement.ndvi_mean,
                    measurement.burn_peak,
                    grid,
                    drop,
                    excess,
                    score,
                )
            )
        return results


def weather_fire_index_batch(
    temp_c: list[float], humidity_pct: list[float], wind_kph: list[float], drought_index: list[float]
) -> list[float]:
    """Compute Fire Weather Index (FWI) per weather station."""
    out = []
    for t, h, w, dr in zip(temp_c, humidity_pct, wind_kph, drought_index, strict=True):
        fwi = t / 40.0 * (1.0 - h / 120.0) * (1.0 + w / 50.0) * (0.5 + dr)
        out.append(round(fwi, 4))
    return out


def parcel_vulnerability_batch(area_ha: list[float], fuel_load: list[float]) -> list[float]:
    """Compute parcel structural fire vulnerability."""
    return [
        round(fl * math.log1p(area) / math.log1p(900.0), 4)
        for area, fl in zip(area_ha, fuel_load, strict=True)
    ]


def extract_hotspot_patches(
    scene_id: str, region: str, day: int, burn_grid: list[float], fwi: float, anomaly_score: float
) -> Iterator[HotspotPatch]:
    """Always report the top two cells, then up to three more above the burn threshold."""
    grid = np.asarray(burn_grid, dtype=np.float32)
    order = np.argsort(-grid, kind="stable")
    for emitted, cell_idx in enumerate(order[:5]):
        val = float(grid[cell_idx])
        if emitted >= 2 and val < 0.72:
            break
        r_idx = int(cell_idx) // 8
        c_idx = int(cell_idx) % 8
        yield HotspotPatch(
            patch_id=f"{scene_id}_p{r_idx}_{c_idx}",
            scene_id=scene_id,
            region=region,
            day=day,
            grid_cell=int(cell_idx) % 16,
            burn_val=round(val, 4),
            fwi=fwi,
            anomaly_score=anomaly_score,
        )


def patch_severity_batch(rows: list[HotspotPatch]) -> list[PatchSeverity]:
    out = []
    for row in rows:
        sev = round(
            min(1.0, max(0.0, 0.45 * row.burn_val + 0.30 * row.fwi + 0.25 * min(1.5, row.anomaly_score))), 4
        )
        level = "EXTREME" if sev >= 0.80 else "HIGH" if sev >= 0.65 else "MODERATE"
        out.append(
            PatchSeverity(
                row.patch_id,
                row.scene_id,
                row.region,
                row.day,
                row.grid_cell,
                row.burn_val,
                row.fwi,
                row.anomaly_score,
                sev,
                level,
            )
        )
    return out


def temporal_change_tracker(
    ids: Iterator[str], days: Iterator[int], peaks: Iterator[float], alpha: float
) -> Iterator[ChangeAlert]:
    ema = None
    for scene, day, peak in zip(ids, days, peaks, strict=True):
        previous = peak if ema is None else ema
        ema = alpha * peak + (1 - alpha) * previous
        delta = round(ema - previous, 4)
        yield ChangeAlert(f"chg_{scene}", day, round(ema, 4), delta, delta > 0.015)


def region_risk_summary_reduce(rows: Iterator[PatchSeverity]) -> RegionRiskSummary:
    count = high = extreme = 0
    total = 0.0
    for row in rows:
        count += 1
        high += row.risk_level == "HIGH"
        extreme += row.risk_level == "EXTREME"
        total += row.severity
    return RegionRiskSummary(count, extreme, high, round(total / count, 4) if count else 0.0)
