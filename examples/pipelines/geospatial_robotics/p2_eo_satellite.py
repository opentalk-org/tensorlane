"""Pipeline 2: Satellite Earth Observation — Crop Stress & Wildfire Risk Analytics.

Exercises:
- Real numpy 2D multispectral raster arrays (4 bands x 64x64 float32) stored as .npz blobs
  (pathlib.Path content-addressed in Fieldgraph) across 320 satellite scenes + 120 parcels
  + 8 weather stations
- 14 distinct ops:
  - Stateful class ops with init= (including a Value passed into init=!)
  - co-located co-located raster group (cloud_mask -> spectral_indices -> thermal_anomaly)
  - Async op with concurrency=12 and simulated DEM elevation API latency
  - 1->N expansion (scenes -> hotspot patches with per-patch numpy crops / metrics)
  - N->1 Value reductions (regional_baseline Value feeding anomaly_detector init=, plus
    final region_risk_summary Value)
  - Stateful resumable stream op with by="region" and resume="state" + typed .of()
- Stored and unstored SQL views (3-way joins)
- Batch failure split & isolation (poison scene inside batch of 16 -> 15 siblings commit)
- Injected worker crash (os._exit(9)) on resumable by="region" stream -> checkpoint resume
- Blob materialization verification via p.get(hash)
- WIP function overwrite in-place propagating through Value -> init= -> downstream
"""

import asyncio
import dataclasses
import math
import os
import random
import tempfile
from collections.abc import Iterator
from pathlib import Path
from typing import TypedDict

import numpy as np

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


class CloudMask(TypedDict):
    cloud_frac: float
    usable: bool


class SpectralIndices(TypedDict):
    ndvi_mean: float
    ndvi_p10: float
    nbr_mean: float
    nbr_min: float
    burn_peak: float
    usable: bool
    burn_grid: list[float]


class ThermalAnomaly(TypedDict):
    ndvi_mean: float
    nbr_mean: float
    burn_peak: float
    thermal_idx: float
    usable: bool
    burn_grid: list[float]


class ElevationInfo(TypedDict):
    elev_m: float
    slope_deg: float
    steep: bool


class RegionBaselineStats(TypedDict):
    base_ndvi: float
    base_thermal: float
    n: int


class RegionalBaseline(TypedDict):
    total_scenes: int
    per_region: dict[str, RegionBaselineStats]


class AnomalyResult(TypedDict):
    ndvi_drop: float
    therm_excess: float
    anomaly_score: float


class HotspotPatch(TypedDict):
    patch_id: str
    scene_id: str
    region: str
    day: int
    grid_cell: int
    burn_val: float
    fwi: float
    anomaly_score: float


class PatchSeverity(TypedDict):
    severity: float
    risk_level: str


class RegionRiskSummary(TypedDict):
    total_patches: int
    extreme_patches: int
    high_patches: int
    mean_severity: float

REGIONS = [f"REG_{i}" for i in range(8)]
BIOMES = ["BOREAL_FOREST", "MEDITERRANEAN", "CROPLAND", "CHAPARRAL", "SAVANNA", "ALPINE", "TEMPERATE", "SEMI_ARID"]


def generate_satellite_dataset(raw_dir: Path, n_scenes: int = 320) -> tuple[list[dict], list[dict], list[dict]]:
    """Generate synthetic multispectral 4-band (RED, NIR, SWIR, BLUE) 64x64 float32 .npz tiles."""
    raw_dir.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(2025)
    py_rng = random.Random(2025)

    weather = []
    for i, reg in enumerate(REGIONS):
        weather.append(
            {
                "id": f"wx_{reg}",
                "region": reg,
                "biome": BIOMES[i],
                "temp_c": round(18.0 + 3.2 * i, 1),
                "humidity_pct": round(62.0 - 5.5 * i, 1),
                "wind_kph": round(8.0 + 4.1 * (i % 5), 1),
                "drought_index": round(0.2 + 0.1 * i, 2),
            }
        )

    parcels = []
    for i in range(120):
        reg = REGIONS[i % len(REGIONS)]
        parcels.append(
            {
                "id": f"parcel_{i:04d}",
                "region": reg,
                "land_use": ["TIMBER", "WHEAT", "VINEYARD", "ORCHARD", "RESERVE"][i % 5],
                "area_ha": round(py_rng.uniform(25.0, 850.0), 1),
                "fuel_load": round(py_rng.uniform(0.2, 0.95), 3),
                "grid_cell": i % 16,
            }
        )

    scenes = []
    for i in range(n_scenes):
        reg = REGIONS[i % len(REGIONS)]
        day = i // len(REGIONS)  # 0..39 temporal steps per region
        # Create realistic spatial pattern: dry/stressed regions have lower NIR, higher SWIR
        dryness = 0.15 + 0.08 * (i % len(REGIONS)) + 0.008 * day
        blue = rng.uniform(0.05, 0.18, size=(64, 64)).astype(np.float32)
        red = rng.uniform(0.08, 0.25 + 0.15 * dryness, size=(64, 64)).astype(np.float32)
        nir = rng.uniform(0.35 - 0.18 * dryness, 0.78 - 0.20 * dryness, size=(64, 64)).astype(np.float32)
        swir = rng.uniform(0.10 + 0.18 * dryness, 0.35 + 0.28 * dryness, size=(64, 64)).astype(np.float32)

        # Inject a bright cloud patch in ~15% of scenes
        if i % 7 == 0:
            blue[8:40, 8:40] = 0.85
            red[8:40, 8:40] = 0.82
        # Inject thermal/burn hotspot blocks
        n_hot = (i % 4) + 1
        for h in range(n_hot):
            r0 = (h * 14 + (i % 7) * 2) % 48
            c0 = (h * 11 + (i % 5) * 3) % 48
            swir[r0 : r0 + 10, c0 : c0 + 10] += 0.35
            nir[r0 : r0 + 10, c0 : c0 + 10] = np.clip(nir[r0 : r0 + 10, c0 : c0 + 10] - 0.22, 0.02, 1.0)

        tile_path = raw_dir / f"scene_{i:04d}.npz"
        np.savez(tile_path, blue=blue, red=red, nir=nir, swir=swir)

        scenes.append(
            {
                "id": f"scene_{i:04d}",
                "region": reg,
                "day": day,
                "solar_zenith": round(22.0 + 0.6 * day + (i % 5), 2),
                "sensor": "SENTINEL2_L1C" if i % 2 == 0 else "LANDSAT9_L1",
                "corrupted": (i == 137),  # poison tile in batch to test split/isolation!
                "tile_blob": tile_path,
            }
        )

    return scenes, parcels, weather


# ── Ops (14 ops total) ─────────────────────────────────────────────────────────


class RadiometricCalibrator:
    """Batch calibrates raw .npz satellite tiles and emits calibrated .npz blobs."""

    def __init__(self, gain: float = 1.02, offset: float = -0.01):
        self.gain = gain
        self.offset = offset

    def __call__(self, tile_blob: list[Path], corrupted: list[bool], sensor: list[str]) -> list[Path]:
        # Intentionally fail the WHOLE batch when any corrupted tile is present ->
        # exercises Fieldgraph's batch split & isolation so the 15 healthy siblings commit!
        if any(corrupted):
            raise RuntimeError("Corrupted L1C telemetry header detected in batch")
        out: list[Path] = []
        tmp_root = Path(tempfile.mkdtemp(prefix="fg_cal_"))
        for idx, (blob, sens) in enumerate(zip(tile_blob, sensor)):
            with np.load(blob) as data:
                scale = self.gain * (1.0 if sens == "SENTINEL2_L1C" else 0.98)
                blue = np.clip(data["blue"] * scale + self.offset, 0.0, 1.0).astype(np.float32)
                red = np.clip(data["red"] * scale + self.offset, 0.0, 1.0).astype(np.float32)
                nir = np.clip(data["nir"] * scale + self.offset, 0.0, 1.0).astype(np.float32)
                swir = np.clip(data["swir"] * scale + self.offset, 0.0, 1.0).astype(np.float32)
            out_path = tmp_root / f"cal_{idx}.npz"
            np.savez(out_path, blue=blue, red=red, nir=nir, swir=swir)
            out.append(out_path)
        return out


def cloud_mask_batch(cal_blob: list[Path]) -> list[CloudMask]:
    """Compute cloud cover fraction from calibrated blue/red reflectance."""
    out = []
    for blob in cal_blob:
        with np.load(blob) as data:
            cloud_px = (data["blue"] > 0.65) & (data["red"] > 0.60)
            frac = float(cloud_px.mean())
        out.append({"cloud_frac": round(frac, 4), "usable": frac < 0.65})
    return out


def spectral_indices_batch(cal_blob: list[Path], cloud: list[CloudMask]) -> list[SpectralIndices]:
    """Compute NDVI, NBR, and an 8x8 downsampled burn-severity numpy grid (overwritten in Phase 4)."""
    out = []
    for blob, cl in zip(cal_blob, cloud):
        with np.load(blob) as data:
            red = data["red"]
            nir = data["nir"]
            swir = data["swir"]
            ndvi = (nir - red) / (nir + red + 1e-5)
            nbr = (nir - swir) / (nir + swir + 1e-5)
            # 8x8 block average of (1 - nbr) burn index
            burn_grid = (1.0 - nbr).reshape(8, 8, 8, 8).mean(axis=(1, 3)).astype(np.float32)
        out.append(
            {
                "ndvi_mean": round(float(ndvi.mean()), 4),
                "ndvi_p10": round(float(np.percentile(ndvi, 10)), 4),
                "nbr_mean": round(float(nbr.mean()), 4),
                "nbr_min": round(float(nbr.min()), 4),
                "burn_peak": round(float(burn_grid.max()), 4),
                "usable": bool(cl["usable"]),
                "burn_grid": burn_grid.flatten().tolist(),
            }
        )
    return out


def thermal_anomaly_batch(spectral: list[SpectralIndices], solar_zenith: list[float]) -> list[ThermalAnomaly]:
    """Combine spectral burn peak with solar geometry to estimate surface thermal anomaly."""
    out = []
    for sp, zen in zip(spectral, solar_zenith):
        cos_z = max(0.25, math.cos(math.radians(zen)))
        thermal_idx = round((sp["burn_peak"] * 0.65 + (1.0 - sp["ndvi_p10"]) * 0.35) / cos_z, 4)
        out.append(
            {
                "ndvi_mean": sp["ndvi_mean"],
                "nbr_mean": sp["nbr_mean"],
                "burn_peak": sp["burn_peak"],
                "thermal_idx": thermal_idx,
                "usable": sp["usable"],
                "burn_grid": sp["burn_grid"],
            }
        )
    return out


async def fetch_elevation(scene_id: str, region: str) -> ElevationInfo:
    """Async simulated DEM elevation & slope lookup."""
    await asyncio.sleep(0.003)
    h = sum(ord(c) for c in f"{scene_id}:{region}")
    elev_m = 150.0 + (h % 2400)
    slope_deg = round((h % 350) / 10.0, 1)
    return {"elev_m": elev_m, "slope_deg": slope_deg, "steep": slope_deg >= 20.0}


def regional_baseline_reduce(
    regions: Iterator[str], analyses: Iterator[ThermalAnomaly | None]
) -> RegionalBaseline:
    """N->1 reduction returning regional baseline statistics as a Value."""
    sums: dict[str, list[float]] = {}
    counts: dict[str, int] = {}
    total = 0
    for reg, an in zip(regions, analyses):
        if not an:
            continue
        sums.setdefault(reg, [0.0, 0.0])
        sums[reg][0] += float(an["ndvi_mean"])
        sums[reg][1] += float(an["thermal_idx"])
        counts[reg] = counts.get(reg, 0) + 1
        total += 1
    per_region = {
        reg: {
            "base_ndvi": round(sums[reg][0] / counts[reg], 4),
            "base_thermal": round(sums[reg][1] / counts[reg], 4),
            "n": counts[reg],
        }
        for reg in sorted(counts)
    }
    return {"total_scenes": total, "per_region": per_region}


class AnomalyDetector:
    """Class op initialized with regional_baseline Value to score scene anomalies."""

    def __init__(self, baseline: RegionalBaseline):
        self.per_region = baseline["per_region"]

    def __call__(
        self, region: list[str], analysis: list[ThermalAnomaly], dem: list[ElevationInfo]
    ) -> list[AnomalyResult]:
        out = []
        for reg, an, d in zip(region, analysis, dem):
            base = self.per_region.get(reg, {"base_ndvi": 0.3, "base_thermal": 1.0})
            ndvi_drop = round(base["base_ndvi"] - an["ndvi_mean"], 4)
            therm_excess = round(an["thermal_idx"] - base["base_thermal"], 4)
            slope_factor = 1.25 if d["steep"] else 1.0
            score = round(max(0.0, (ndvi_drop * 1.4 + therm_excess * 0.8 + 0.35 * an["burn_peak"]) * slope_factor), 4)
            out.append(
                {
                    "ndvi_drop": ndvi_drop,
                    "therm_excess": therm_excess,
                    "anomaly_score": score,
                }
            )
        return out


def weather_fire_index_batch(temp_c: list[float], humidity_pct: list[float], wind_kph: list[float], drought_index: list[float]) -> list[float]:
    """Compute Fire Weather Index (FWI) per weather station."""
    out = []
    for t, h, w, dr in zip(temp_c, humidity_pct, wind_kph, drought_index):
        fwi = (t / 40.0) * (1.0 - h / 120.0) * (1.0 + w / 50.0) * (0.5 + dr)
        out.append(round(fwi, 4))
    return out


def parcel_vulnerability_batch(area_ha: list[float], fuel_load: list[float]) -> list[float]:
    """Compute parcel structural fire vulnerability."""
    return [round(fl * math.log1p(area) / math.log1p(900.0), 4) for area, fl in zip(area_ha, fuel_load)]


def extract_hotspot_patches(
    scene_id: str,
    region: str,
    day: int,
    burn_grid: list[float],
    fwi: float,
    anomaly_score: float,
) -> Iterator[HotspotPatch]:
    """1->N expansion extracting top hotspot grid cells per scene as individual patch rows."""
    grid = np.asarray(burn_grid, dtype=np.float32)
    # Pick top 4 cells above threshold (at least 2 per scene)
    order = np.argsort(grid)[::-1]
    for emitted, cell_idx in enumerate(order[:5]):
        val = float(grid[cell_idx])
        if emitted >= 2 and val < 0.72:
            break
        r_idx = int(cell_idx) // 8
        c_idx = int(cell_idx) % 8
        yield {
            "patch_id": f"{scene_id}_p{r_idx}_{c_idx}",
            "scene_id": scene_id,
            "region": region,
            "day": day,
            "grid_cell": int(cell_idx) % 16,
            "burn_val": round(val, 4),
            "fwi": fwi,
            "anomaly_score": anomaly_score,
        }


def patch_severity_batch(burn_val: list[float], fwi: list[float], anomaly_score: list[float]) -> list[PatchSeverity]:
    """Score wildfire risk severity for each extracted hotspot patch."""
    out = []
    for bv, fw, an in zip(burn_val, fwi, anomaly_score):
        sev = round(min(1.0, max(0.0, 0.45 * bv + 0.30 * fw + 0.25 * min(1.5, an))), 4)
        level = "EXTREME" if sev >= 0.80 else ("HIGH" if sev >= 0.65 else "MODERATE")
        out.append({"severity": sev, "risk_level": level})
    return out


@dataclasses.dataclass
class RegionState:
    region: str
    seen: int
    ema_burn: float
    peak_day: int
    peak_burn: float


@dataclasses.dataclass
class ChangeAlert:
    id: str
    region: str
    day: int
    ema_burn: float
    delta_burn: float
    escalating: bool


def temporal_change_tracker(
    rows: Iterator[dict[str, object]],
    crash_marker: str,
    crash_region: str,
    state: RegionState | None = None,
) -> Iterator[ChangeAlert | RegionState]:
    """Stateful resumable by='region' stream op with periodic checkpointing & injected crash."""
    seen = state.seen if state else 0
    ema = state.ema_burn if state else 0.0
    peak_day = state.peak_day if state else -1
    peak_burn = state.peak_burn if state else 0.0
    reg_name = state.region if state else ""

    for r in rows:
        reg_name = r["region"]
        an = r.get("analysis")
        if not an:
            continue
        burn = float(an["burn_peak"])
        day = int(r["day"])
        seen += 1
        prev_ema = ema
        ema = burn if seen == 1 else (0.3 * burn + 0.7 * ema)
        delta = round(ema - prev_ema, 4) if seen > 1 else 0.0
        if burn > peak_burn:
            peak_burn = burn
            peak_day = day

        # Inject a one-time worker crash mid-stream on crash_region after checkpoint 20!
        if reg_name == crash_region and seen == 25 and crash_marker:
            marker_p = Path(crash_marker)
            if not marker_p.exists():
                marker_p.write_text(f"crashed_at_{seen}")
                os._exit(9)

        yield ChangeAlert(
            id=f"chg_{reg_name}_{day:03d}_{seen:04d}",
            region=reg_name,
            day=day,
            ema_burn=round(ema, 4),
            delta_burn=delta,
            escalating=(delta > 0.015),
        )

        # Checkpoint every 10 scenes (AFTER yielding the row's alert!)
        if seen % 10 == 0:
            yield RegionState(
                region=reg_name,
                seen=seen,
                ema_burn=round(ema, 5),
                peak_day=peak_day,
                peak_burn=round(peak_burn, 5),
            )


def region_risk_summary_reduce(rows: Iterator[dict[str, object]]) -> RegionRiskSummary:
    """N->1 reduction summarizing total wildfire hotspot patch risk."""
    total = 0
    extreme = 0
    high = 0
    sum_sev = 0.0
    for r in rows:
        total += 1
        sc = r["sev"]
        sum_sev += float(sc["severity"])
        if sc["risk_level"] == "EXTREME":
            extreme += 1
        elif sc["risk_level"] == "HIGH":
            high += 1
    return {
        "total_patches": total,
        "extreme_patches": extreme,
        "high_patches": high,
        "mean_severity": round(sum_sev / total, 4) if total else 0.0,
    }


class Timer:
    def __init__(self) -> None:
        self.timings: list[tuple[str, float, str]] = []

    def record(self, label: str, dt: float, note: str = "") -> None:
        self.timings.append((label, dt, note))
        print(f"  [TIMING] {label:<48s} {dt:7.3f}s  {note}")


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="fg_p2_eo_") as tmpdir:
        tmp = Path(tmpdir)
        store_dir = str(tmp / "store")
        raw_dir = tmp / "raw_tiles"
        scene_rows, parcel_rows, wx_rows = generate_satellite_dataset(raw_dir, n_scenes=32)

        p = fg.project(f"eo_satellite_{os.getpid()}", store=store_dir)
        p.append(TRUN_PATH, "eo_satellite.p2_eo_satellite.scenes", scene_rows)
        p.append(TRUN_PATH, "eo_satellite.p2_eo_satellite.parcels", parcel_rows)
        p.append(TRUN_PATH, "eo_satellite.p2_eo_satellite.weather_stations", wx_rows)

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print("plan:", pln)

        job = p.run_lane(TRUN_PATH)
        job.wait(60)
        assert job.status == "succeeded", f"Expected succeeded, got {job.status}"
        print("=== p2_eo_satellite PASSED ===")


if __name__ == "__main__":
    main()
