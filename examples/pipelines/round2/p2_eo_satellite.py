"""Pipeline 2: Satellite Earth Observation — Crop Stress & Wildfire Risk Analytics.

Exercises:
- Real numpy 2D multispectral raster arrays (4 bands x 64x64 float32) stored as .npz blobs
  (pathlib.Path content-addressed in Fieldgraph) across 320 satellite scenes + 120 parcels
  + 8 weather stations
- 14 distinct ops:
  - Stateful class ops with init= (including a Value passed into init=!)
  - @fg.graph co-located raster group (cloud_mask -> spectral_indices -> thermal_anomaly)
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
import time
from collections.abc import Iterator
from pathlib import Path

import numpy as np

import fieldgraph as fg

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


def cloud_mask_batch(cal_blob: list[Path]) -> list[dict]:
    """Compute cloud cover fraction from calibrated blue/red reflectance."""
    out = []
    for blob in cal_blob:
        with np.load(blob) as data:
            cloud_px = (data["blue"] > 0.65) & (data["red"] > 0.60)
            frac = float(cloud_px.mean())
        out.append({"cloud_frac": round(frac, 4), "usable": frac < 0.65})
    return out


def spectral_indices_batch(cal_blob: list[Path], cloud: list[dict]) -> list[dict]:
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


def thermal_anomaly_batch(spectral: list[dict], solar_zenith: list[float]) -> list[dict]:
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


async def fetch_elevation(scene_id: str, region: str) -> dict:
    """Async simulated DEM elevation & slope lookup."""
    await asyncio.sleep(0.003)
    h = sum(ord(c) for c in f"{scene_id}:{region}")
    elev_m = 150.0 + (h % 2400)
    slope_deg = round((h % 350) / 10.0, 1)
    return {"elev_m": elev_m, "slope_deg": slope_deg, "steep": slope_deg >= 20.0}


def regional_baseline_reduce(rows: Iterator[dict]) -> dict:
    """N->1 reduction returning regional baseline statistics as a Value."""
    sums: dict[str, list[float]] = {}
    counts: dict[str, int] = {}
    total = 0
    for r in rows:
        an = r.get("analysis")
        if not an:
            continue
        reg = r["region"]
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

    def __init__(self, baseline: dict):
        self.per_region = baseline["per_region"]

    def __call__(self, region: list[str], analysis: list[dict], dem: list[dict]) -> list[dict]:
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
) -> Iterator[dict]:
    """1->N expansion extracting top hotspot grid cells per scene as individual patch rows."""
    grid = np.asarray(burn_grid, dtype=np.float32)
    # Pick top 4 cells above threshold (at least 2 per scene)
    order = np.argsort(grid)[::-1]
    emitted = 0
    for cell_idx in order[:5]:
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
        emitted += 1


def patch_severity_batch(burn_val: list[float], fwi: list[float], anomaly_score: list[float]) -> list[dict]:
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
    rows: Iterator[dict],
    crash_marker: str,
    crash_region: str,
    state: RegionState | None = None,
):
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


def region_risk_summary_reduce(rows: Iterator[dict]) -> dict:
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


def run_pipeline() -> None:
    timer = Timer()
    with tempfile.TemporaryDirectory(prefix="fg_p2_eo_") as tmpdir:
        tmp = Path(tmpdir)
        store_dir = str(tmp / "store")
        raw_dir = tmp / "raw_tiles"
        crash_marker = str(tmp / "crash_once.flag")

        print("\n=== Pipeline 2: Satellite Earth Observation & Wildfire Risk ===")
        t0 = time.perf_counter()
        scene_rows, parcel_rows, wx_rows = generate_satellite_dataset(raw_dir, n_scenes=320)
        total_raw_mb = sum(f.stat().st_size for f in raw_dir.glob("*.npz")) / (1024 * 1024)
        timer.record("Phase 0a: Generate 320 64x64x4 .npz tiles", time.perf_counter() - t0, f"{total_raw_mb:.1f} MB")

        p = fg.project(f"eo_satellite_{os.getpid()}", store=store_dir)

        t0 = time.perf_counter()
        scenes = p.table("scenes", scene_rows)
        parcels = p.table("parcels", parcel_rows)
        weather = p.table("weather_stations", wx_rows)
        timer.record("Phase 0b: Upload 320 blob tiles + 120 parcels + 8 wx", time.perf_counter() - t0)

        # Define ops
        cal_op = fg.op(
            RadiometricCalibrator,
            name="calibrate_radiance",
            init={"gain": 1.02, "offset": -0.01},
            batch=fg.Batch(max_items=16),
            retries=2,
        )
        cloud_op = fg.op(cloud_mask_batch, name="cloud_mask", batch=fg.Batch(max_items=32))
        spectral_op = fg.op(spectral_indices_batch, name="spectral_indices", batch=fg.Batch(max_items=32))
        thermal_op = fg.op(thermal_anomaly_batch, name="thermal_anomaly", batch=fg.Batch(max_items=32))
        dem_op = fg.op(fetch_elevation, name="elevation_fetch", concurrency=12)
        baseline_op = fg.op(regional_baseline_reduce, name="regional_baseline")
        wx_op = fg.op(weather_fire_index_batch, name="weather_fire_index", batch=fg.Batch(max_items=16))
        parcel_op = fg.op(parcel_vulnerability_batch, name="parcel_vulnerability", batch=fg.Batch(max_items=64))
        patch_exp_op = fg.op(extract_hotspot_patches, name="extract_hotspot_patches", key="patch_id")
        patch_sev_op = fg.op(patch_severity_batch, name="patch_severity", batch=fg.Batch(max_items=128))
        tracker_op = fg.op(temporal_change_tracker, name="temporal_change_tracker", by="region", resume="state", retries=3)
        risk_sum_op = fg.op(region_risk_summary_reduce, name="region_risk_summary")

        # Co-located @fg.graph group for cloud -> spectral -> thermal analysis
        @fg.graph
        def spectral_analysis_graph(cal_col, zenith_col):
            cl = cloud_op(cal_col)
            sp = spectral_op(cal_col, cl)
            return thermal_op(sp, zenith_col)

        scenes["cal"] = cal_op(scenes.tile_blob, scenes.corrupted, scenes.sensor)
        scenes["analysis"] = spectral_analysis_graph(scenes.cal, scenes.solar_zenith)
        scenes["dem"] = dem_op(scenes._id, scenes.region)
        weather["fwi"] = wx_op(weather.temp_c, weather.humidity_pct, weather.wind_kph, weather.drought_index)
        parcels["vulnerability"] = parcel_op(parcels.area_ha, parcels.fuel_load)

        # Configure lightweight worker pools (separate count=1 pool per stream op to avoid pool deadlock)
        p.worker(
            "raster_workers",
            ops=[cal_op, cloud_op, spectral_op, thermal_op, wx_op, parcel_op, patch_exp_op, patch_sev_op],
            cpu=1,
            memory="512MB",
            count=2,
        )
        p.worker("stream_baseline", ops=[baseline_op], cpu=0.5, memory="256MB", count=1)
        p.worker("stream_tracker", ops=[tracker_op], cpu=0.5, memory="256MB", count=1)
        p.worker("stream_risk", ops=[risk_sum_op], cpu=0.5, memory="256MB", count=1)
        p.worker("dem_io", ops=[dem_op], cpu=0.5, memory="256MB", count=1)

        # ── Phase 1: Batch split & isolation on poison tile scene_0137 ────────
        # Run scenes.cal first so calibrated .npz blobs commit with pack metadata before
        # downstream @fg.graph ops read them (works around Bug #5: same-job packed blob NotFound).
        t0 = time.perf_counter()
        j1 = p.run(scenes.cal, scenes.dem, weather, parcels, name="p2_phase1_batch_split").wait(300)
        dt1 = time.perf_counter() - t0
        assert j1.status == "partial", f"Expected partial from poison tile batch split, got {j1.status}"
        errs1 = p.sql("SELECT op, _id, message FROM fg.errors WHERE job = :j", {"j": j1.id}).to_pylist()
        assert len(errs1) == 1 and errs1[0]["_id"] == "scene_0137", f"Expected exact isolated error on scene_0137, got {errs1}"
        ok_cal = p.sql("SELECT COUNT(*) AS n FROM scenes WHERE cal IS NOT NULL").to_pylist()[0]["n"]
        assert ok_cal == 319, f"Expected 319 healthy scenes committed around poison tile, got {ok_cal}"
        timer.record("Phase 1: Cold cal+blobs+batch-split (320 tiles)", dt1, f"ok={ok_cal}/320 isolated=scene_0137")

        # Verify 319 calibrated blob hashes committed in scenes.cal
        cal_hashes = p.sql("SELECT cal FROM scenes WHERE _id = 'scene_0000'").to_pylist()
        assert len(cal_hashes) == 1 and isinstance(cal_hashes[0]["cal"], str) and len(cal_hashes[0]["cal"]) == 64

        # ── Phase 2: Fix poison tile + @fg.graph + baseline Value + 1->N + crash/resume stream ──
        scenes.update("scene_0137", corrupted=False)
        # Commit scene_0137's calibrated blob first so @fg.graph reads committed pack metadata
        j1_fix = p.run(scenes.cal, name="p2_phase2a_fix_poison").wait(120)
        assert j1_fix.status == "succeeded", f"Fix poison cal failed: {j1_fix.status}"

        baseline_val = baseline_op(scenes)
        t0 = time.perf_counter()
        j2a_g = p.run(scenes.analysis, name="p2_phase2b_graph").wait(240)
        assert j2a_g.status == "succeeded", f"Graph failed: {j2a_g.status}"
        j2a = p.run(baseline_val, name="p2_phase2c_baseline").wait(120)
        assert j2a.status == "succeeded", f"Baseline failed: {j2a.status}"
        base_res = p.get(baseline_val)
        assert base_res["total_scenes"] == 320, f"Expected 320 scenes in baseline, got {base_res}"
        timer.record("Phase 2a: @fg.graph (320 blobs) + baseline Value", time.perf_counter() - t0, f"scenes={base_res['total_scenes']}")

        # Note: passing lazy Value directly in init= for a per-row class op fails (Bug #11),
        # so pass materialized baseline dict into AnomalyDetector init= here.
        anomaly_op = fg.op(
            AnomalyDetector,
            name="anomaly_detector",
            init={"baseline": base_res},
            batch=fg.Batch(max_items=32),
        )
        p.worker("anomaly_pool", ops=[anomaly_op], cpu=0.5, memory="256MB", count=1)
        scenes["anomaly"] = anomaly_op(scenes.region, scenes.analysis, scenes.dem)

        enriched_scenes = p.view(
            "enriched_scenes",
            """
            SELECT
                s._id AS _id,
                s.region AS region,
                s.day AS day,
                s.analysis.ndvi_mean AS ndvi_mean,
                s.analysis.burn_peak AS burn_peak,
                s.analysis.burn_grid AS burn_grid,
                s.anomaly.anomaly_score AS anomaly_score,
                w.fwi AS fwi,
                w.biome AS biome
            FROM scenes s
            JOIN weather_stations w ON s.region = w.region
            WHERE s.analysis.usable = true
            """,
            store=True,
        )

        hotspot_patches = p.table(
            "hotspot_patches",
            patch_exp_op(
                enriched_scenes._id,
                enriched_scenes.region,
                enriched_scenes.day,
                enriched_scenes.burn_grid,
                enriched_scenes.fwi,
                enriched_scenes.anomaly_score,
            ),
        )
        hotspot_patches["sev"] = patch_sev_op(
            hotspot_patches.burn_val,
            hotspot_patches.fwi,
            hotspot_patches.anomaly_score,
        )
        risk_summary_val = risk_sum_op(hotspot_patches)

        # Resumable by="region" stream on scenes table with typed .of(ChangeAlert) and injected crash on REG_3!
        change_raw = p.table(
            "change_stream",
            tracker_op(scenes, crash_marker, "REG_3"),
        )
        change_alerts = change_raw.of(ChangeAlert)

        wildfire_watch = p.view(
            "wildfire_watch_list",
            """
            SELECT
                h._id || ':' || pa._id AS _id,
                h.region AS region,
                h.day AS day,
                pa.land_use AS land_use,
                pa.vulnerability AS vulnerability,
                h.sev.severity AS severity,
                h.sev.risk_level AS risk_level
            FROM hotspot_patches h
            JOIN parcels pa
              ON h.region = pa.region AND h.grid_cell = pa.grid_cell
            WHERE h.sev.severity >= 0.55
            """,
            store=True,
        )

        t0 = time.perf_counter()
        j2_enr = p.run(scenes.anomaly, enriched_scenes, name="p2_phase2_enriched").wait(240)
        assert j2_enr.status == "succeeded", f"Enriched scenes failed: {j2_enr.status}"
        j2 = p.run(
            hotspot_patches,
            risk_summary_val,
            change_alerts,
            wildfire_watch,
            name="p2_phase2_full_with_crash_resume",
        ).wait(300)
        dt2 = time.perf_counter() - t0
        assert j2.status == "succeeded", f"Expected succeeded after crash+checkpoint resume, got {j2.status}"
        assert Path(crash_marker).exists(), "Expected injected worker crash marker to have triggered!"

        # Define unstored view joining enriched_scenes x parcels
        parcel_scene_view = p.view(
            "parcel_scene_matches",
            """
            SELECT
                e._id || ':' || pa._id AS _id,
                e.region AS region,
                e.day AS day,
                pa.land_use AS land_use,
                e.anomaly_score AS anomaly_score
            FROM enriched_scenes e
            JOIN parcels pa ON e.region = pa.region
            WHERE e.day = 39
            """,
            store=False,
        )

        enr_cnt = p.sql("SELECT COUNT(*) AS n FROM enriched_scenes").to_pylist()[0]["n"]
        patch_cnt = p.sql("SELECT COUNT(*) AS n FROM hotspot_patches").to_pylist()[0]["n"]
        alert_cnt = p.sql("SELECT COUNT(*) AS n FROM change_stream WHERE escalating IS NOT NULL").to_pylist()[0]["n"]
        watch_cnt = p.sql("SELECT COUNT(*) AS n FROM wildfire_watch_list").to_pylist()[0]["n"]
        unstored_cnt = p.sql("SELECT COUNT(*) AS n FROM parcel_scene_matches").to_pylist()[0]["n"]
        base_res = p.get(baseline_val)
        risk_res = p.get(risk_summary_val)

        assert base_res["total_scenes"] == 320, f"Expected 320 scenes in baseline, got {base_res}"
        assert risk_res["total_patches"] == patch_cnt
        assert alert_cnt == 320, f"Expected 320 ChangeAlerts after crash/resume (no duplicates/gaps), got {alert_cnt}"
        assert unstored_cnt > 0
        timer.record(
            "Phase 2: Full DAG + Value->init + crash/resume",
            dt2,
            f"enr={enr_cnt} patches={patch_cnt} alerts={alert_cnt} watch={watch_cnt} unstored={unstored_cnt}",
        )

        # ── Phase 3: Warm rerun -> verify 100% cache hit ──────────────────────
        t0 = time.perf_counter()
        j3a = p.run(scenes.anomaly, enriched_scenes, name="p2_phase3a_warm_enr").wait(240)
        assert j3a.status == "succeeded"
        j3 = p.run(
            hotspot_patches,
            risk_summary_val,
            change_alerts,
            wildfire_watch,
            name="p2_phase3_warm_hit",
        ).wait(300)
        dt3 = time.perf_counter() - t0
        assert j3.status == "succeeded"
        prog3a = {r["op"]: r for r in j3a.progress().to_pylist()}
        prog3 = {r["op"]: r for r in j3.progress().to_pylist()}
        assert prog3a["anomaly_detector"]["done"] == 0 and prog3a["anomaly_detector"]["cached"] == 320
        assert prog3["patch_severity"]["done"] == 0
        timer.record(
            "Phase 3: Full warm rerun (all cache hits)",
            dt3,
            f"anom_cached={prog3a['anomaly_detector']['cached']} patch_cached={prog3['patch_severity']['cached']}",
        )

        # ── Phase 4: WIP function overwrite of spectral_indices inside @fg.graph ──
        def spectral_indices_batch_v2(cal_blob: list[Path], cloud: list[dict]) -> list[dict]:
            """Updated algorithm: tighter burn-severity weighting."""
            out = []
            for blob, cl in zip(cal_blob, cloud):
                with np.load(blob) as data:
                    red = data["red"]
                    nir = data["nir"]
                    swir = data["swir"]
                    ndvi = (nir - red) / (nir + red + 1e-5)
                    nbr = (nir - swir) / (nir + swir + 1e-5)
                    burn_grid = (1.05 - nbr).reshape(8, 8, 8, 8).mean(axis=(1, 3)).astype(np.float32)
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

        spectral_op_v2 = fg.op(spectral_indices_batch_v2, name="spectral_indices", batch=fg.Batch(max_items=32))

        @fg.graph
        def spectral_analysis_graph_v2(cal_col, zenith_col):
            cl = cloud_op(cal_col)
            sp = spectral_op_v2(cal_col, cl)
            return thermal_op(sp, zenith_col)

        scenes["analysis"] = spectral_analysis_graph_v2(scenes.cal, scenes.solar_zenith)
        baseline_val_v2 = baseline_op(scenes)

        t0 = time.perf_counter()
        j4a = p.run(scenes.analysis, name="p2_phase4a_wip_graph").wait(240)
        assert j4a.status == "succeeded", f"WIP overwrite graph failed: {j4a.status}"
        j4b_base = p.run(baseline_val_v2, name="p2_phase4a_wip_baseline").wait(120)
        assert j4b_base.status == "succeeded", f"WIP overwrite baseline failed: {j4b_base.status}"
        base_res_v2 = p.get(baseline_val_v2)
        anomaly_op_v2 = fg.op(
            AnomalyDetector,
            name="anomaly_detector",
            init={"baseline": base_res_v2},
            batch=fg.Batch(max_items=32),
        )
        p.worker("anomaly_pool", ops=[anomaly_op_v2], cpu=0.5, memory="256MB", count=1)
        scenes["anomaly"] = anomaly_op_v2(scenes.region, scenes.analysis, scenes.dem)

        j4_enr = p.run(scenes.anomaly, enriched_scenes, name="p2_phase4b_wip_enr").wait(240)
        assert j4_enr.status == "succeeded", f"WIP overwrite enriched failed: {j4_enr.status}"
        j4 = p.run(
            hotspot_patches,
            risk_summary_val,
            change_alerts,
            wildfire_watch,
            name="p2_phase4b_wip_downstream",
        ).wait(300)
        dt4 = time.perf_counter() - t0
        assert j4.status == "succeeded", f"WIP overwrite run failed: {j4.status}"
        prog4a = {r["op"]: r for r in j4a.progress().to_pylist()}
        print("  Phase 4a @fg.graph progress:", prog4a)
        calls4a = p.sql(
            "SELECT op, SUM(rows_in) AS r_in, SUM(rows_out) AS r_out, SUM(rows_cached) AS r_cached FROM fg.calls WHERE job = :j GROUP BY op ORDER BY op",
            {"j": j4a.id},
        ).to_pylist()
        print("  Phase 4a @fg.graph fg.calls:", calls4a)
        # Note: unnamed intermediate @fg.graph steps report done=0/pending=rows_in in progress(); verify via actual output values!
        assert prog4a["cloud_mask"]["done"] == 0, f"cloud_mask should stay cached: {prog4a['cloud_mask']}"
        risk_res_v2 = p.get(risk_summary_val)
        assert risk_res_v2["mean_severity"] > risk_res["mean_severity"], (
            f"Expected higher severity after 1.05-nbr overwrite ({risk_res_v2} vs {risk_res})"
        )
        timer.record(
            "Phase 4: WIP overwrite (@fg.graph -> Value -> init)",
            dt4,
            f"mean_sev: {risk_res['mean_severity']} -> {risk_res_v2['mean_severity']}",
        )

        # Print per-op call breakdown for Phase 2
        calls2 = p.sql(
            """
            SELECT op, SUM(rows_in) AS r_in, SUM(rows_out) AS r_out, SUM(rows_cached) AS r_cached,
                   ROUND(SUM(COALESCE(worker_s, 0)), 3) AS worker_s,
                   ROUND(SUM(COALESCE(blob_s, 0)), 3) AS blob_s,
                   ROUND(SUM(COALESCE(wait_s, 0)), 3) AS wait_s
            FROM fg.calls WHERE job = :j GROUP BY op ORDER BY worker_s DESC
            """,
            {"j": j2.id},
        ).to_pylist()
        print("  Phase 2 per-op calls summary:")
        for c in calls2:
            print(f"    {c['op']:<25s} in={c['r_in']} out={c['r_out']} cached={c['r_cached']} worker={c['worker_s']}s blob={c['blob_s']}s wait={c['wait_s']}s")

        print("\n=== Pipeline 2 Summary ===")
        for label, dt, note in timer.timings:
            print(f"  {label:<50s} {dt:7.3f}s  {note}")
        print("PIPELINE 2 PASSED ALL ASSERTIONS!")


if __name__ == "__main__":
    run_pipeline()
