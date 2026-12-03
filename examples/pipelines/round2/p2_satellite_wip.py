"""Pipeline 2: Satellite Imagery & Geospatial Crop-Health / Flood Assessment WIP Pipeline.

15 ops + 1 stored SQL view + 1 single-use diagnostic op.
Exercises:
  - Async simulated latency (concurrency=8)
  - Variable-size binary raster payloads (8 KB to 512 KB, 64x variance)
  - Variable-cost batching: Batch(max_items=16, max_cost=300_000, cost="payload_bytes")
  - Transient retries (retries=3) succeeding on attempt 2/3
  - Permanent row failure + batch OOM split (retaining healthy siblings, recording poisoned row)
  - Single-use op (attach -> run -> SQL inspect -> del) & single-use .sql queries
  - Function overwrite mid-pipeline (parcel_yield_forecast v1 -> v2) with upstream cache reuse
  - Iterative table edits: append, update (fixing poisoned tiles), delete, and delta rerun
"""

from __future__ import annotations

import asyncio
import hashlib
import math
import os
import random
import tempfile
import time
from collections.abc import Iterator
from typing import Any

import fieldgraph as fg

REGIONS = ["CentralValley", "MississippiDelta", "GreatPlains", "ColumbiaBasin", "ImperialValley"]
CROPS = ["corn", "soybean", "wheat", "alfalfa", "rice", "almonds"]


def make_raster_payload(tile_idx: int, size_kb: int) -> bytes:
    """Deterministic pseudo-multispectral raster buffer of exact size_kb kilobytes."""
    seed_block = hashlib.sha256(f"tile-raster-{tile_idx}-{size_kb}".encode()).digest()
    repeats = (size_kb * 1024) // len(seed_block)
    return seed_block * repeats


def make_tiles(n: int = 60, start: int = 0, seed: int = 77) -> list[dict[str, Any]]:
    rng = random.Random(seed + start)
    size_choices_kb = [8, 16, 32, 64, 128, 256, 512]
    rows = []
    for i in range(start, start + n):
        tid = f"T{i:04d}"
        # Varied sizes: mostly 8-128 KB, some 256-512 KB to stress cost-based batching
        size_kb = size_choices_kb[i % len(size_choices_kb)]
        raster = make_raster_payload(i, size_kb)
        poison = "none"
        if tid == "T0017":
            poison = "perm_cal_fail"
        elif tid == "T0042":
            poison = "batch_oom"
        elif tid in {"T0009", "T0023", "T0037"}:
            poison = "flaky_twice"
        rows.append(
            {
                "id": tid,
                "region": REGIONS[i % len(REGIONS)],
                "crop_type": CROPS[i % len(CROPS)],
                "cloud_pct": round(rng.uniform(0.0, 0.65), 3),
                "lat": round(rng.uniform(32.0, 47.0), 4),
                "lon": round(rng.uniform(-122.0, -88.0), 4),
                "captured_day": 100 + (i % 14),
                "payload_bytes": len(raster),
                "raster": raster,
                "poison_mode": poison,
            }
        )
    return rows


# ── Ops on `tiles` (8 ops) ──────────────────────────────────────────────────────

async def fetch_weather_context(
    id: str, lat: float, lon: float, captured_day: int
) -> dict[str, float]:
    """Async meteorological lookup with simulated 20-45ms API latency."""
    delay_ms = 20 + (sum(ord(c) for c in id) % 26)
    await asyncio.sleep(delay_ms / 1000.0)
    rain_mm = round(max(0.0, 18.0 * math.sin(lat * 0.2 + captured_day * 0.3) + 12.0), 2)
    temp_c = round(24.0 - 0.35 * (lat - 32.0) + 2.0 * math.cos(lon * 0.1), 2)
    et0 = round(max(1.5, 0.22 * temp_c - 0.05 * rain_mm), 2)
    return {"rain_mm": rain_mm, "temp_c": temp_c, "et0": et0}


def compute_ndvi_batch(raster: list[bytes]) -> list[dict[str, float]]:
    """Variable-cost batched spectral index computation over raw raster bytes."""
    results = []
    for buf in raster:
        # Sample evenly across buffer to simulate NIR / RED / SWIR band extraction
        step = max(1, len(buf) // 512)
        sample = buf[::step]
        nir = sum(sample[0::3]) / max(1, len(sample[0::3]))
        red = sum(sample[1::3]) / max(1, len(sample[1::3]))
        swir = sum(sample[2::3]) / max(1, len(sample[2::3]))
        ndvi = round((nir - red) / max(1.0, nir + red), 4)
        ndwi = round((nir - swir) / max(1.0, nir + swir), 4)
        results.append({"ndvi": ndvi, "ndwi": ndwi, "n_bytes": float(len(buf))})
    return results


def calibrate_reflectance(
    id: str, spectral: dict[str, float], poison_mode: str, retry_dir: str
) -> float:
    """Radiometric calibration with deterministic transient retries and one permanent poison."""
    if poison_mode == "perm_cal_fail":
        raise RuntimeError(f"sensor calibration saturation on {id}")
    if poison_mode == "flaky_twice":
        marker = os.path.join(retry_dir, f"cal_{id}.attempts")
        attempts = 0
        if os.path.exists(marker):
            with open(marker) as f:
                attempts = len(f.read().splitlines())
        with open(marker, "a") as f:
            f.write(f"attempt-{attempts + 1}\n")
        if attempts < 2:
            raise ConnectionError(f"transient calibration service timeout on {id} (try {attempts + 1})")
    ndvi = float(spectral["ndvi"])
    return round(max(-1.0, min(1.0, ndvi * 1.12 + 0.38)), 4)


def cloud_adjusted_ndvi(cal_ndvi: float, cloud_pct: float) -> float:
    penalty = 0.25 * cloud_pct
    return round(max(0.0, min(1.0, cal_ndvi * (1.0 - penalty) + 0.15)), 4)


def compute_flood_mask_batch(
    id: list[str],
    spectral: list[dict[str, float]],
    weather: list[dict[str, float]],
    poison_mode: list[str],
) -> list[float]:
    """Batched flood-fraction estimator; throws MemoryError when a batch contains batch_oom."""
    for tid, pm in zip(id, poison_mode, strict=True):
        if pm == "batch_oom":
            raise MemoryError(f"simulated OOM decoding corrupted SWIR band in {tid}")
    out = []
    for sp, w in zip(spectral, weather, strict=True):
        ndwi = float(sp["ndwi"])
        rain = float(w["rain_mm"])
        frac = max(0.0, min(1.0, 0.25 + 0.45 * ndwi + (rain / 60.0) * 0.4))
        out.append(round(frac, 4))
    return out


def soil_moisture_index(
    weather: dict[str, float], flood_frac: float, adj_ndvi: float
) -> float:
    rain = float(weather["rain_mm"])
    et0 = float(weather["et0"])
    raw = (rain / max(1.0, et0 * 4.0)) * 0.45 + flood_frac * 0.35 + adj_ndvi * 0.20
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


# ── 1->N Expansion + Ops on `parcels` (6 ops) ───────────────────────────────────

def segment_parcels(
    id: str,
    region: str,
    crop_type: str,
    adj_ndvi: float,
    moisture: float,
    flood_frac: float,
    grade: str,
) -> Iterator[dict[str, Any]]:
    """Segment each satellite tile into 2-4 agricultural field parcels."""
    n_parcels = 4 if grade in {"FLOODED", "CRITICAL"} else (3 if grade == "STRESSED" else 2)
    for k in range(n_parcels):
        jitter = ((k - 1) * 0.04)
        yield {
            "id": f"{id}_P{k}",
            "tile_id": id,
            "region": region,
            "crop_type": crop_type,
            "parcel_ndvi": round(max(0.0, min(1.0, adj_ndvi + jitter)), 4),
            "parcel_moisture": round(max(0.0, min(1.0, moisture - jitter * 0.5)), 4),
            "parcel_flood": round(max(0.0, min(1.0, flood_frac + jitter * 0.6)), 4),
            "acreage": round(40.0 + 18.5 * (k + 1), 1),
        }


def parcel_water_stress(parcel_moisture: float, crop_type: str) -> float:
    target = {"rice": 0.72, "almonds": 0.52, "corn": 0.58, "soybean": 0.50, "wheat": 0.42, "alfalfa": 0.55}[crop_type]
    deficit = max(0.0, target - parcel_moisture)
    return round(min(1.0, deficit * 2.2), 4)


def parcel_flood_damage(parcel_flood: float, crop_type: str) -> float:
    tol = 0.75 if crop_type == "rice" else 0.38
    excess = max(0.0, parcel_flood - tol)
    return round(min(1.0, excess * 2.5), 4)


def parcel_yield_forecast_v1(
    parcel_ndvi: float, water_stress: float, flood_dmg: float, acreage: float
) -> float:
    """Yield forecast v1 (tons per parcel)."""
    base_per_acre = 4.2 * (0.4 + 0.6 * parcel_ndvi)
    factor = max(0.1, 1.0 - 0.55 * water_stress - 0.70 * flood_dmg)
    return round(base_per_acre * factor * acreage, 2)


def parcel_yield_forecast_v2(
    parcel_ndvi: float, water_stress: float, flood_dmg: float, acreage: float
) -> float:
    """Yield forecast v2 (nonlinear flood penalty + updated NDVI curve)."""
    base_per_acre = 4.6 * (0.35 + 0.65 * math.sqrt(max(0.0, parcel_ndvi)))
    factor = max(0.05, 1.0 - 0.45 * water_stress - 0.85 * (flood_dmg ** 1.2))
    return round(base_per_acre * factor * acreage, 2)


def parcel_irrigation_plan(water_stress: float, flood_dmg: float, acreage: float) -> str:
    if flood_dmg >= 0.30:
        return "DRAINAGE_PRIORITY"
    if water_stress >= 0.45:
        liters = int(acreage * water_stress * 1200)
        return f"IRRIGATE_{liters}L"
    return "HOLD"


def parcel_risk_summary(
    region: str, crop_type: str, yield_tons: float, plan: str
) -> str:
    return f"{region}/{crop_type}:yield={yield_tons:.1f}t:{plan}"


# ── Single-use diagnostic op ────────────────────────────────────────────────────

def spot_check_anomaly(parcel_ndvi: float, water_stress: float, yield_tons: float) -> str:
    if yield_tons < 120.0 and parcel_ndvi > 0.5:
        return "CHECK_FLOOD_OR_PEST"
    if water_stress > 0.6:
        return "SEVERE_DROUGHT"
    return "NORMAL"


# ── Stream reduction Value (op 15) ──────────────────────────────────────────────

def basin_report(rows: Iterator[dict[str, Any]]) -> dict[str, Any]:
    total_parcels = 0
    total_tons = 0.0
    drainage = 0
    irrigate = 0
    for r in rows:
        total_parcels += 1
        total_tons += float(r["parcel_yield_forecast"])
        plan = r["parcel_irrigation_plan"]
        if plan == "DRAINAGE_PRIORITY":
            drainage += 1
        elif plan.startswith("IRRIGATE_"):
            irrigate += 1
    return {
        "total_parcels": total_parcels,
        "total_yield_tons": round(total_tons, 2),
        "drainage_count": drainage,
        "irrigate_count": irrigate,
    }


def raster_cost(raster: bytes) -> float:
    return float(len(raster))


def wire_p2(p: fg.Project, tiles: fg.Table, retry_dir: str, yield_fn=parcel_yield_forecast_v1):
    tiles["weather"] = fg.op(
        fetch_weather_context, name="fetch_weather_context", concurrency=8
    )(tiles.id, tiles.lat, tiles.lon, tiles.captured_day)
    tiles["spectral"] = fg.op(
        compute_ndvi_batch,
        name="compute_ndvi_batch",
        batch=fg.Batch(max_items=16, max_cost=300_000, cost=raster_cost, max_wait_ms=25),
    )(tiles.raster)
    tiles["cal_ndvi"] = fg.op(
        calibrate_reflectance, name="calibrate_reflectance", retries=3
    )(tiles.id, tiles.spectral, tiles.poison_mode, retry_dir)
    tiles["adj_ndvi"] = fg.op(cloud_adjusted_ndvi, name="cloud_adjusted_ndvi")(
        tiles.cal_ndvi, tiles.cloud_pct
    )
    tiles["flood_frac"] = fg.op(
        compute_flood_mask_batch,
        name="compute_flood_mask_batch",
        batch=fg.Batch(max_items=8, max_wait_ms=20),
        retries=2,
    )(tiles.id, tiles.spectral, tiles.weather, tiles.poison_mode)
    tiles["moisture"] = fg.op(soil_moisture_index, name="soil_moisture_index")(
        tiles.weather, tiles.flood_frac, tiles.adj_ndvi
    )
    tiles["grade"] = fg.op(tile_health_grade, name="tile_health_grade")(
        tiles.adj_ndvi, tiles.moisture, tiles.flood_frac
    )
    tiles["alert"] = fg.op(tile_alert_flag, name="tile_alert_flag")(
        tiles.grade, tiles.cloud_pct
    )

    parcels = p.table(
        "parcels",
        fg.op(segment_parcels, name="segment_parcels")(
            tiles.id,
            tiles.region,
            tiles.crop_type,
            tiles.adj_ndvi,
            tiles.moisture,
            tiles.flood_frac,
            tiles.grade,
        ),
    )
    parcels["parcel_water_stress"] = fg.op(parcel_water_stress, name="parcel_water_stress")(
        parcels.parcel_moisture, parcels.crop_type
    )
    parcels["parcel_flood_damage"] = fg.op(parcel_flood_damage, name="parcel_flood_damage")(
        parcels.parcel_flood, parcels.crop_type
    )
    parcels["parcel_yield_forecast"] = fg.op(yield_fn, name="parcel_yield_forecast")(
        parcels.parcel_ndvi,
        parcels.parcel_water_stress,
        parcels.parcel_flood_damage,
        parcels.acreage,
    )
    parcels["parcel_irrigation_plan"] = fg.op(
        parcel_irrigation_plan, name="parcel_irrigation_plan"
    )(parcels.parcel_water_stress, parcels.parcel_flood_damage, parcels.acreage)
    parcels["parcel_risk_summary"] = fg.op(parcel_risk_summary, name="parcel_risk_summary")(
        parcels.region,
        parcels.crop_type,
        parcels.parcel_yield_forecast,
        parcels.parcel_irrigation_plan,
    )

    advisories = p.view(
        "regional_advisories",
        "SELECT _id, tile_id, region, crop_type, parcel_yield_forecast, "
        "parcel_irrigation_plan, parcel_risk_summary "
        "FROM parcels WHERE parcel_water_stress >= 0.30 OR parcel_flood_damage >= 0.25",
    )
    report = fg.op(basin_report, name="basin_report")(parcels)
    return tiles, parcels, advisories, report


def main() -> None:
    print("=== Pipeline 2: Satellite Imagery & Geospatial Crop-Health WIP Pipeline ===")
    timings: dict[str, float] = {}

    with tempfile.TemporaryDirectory(prefix="fg_p2_satellite_") as tmpdir:
        store_dir = os.path.join(tmpdir, "store")
        retry_dir = os.path.join(tmpdir, "retries")
        os.makedirs(retry_dir, exist_ok=True)

        p = fg.project("satellite_crop_wip", store=store_dir)
        tiles_data = make_tiles(60)
        total_mb = sum(r["payload_bytes"] for r in tiles_data) / (1024 * 1024)
        tiles = p.table("tiles", tiles_data)
        tiles, parcels, advisories, report = wire_p2(p, tiles, retry_dir, yield_fn=parcel_yield_forecast_v1)

        # Phase 1: Cold run with async latency, cost batching, transient retries, perm poison + batch OOM split
        t0 = time.perf_counter()
        j1 = p.run(tiles, parcels, advisories, report, name="p2_cold_partial").wait(120)
        timings["phase1_cold_partial"] = time.perf_counter() - t0
        assert j1.status == "partial", f"Expected partial status with 2 poisoned tiles, got {j1.status}"

        errs1 = p.sql(
            "SELECT op, _id, attempts, error_type, message FROM fg.errors WHERE job = :j ORDER BY op, _id",
            {"j": j1.id},
        ).to_pylist()
        err_map = {(e["op"], e["_id"]): e for e in errs1}
        assert ("calibrate_reflectance", "T0017") in err_map, f"Missing perm failure T0017: {errs1}"
        assert err_map[("calibrate_reflectance", "T0017")]["attempts"] == 3
        assert ("compute_flood_mask_batch", "T0042") in err_map, f"Missing batch OOM failure T0042: {errs1}"

        # Verify transient flaky tiles SUCCEEDED after 3 attempts
        for flaky_id in ["T0009", "T0023", "T0037"]:
            row = p.sql(
                "SELECT cal_ndvi, grade FROM tiles WHERE _id = :id", {"id": flaky_id}
            ).to_pylist()[0]
            assert row["cal_ndvi"] is not None and row["grade"] is not None, (
                f"Flaky tile {flaky_id} should have recovered on retry 3: {row}"
            )
        # Verify healthy siblings of T0042 succeeded despite batch OOM split!
        healthy_ok = p.sql(
            "SELECT count(*) AS n FROM tiles WHERE flood_frac IS NOT NULL"
        ).to_pylist()[0]["n"]
        assert healthy_ok == 59, f"Expected 59 tiles with flood_frac (batch split retained siblings), got {healthy_ok}"

        # Check variable-cost batching call stats
        ndvi_calls = p.sql(
            "SELECT rows_in, bytes_in, worker_s FROM fg.calls WHERE job = :j AND op = 'compute_ndvi_batch'",
            {"j": j1.id},
        ).to_pylist()
        rep_v1 = p.get(report)
        print(
            f"[Phase 1] Cold partial run in {timings['phase1_cold_partial']:.3f}s | "
            f"payload={total_mb:.2f} MiB | ndvi_batches={len(ndvi_calls)} "
            f"(sizes={[c['rows_in'] for c in ndvi_calls]}) | "
            f"healthy_flood={healthy_ok}/60 | errors={len(errs1)} | report={rep_v1}"
        )

        # Phase 2: Warm rerun (cached healthy rows stay cached; only the 2 poisoned rows retry)
        t0 = time.perf_counter()
        j2 = p.run(tiles, parcels, advisories, report, name="p2_warm_partial").wait(120)
        timings["phase2_warm_partial"] = time.perf_counter() - t0
        # Note: on warm rerun of a partial job, 59/60 rows are cached and the 1 uncached row fails,
        # which Fieldgraph classifies as "failed" (every executed row of that op failed) rather than "partial".
        assert j2.status in {"partial", "failed"}, f"Unexpected warm rerun status: {j2.status}"
        w_calls = p.sql(
            "SELECT op, sum(rows_out) AS out, sum(rows_cached) AS cached "
            "FROM fg.calls WHERE job = :j GROUP BY op",
            {"j": j2.id},
        ).to_pylist()
        out_by_op = {r["op"]: (r["out"] or 0, r["cached"] or 0) for r in w_calls}
        assert out_by_op.get("fetch_weather_context", (0, 0))[0] == 0, f"Weather should be 100% cached: {out_by_op}"
        assert out_by_op.get("compute_ndvi_batch", (0, 0))[0] == 0, f"NDVI should be 100% cached: {out_by_op}"
        print(
            f"[Phase 2] Warm rerun (status={j2.status}) in {timings['phase2_warm_partial']:.3f}s | "
            f"weather_out={out_by_op.get('fetch_weather_context', (0,0))[0]} "
            f"ndvi_out={out_by_op.get('compute_ndvi_batch', (0,0))[0]}"
        )

        # Phase 3: Single-use diagnostic op + single-use ad-hoc SQL inspection + del op
        t0 = time.perf_counter()
        parcels["spot_check_anomaly"] = fg.op(spot_check_anomaly, name="spot_check_anomaly")(
            parcels.parcel_ndvi, parcels.parcel_water_stress, parcels.parcel_yield_forecast
        )
        j3 = p.run(parcels.spot_check_anomaly, name="p2_single_use_diag").wait(60)
        assert j3.status == "succeeded", f"Single-use diagnostic failed: {j3.status}"
        diag_counts = p.sql(
            "SELECT spot_check_anomaly, count(*) AS n FROM parcels GROUP BY spot_check_anomaly ORDER BY n DESC"
        ).to_pylist()
        reg_sql = p.sql(
            "SELECT region, count(*) AS parcels, round(sum(parcel_yield_forecast), 1) AS tons "
            "FROM parcels GROUP BY region ORDER BY tons DESC"
        ).to_pylist()
        del parcels["spot_check_anomaly"]
        timings["phase3_single_use_op_and_sql"] = time.perf_counter() - t0
        assert sum(r["n"] for r in diag_counts) == rep_v1["total_parcels"]
        assert len(reg_sql) == len(REGIONS)
        print(
            f"[Phase 3] Single-use op + ad-hoc SQL + del in {timings['phase3_single_use_op_and_sql']:.3f}s | "
            f"diag={diag_counts}"
        )

        # Phase 4: Function overwrite (parcel_yield_forecast v1 -> v2)
        t0 = time.perf_counter()
        tiles, parcels, advisories, report_v2 = wire_p2(
            p, tiles, retry_dir, yield_fn=parcel_yield_forecast_v2
        )
        j4 = p.run(parcels, advisories, report_v2, name="p2_overwrite_yield_v2").wait(120)
        timings["phase4_overwrite_yield_v2"] = time.perf_counter() - t0
        # segment_parcels still retries the 2 poisoned parent tiles (T0017, T0042) until Phase 5 fixes them.
        assert j4.status == "partial", f"Expected partial before fixing poisoned tiles, got: {j4.status}"
        c4 = {
            r["op"]: (r["out"] or 0, r["cached"] or 0)
            for r in p.sql(
                "SELECT op, sum(rows_out) AS out, sum(rows_cached) AS cached "
                "FROM fg.calls WHERE job = :j GROUP BY op",
                {"j": j4.id},
            ).to_pylist()
        }
        assert c4.get("parcel_water_stress", (0, 0))[0] == 0, f"Upstream parcel op recomputed: {c4}"
        yield_out_4 = c4.get("parcel_yield_forecast", (0, 0))[0]
        assert yield_out_4 >= rep_v1["total_parcels"], f"v2 did not recompute: {c4}"
        sql_yield_v2 = round(
            p.sql("SELECT sum(parcel_yield_forecast) AS s FROM parcels").to_pylist()[0]["s"], 2
        )
        assert sql_yield_v2 != rep_v1["total_yield_tons"], (
            f"Expected SQL yield total to change v1->v2: {rep_v1['total_yield_tons']} vs {sql_yield_v2}"
        )
        rep_v2 = p.get(report_v2)
        notes = []
        if yield_out_4 > rep_v1["total_parcels"]:
            notes.append(f"BUG #4: 2x compute ({yield_out_4} vs {rep_v1['total_parcels']})")
        if rep_v2["total_yield_tons"] != sql_yield_v2:
            notes.append(f"BUG #5: stale Value {rep_v2['total_yield_tons']} != SQL {sql_yield_v2}")
        note_str = f" [{' | '.join(notes)}]" if notes else ""
        print(
            f"[Phase 4] Overwrite parcel_yield_forecast v1->v2 in {timings['phase4_overwrite_yield_v2']:.3f}s | "
            f"SQL yield_tons: {rep_v1['total_yield_tons']} -> {sql_yield_v2} | "
            f"water_stress_out={c4.get('parcel_water_stress', (0,0))[0]} yield_out={yield_out_4}{note_str}"
        )

        # Phase 5: Iterative edits (append 10, update 3 including fixing poisoned T0017 & T0042, delete 3)
        t0 = time.perf_counter()
        tiles.append(make_tiles(10, start=60, seed=555))
        tiles.update("T0017", poison_mode="none", cloud_pct=0.05)
        tiles.update("T0042", poison_mode="none", cloud_pct=0.08)
        tiles.update("T0005", cloud_pct=0.02)
        tiles.delete("T0000")
        tiles.delete("T0001")
        tiles.delete("T0002")

        j5 = p.run(tiles, parcels, advisories, report_v2, name="p2_iterative_edits_clean").wait(120)
        timings["phase5_iterative_edits_sync"] = time.perf_counter() - t0
        assert j5.status == "succeeded", (
            f"Expected full success after fixing poisoned tiles, got {j5.status}; "
            f"errors={p.sql('SELECT op, _id, message FROM fg.errors WHERE job = :j', {'j': j5.id}).to_pylist()}"
        )
        tile_cnt = p.sql("SELECT count(*) AS n FROM tiles").to_pylist()[0]["n"]
        assert tile_cnt == 67, f"Expected 60 + 10 - 3 = 67 tiles, got {tile_cnt}"
        deleted_parcels = p.sql(
            "SELECT count(*) AS n FROM parcels WHERE tile_id IN ('T0000', 'T0001', 'T0002')"
        ).to_pylist()[0]["n"]
        bug9_note = f" [BUG #9: {deleted_parcels} deleted-parent parcels leaked!]" if deleted_parcels > 0 else ""
        fixed_parcels = p.sql(
            "SELECT count(*) AS n FROM parcels WHERE tile_id IN ('T0017', 'T0042')"
        ).to_pylist()[0]["n"]
        assert fixed_parcels >= 4, f"Fixed tiles should now produce parcels, got {fixed_parcels}"

        c5 = {
            r["op"]: (r["out"] or 0, r["cached"] or 0)
            for r in p.sql(
                "SELECT op, sum(rows_out) AS out, sum(rows_cached) AS cached "
                "FROM fg.calls WHERE job = :j GROUP BY op",
                {"j": j5.id},
            ).to_pylist()
        }
        # Only the 10 appended tiles should compute weather (T0017, T0042, T0005 didn't change lat/lon/day!)
        weather_out_5 = c5.get("fetch_weather_context", (0, 0))[0]
        assert weather_out_5 == 10, f"Expected only 10 new tiles to run weather, got {weather_out_5} ({c5})"
        rep_final = p.get(report_v2)
        adv_cnt = p.sql("SELECT count(*) AS n FROM regional_advisories").to_pylist()[0]["n"]
        print(
            f"[Phase 5] Iterative edits (append 10, update 3, delete 3) succeeded in "
            f"{timings['phase5_iterative_edits_sync']:.3f}s | tiles={tile_cnt} "
            f"weather_out={weather_out_5} advisories={adv_cnt} | report={rep_final}{bug9_note}"
        )

    print("\n--- Pipeline 2 Timings Summary ---")
    for k, v in timings.items():
        print(f"  {k}: {v:.3f}s")


if __name__ == "__main__":
    main()
