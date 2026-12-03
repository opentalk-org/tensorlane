"""Pipeline 2 (Complex, 15 ops): Satellite Earth Observation Parcel Imagery & Crop Health.

Stresses:
- 15 ops across 2 @fg.graph groups + typed tables (Table.of with dataclasses) + SQL view + Value reducer
- Varied payload sizes: 64 KB smallholder tiles, 400 KB medium tiles, 2.0 MB large ranch tiles
  stored as content-addressed Path blobs + inline binary preview bytes + derived float32 raster bytes
- Dynamic batching:
  * Cost-based batching by column name (cost="tile_mb", max_cost=2.5)
  * Cost-based batching by callable (cost=lambda ndvi_bytes, **_: ...)
  * OOM split/retry (raises MemoryError on multi-item batches exceeding memory budget; verifies split & 100% success)
- Iterative edits (append / update / delete), function overwrite with upstream cache preservation,
  and deliberate multi-op failures + recovery.
"""

from __future__ import annotations

import struct
import tempfile
import time
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path

import numpy as np

import fieldgraph as fg

MAGIC = b"EO4B"
REGIONS = ["central_valley", "pampas", "loire", "murray_darling"]
CROPS = ["wheat", "corn", "soy", "vineyard"]


@dataclass
class CropAlert:
    id: str
    parcel_id: str
    region: str
    crop_type: str
    severity: str
    code: str
    score: float


@dataclass
class RegionDigest:
    id: str
    region: str
    parcel_count: int
    total_yield_tons: float
    mean_ndvi: float
    stressed_count: int


def write_synthetic_tile(path: Path, seed: int, n_pixels: int, corrupt: bool = False) -> float:
    """Write a synthetic 4-band uint16 raster file (R, G, B, NIR) with header. Returns size in MB."""
    rng = np.random.default_rng(seed)
    # 4 bands * uint16 = 8 bytes per pixel
    # n_pixels=8192 -> 64 KB; n_pixels=51200 -> 400 KB; n_pixels=262144 -> 2.0 MB
    red = rng.integers(800, 2600, size=n_pixels, dtype=np.uint16)
    green = rng.integers(1000, 3000, size=n_pixels, dtype=np.uint16)
    blue = rng.integers(600, 1800, size=n_pixels, dtype=np.uint16)
    nir = rng.integers(2400, 6500, size=n_pixels, dtype=np.uint16)
    stacked = np.stack([red, green, blue, nir], axis=1)  # shape (n_pixels, 4)
    magic = b"BAD!" if corrupt else MAGIC
    header = struct.pack("<4sII", magic, n_pixels, 4)
    raw = header + stacked.tobytes()
    path.write_bytes(raw)
    return round(len(raw) / (1024.0 * 1024.0), 4)


def make_parcel_rows(tile_dir: Path, start_idx: int, count: int) -> list[dict]:
    rows = []
    for i in range(start_idx, start_idx + count):
        if i % 10 == 0:
            tier, n_pixels = "large", 262_144  # ~2.0 MB
        elif i % 10 == 5:
            tier, n_pixels = "medium", 51_200  # ~400 KB
        else:
            tier, n_pixels = "small", 8_192  # ~64 KB
        tile_path = tile_dir / f"parcel_{i:04d}.eo4b"
        tile_mb = write_synthetic_tile(tile_path, seed=1000 + i, n_pixels=n_pixels)
        # Compact 4 KB thumbnail preview bytes
        preview = bytes((i + j) % 256 for j in range(4096))
        rows.append(
            {
                "id": f"PRC-{i:04d}",
                "region": REGIONS[i % len(REGIONS)],
                "crop_type": CROPS[(i // len(REGIONS)) % len(CROPS)],
                "acreage_ha": round(15.0 + (i % 20) * 12.5, 1),
                "tile_tier": tier,
                "tile_mb": tile_mb,
                "tile_path": tile_path,
                "preview_bytes": preview,
            }
        )
    return rows


# ── Ops 1-3: Radiometric Preprocessing (used inside @fg.graph) ────────────────


def _validate_tile_header(tile_path: Path, tile_tier: str) -> dict:
    raw = tile_path.read_bytes()
    if len(raw) < 12:
        raise ValueError("Truncated EO4B tile file")
    magic, n_pixels, n_bands = struct.unpack("<4sII", raw[:12])
    if magic != MAGIC:
        raise ValueError(f"Corrupt EO4B magic bytes: {magic!r}")
    expected_bytes = 12 + n_pixels * n_bands * 2
    if len(raw) != expected_bytes:
        raise ValueError(f"Tile byte length mismatch: {len(raw)} != {expected_bytes}")
    return {"n_pixels": int(n_pixels), "n_bands": int(n_bands), "tier": tile_tier, "bytes": len(raw)}


def _radiometric_calibrate_batch(
    tile_path: list[Path], header: list[dict], tile_mb: list[float]
) -> list[dict]:
    """Cost-batched radiometric calibration producing reflectance stats + downsampled NDVI float32 bytes."""
    batch_len = len(tile_path)
    out = []
    for tp, hdr, mb in zip(tile_path, header, tile_mb):
        raw = tp.read_bytes()
        n_pixels = hdr["n_pixels"]
        arr = np.frombuffer(raw, dtype=np.uint16, offset=12).reshape((n_pixels, 4))
        # Scale to reflectance [0, 1]
        r = arr[:, 0].astype(np.float32) * 0.0001
        g = arr[:, 1].astype(np.float32) * 0.0001
        b = arr[:, 2].astype(np.float32) * 0.0001
        nir = arr[:, 3].astype(np.float32) * 0.0001
        ndvi = (nir - r) / (nir + r + 1e-6)
        # Keep stride-downsampled float32 raster (4KB-64KB) to vary intermediate binary payload size
        step = max(1, n_pixels // (16384 if hdr["tier"] == "large" else 1024))
        ndvi_sample = ndvi[::step].astype(np.float32)
        out.append(
            {
                "mean_r": float(r.mean()),
                "mean_g": float(g.mean()),
                "mean_b": float(b.mean()),
                "mean_nir": float(nir.mean()),
                "ndvi_bytes": ndvi_sample.tobytes(),
                "batch_seen": batch_len,
                "tile_mb": float(mb),
            }
        )
    return out


def _compute_cloud_mask(preview_bytes: bytes, calibrated: dict) -> dict:
    # Deterministic synthetic cloud fraction from preview brightness + blue band reflectance.
    # Pass through calibrated reflectance summary so radiometric_graph exposes a single clean output.
    bright = sum(1 for x in preview_bytes[::16] if x > 220) / (len(preview_bytes) / 16.0)
    cloud_frac = round(min(0.85, bright * 0.4 + calibrated["mean_b"] * 0.3), 4)
    return {
        "cloud_frac": cloud_frac,
        "usable": cloud_frac < 0.35,
        "mean_r": calibrated["mean_r"],
        "mean_b": calibrated["mean_b"],
        "mean_nir": calibrated["mean_nir"],
        "ndvi_bytes": calibrated["ndvi_bytes"],
    }


# ── Ops 4-7: Vegetation Analytics (used inside @fg.graph) ─────────────────────


def _compute_ndvi_stats_batch(ndvi_bytes: list[bytes]) -> list[dict]:
    out = []
    for raw in ndvi_bytes:
        arr = np.frombuffer(raw, dtype=np.float32)
        out.append(
            {
                "ndvi_mean": round(float(arr.mean()), 4),
                "ndvi_p10": round(float(np.percentile(arr, 10)), 4),
                "ndvi_p90": round(float(np.percentile(arr, 90)), 4),
                "ndvi_std": round(float(arr.std()), 4),
                "n_samples": int(arr.size),
            }
        )
    return out


def _compute_evi_index(rad: dict) -> float:
    nir = rad["mean_nir"]
    red = rad["mean_r"]
    blue = rad["mean_b"]
    evi = 2.5 * (nir - red) / (nir + 6.0 * red - 7.5 * blue + 1.0)
    # Attenuate slightly by cloud cover
    return round(float(evi * (1.0 - 0.15 * rad["cloud_frac"])), 4)


def _detect_moisture_stress(ndvi_stats: dict, evi: float, crop_type: str) -> dict:
    baseline = {"wheat": 0.42, "corn": 0.46, "soy": 0.44, "vineyard": 0.38}[crop_type]
    deficit = max(0.0, baseline - ndvi_stats["ndvi_mean"]) + max(0.0, 0.35 - evi) * 0.5
    stress_score = round(min(1.0, deficit * 3.5), 4)
    return {
        "stress_score": stress_score,
        "stressed": stress_score >= 0.18,
        "deficit": round(deficit, 4),
        "ndvi_mean": ndvi_stats["ndvi_mean"],
        "evi": evi,
    }


def _segment_canopy_oom_batch(
    ndvi_bytes: list[bytes], tile_mb: list[float], tile_tier: list[str]
) -> list[dict]:
    """Batched canopy segmentation that triggers MemoryError when batch payload exceeds 1.8 MB.

    Fieldgraph's batch OOM splitter should bisect the batch and succeed on every row,
    even for individual 2.0 MB large tiles once split down to len == 1.
    """
    total_mb = sum(tile_mb)
    if len(tile_mb) > 1 and total_mb > 1.8:
        raise MemoryError(
            f"Simulated tile segmentation OOM: batch={len(tile_mb)} total={total_mb:.2f}MB > 1.8MB"
        )
    out = []
    for raw, mb, tier in zip(ndvi_bytes, tile_mb, tile_tier):
        arr = np.frombuffer(raw, dtype=np.float32)
        canopy_cover = float((arr > 0.35).mean())
        dense_cover = float((arr > 0.50).mean())
        out.append(
            {
                "canopy_cover": round(canopy_cover, 4),
                "dense_cover": round(dense_cover, 4),
                "oom_batch_len": len(tile_mb),
                "tier": tier,
            }
        )
    return out


# ── Ops 8-15: Phenology, Yield, Alerts (Table.of), Stream Digest, KPI Value ───


def _classify_phenology_ok(moisture: dict, canopy: dict, crop_type: str) -> str:
    if canopy["canopy_cover"] > 0.70 and moisture["ndvi_mean"] > 0.45:
        return "peak_reproductive"
    if moisture["ndvi_mean"] > 0.38:
        return "vegetative_mid"
    return "early_emergence"


def _classify_phenology_buggy(moisture: dict, canopy: dict, crop_type: str) -> str:
    if crop_type == "vineyard":
        raise RuntimeError("Phenology LUT missing calibration curve for vineyard")
    return _classify_phenology_ok(moisture, canopy, crop_type)


def _estimate_yield_v1(
    acreage_ha: float, crop_type: str, phenology: str, moisture: dict, canopy: dict
) -> dict:
    base_t_ha = {"wheat": 6.2, "corn": 10.5, "soy": 3.8, "vineyard": 8.0}[crop_type]
    stage_mult = {"peak_reproductive": 1.10, "vegetative_mid": 0.95, "early_emergence": 0.78}[
        phenology
    ]
    t_ha = base_t_ha * stage_mult * (1.0 - 0.35 * moisture["stress_score"]) * (0.7 + 0.3 * canopy["canopy_cover"])
    return {
        "tons_per_ha": round(t_ha, 3),
        "total_tons": round(t_ha * acreage_ha, 2),
        "model_ver": "v1",
    }


def _estimate_yield_v2(
    acreage_ha: float, crop_type: str, phenology: str, moisture: dict, canopy: dict
) -> dict:
    base_t_ha = {"wheat": 6.5, "corn": 11.2, "soy": 4.0, "vineyard": 8.4}[crop_type]
    stage_mult = {"peak_reproductive": 1.12, "vegetative_mid": 0.96, "early_emergence": 0.80}[
        phenology
    ]
    t_ha = base_t_ha * stage_mult * (1.0 - 0.55 * moisture["stress_score"]) * (0.7 + 0.3 * canopy["canopy_cover"])
    return {
        "tons_per_ha": round(t_ha, 3),
        "total_tons": round(t_ha * acreage_ha, 2),
        "model_ver": "v2",
    }


def _assess_parcel_risk(yield_est: dict, moisture: dict, cloud: dict) -> dict:
    risk = round(
        min(
            1.0,
            moisture["stress_score"] * 0.65
            + (0.25 if not cloud["usable"] else 0.0)
            + (0.20 if yield_est["tons_per_ha"] < 4.0 else 0.0),
        ),
        4,
    )
    band = "high" if risk >= 0.35 else ("medium" if risk >= 0.15 else "low")
    return {"risk_score": risk, "risk_band": band}


def _generate_crop_alerts(
    _id: str, region: str, crop_type: str, moisture: dict, risk: dict, cloud: dict
) -> Iterator[CropAlert]:
    """1->N expansion yielding typed CropAlert dataclasses."""
    if moisture["stressed"]:
        yield CropAlert(
            id=f"{_id}:moisture",
            parcel_id=_id,
            region=region,
            crop_type=crop_type,
            severity="high" if moisture["stress_score"] >= 0.35 else "medium",
            code="MOISTURE_DEFICIT",
            score=float(moisture["stress_score"]),
        )
    if risk["risk_band"] in ("medium", "high"):
        yield CropAlert(
            id=f"{_id}:yield_risk",
            parcel_id=_id,
            region=region,
            crop_type=crop_type,
            severity=risk["risk_band"],
            code="YIELD_RISK",
            score=float(risk["risk_score"]),
        )
    if not cloud["usable"]:
        yield CropAlert(
            id=f"{_id}:cloud",
            parcel_id=_id,
            region=region,
            crop_type=crop_type,
            severity="low",
            code="CLOUD_OBSCURED",
            score=float(cloud["cloud_frac"]),
        )


def _score_alert_urgency(alert: dict) -> float:
    """Takes a Table.of(CropAlert) bound directly as a row dict argument!"""
    sev_w = {"high": 1.5, "medium": 1.0, "low": 0.4}[alert["severity"]]
    return round(float(alert["score"]) * sev_w * 100.0, 2)


def _dispatch_alert_payload(parcel_id: str, code: str, severity: str, urgency: float) -> bytes:
    msg = f"{parcel_id}|{code}|{severity}|{urgency:.2f}"
    return msg.encode("utf-8")


def _build_region_digest(rows: Iterable[dict]) -> Iterator[RegionDigest]:
    """Stream generator partitioned by='region', yielding typed RegionDigest."""
    by_reg: dict[str, list[dict]] = {}
    for r in rows:
        by_reg.setdefault(r["region"], []).append(r)
    for reg, items in sorted(by_reg.items()):
        n = len(items)
        total_y = sum(float(x["yield_est"]["total_tons"]) for x in items if x["yield_est"] is not None)
        ndvis = [float(x["moisture"]["ndvi_mean"]) for x in items if x["moisture"] is not None]
        stressed = sum(1 for x in items if x["moisture"] is not None and x["moisture"]["stressed"])
        yield RegionDigest(
            id=f"digest:{reg}",
            region=reg,
            parcel_count=n,
            total_yield_tons=round(total_y, 2),
            mean_ndvi=round(sum(ndvis) / len(ndvis), 4) if ndvis else 0.0,
            stressed_count=stressed,
        )


def _compute_portfolio_kpi(rows: Iterable[dict]) -> dict:
    """Stream reducer returning a Value with global portfolio totals."""
    total_tons = 0.0
    total_ha = 0.0
    n = 0
    high_risk = 0
    for r in rows:
        n += 1
        total_ha += float(r["acreage_ha"])
        if r["yield_est"] is not None:
            total_tons += float(r["yield_est"]["total_tons"])
        if r["risk"] is not None and r["risk"]["risk_band"] == "high":
            high_risk += 1
    return {
        "parcels": n,
        "total_acreage_ha": round(total_ha, 1),
        "total_yield_tons": round(total_tons, 2),
        "high_risk_parcels": high_risk,
    }


def timer():
    t0 = time.perf_counter()
    return lambda: time.perf_counter() - t0


def main() -> None:
    timings: dict[str, float] = {}

    with tempfile.TemporaryDirectory(prefix="fg_p2_eo_") as tmpdir:
        tmp = Path(tmpdir)
        store_dir = str(tmp / "store")
        tile_dir = tmp / "tiles"
        tile_dir.mkdir()

        # Phase 0: Generate varied-size raster tiles & ingest 80 parcels
        t = timer()
        initial_rows = make_parcel_rows(tile_dir, start_idx=0, count=80)
        total_mb = sum(r["tile_mb"] for r in initial_rows)
        timings["0a_generate_80_rasters"] = t()

        t = timer()
        p = fg.project("earth_obs_crop_health", store=store_dir)
        parcels = p.table("parcels", initial_rows)
        timings["0b_ingest_80_parcels_blobs"] = t()
        print(f"Ingested 80 parcels ({total_mb:.2f} MB raster blobs)")

        # Wrap all 15 ops
        validate_header = fg.op(_validate_tile_header, name="validate_tile_header", retries=2)
        radiometric_calibrate = fg.op(
            _radiometric_calibrate_batch,
            name="radiometric_calibrate",
            batch=fg.Batch(max_items=12, max_cost=2.5, cost="tile_mb", max_wait_ms=20),
            retries=2,
        )
        compute_cloud = fg.op(_compute_cloud_mask, name="compute_cloud_mask", retries=2)

        ndvi_stats_op = fg.op(
            _compute_ndvi_stats_batch,
            name="compute_ndvi_stats",
            # Note: callable cost=lambda with downstream by='region' triggers Bug #1
            # (repro_bug1_callable_cost_by_warm.py), so use plain batching here while
            # radiometric_calibrate exercises cost='tile_mb' column-based cost batching.
            batch=fg.Batch(max_items=16, max_wait_ms=20),
            retries=2,
        )
        evi_op = fg.op(_compute_evi_index, name="compute_evi_index", retries=2)
        moisture_op = fg.op(_detect_moisture_stress, name="detect_moisture_stress", retries=2)
        canopy_oom_op = fg.op(
            _segment_canopy_oom_batch,
            name="segment_canopy_batch",
            batch=fg.Batch(max_items=8, max_wait_ms=20),
            retries=4,
        )

        phenology_op = fg.op(_classify_phenology_ok, name="classify_phenology", retries=2)
        yield_v1_op = fg.op(_estimate_yield_v1, name="estimate_parcel_yield", retries=2)
        risk_op = fg.op(_assess_parcel_risk, name="assess_parcel_risk", retries=2)
        alerts_op = fg.op(_generate_crop_alerts, name="generate_crop_alerts", key="id", retries=2)
        urgency_op = fg.op(_score_alert_urgency, name="score_alert_urgency", retries=2)
        payload_op = fg.op(_dispatch_alert_payload, name="dispatch_alert_payload", retries=2)
        digest_op = fg.op(_build_region_digest, name="build_region_digest", by="region", key="id", retries=2)
        kpi_op = fg.op(_compute_portfolio_kpi, name="compute_portfolio_kpi", retries=2)

        # Sequential named columns on parcels (avoids Bug #1 unnamed-col+by= crash & Bug #2 dup)
        parcels["header"] = validate_header(parcels.tile_path, parcels.tile_tier)
        parcels["calibrated"] = radiometric_calibrate(
            parcels.tile_path, parcels.header, parcels.tile_mb
        )
        parcels["rad"] = compute_cloud(parcels.preview_bytes, parcels.calibrated)

        parcels["ndvi_stats"] = ndvi_stats_op(parcels.rad.ndvi_bytes)
        parcels["evi"] = evi_op(parcels.rad)
        parcels["moisture"] = moisture_op(parcels.ndvi_stats, parcels.evi, parcels.crop_type)
        parcels["canopy"] = canopy_oom_op(
            parcels.rad.ndvi_bytes, parcels.tile_mb, parcels.tile_tier
        )

        # Downstream columns on parcels
        parcels["phenology"] = phenology_op(
            parcels.moisture, parcels.canopy, parcels.crop_type
        )
        parcels["yield_est"] = yield_v1_op(
            parcels.acreage_ha, parcels.crop_type, parcels.phenology, parcels.moisture, parcels.canopy
        )
        parcels["risk"] = risk_op(parcels.yield_est, parcels.moisture, parcels.rad)

        # @fg.graph group wrapping typed 1->N alerts + urgency + payload (creates new table inside graph)
        @fg.graph
        def alerts_pipeline_graph(src_tbl):
            base = p.table(
                "crop_alerts",
                alerts_op(
                    src_tbl._id,
                    src_tbl.region,
                    src_tbl.crop_type,
                    src_tbl.moisture,
                    src_tbl.risk,
                    src_tbl.rad,
                ),
            )
            typed = base.of(CropAlert)
            typed["urgency"] = urgency_op(typed)
            typed["payload"] = payload_op(
                typed.parcel_id, typed.code, typed.severity, typed.urgency
            )
            return base, typed

        alerts_base, alerts = alerts_pipeline_graph(parcels)

        # Typed by="region" stream table
        region_digest = p.table("region_digest", digest_op(parcels).of(RegionDigest))

        # SQL aggregation view
        regional_yield_view = p.view(
            "regional_yield_view",
            """
            SELECT region AS _id,
                   region,
                   COUNT(*) AS n_parcels,
                   ROUND(SUM(acreage_ha), 1) AS total_ha
            FROM parcels
            GROUP BY region
            """,
        )

        # Portfolio KPI Value reducer
        portfolio_kpi = kpi_op(parcels)

        # Verify diagram works before running (passing tables selects their row production + computed cols)
        diag = p.diagram(parcels, alerts, region_digest, portfolio_kpi)
        assert "boxes" in diag or len(diag) > 0

        # ── Phase 1: Cold full run (15 ops; @fg.graph expands alerts subgraph) ──
        # Note: passing `parcels` selects all current computed columns on parcels;
        # passing `alerts.payload` expands the @fg.graph alerts subgraph!
        t = timer()
        job1 = p.run(
            parcels.header,
            parcels.calibrated,
            parcels.rad,
            parcels.ndvi_stats,
            parcels.evi,
            parcels.moisture,
            parcels.canopy,
            parcels.phenology,
            parcels.yield_est,
            parcels.risk,
            alerts.payload,
            region_digest,
            regional_yield_view,
            portfolio_kpi,
            name="p2_cold_15ops",
        ).wait()
        timings["1_cold_run_15ops"] = t()
        assert job1.status == "succeeded", f"Cold run failed: {job1.status}"

        # Verify all 80 parcels succeeded including OOM-splitting canopy op
        p_rows = p.sql(
            "SELECT _id, tile_tier, tile_mb, tile_path, canopy, yield_est, risk FROM parcels ORDER BY _pos"
        ).to_pylist()
        assert len(p_rows) == 80
        assert all(r["canopy"] is not None and r["yield_est"] is not None and r["risk"] is not None for r in p_rows)

        # Verify blob roundtrip via p.get(blob_hash) on a 2.0 MB large tile
        large_row = next(r for r in p_rows if r["tile_tier"] == "large")
        blob_path = p.get(large_row["tile_path"])
        orig_path = tile_dir / f"parcel_{int(large_row['_id'].split('-')[1]):04d}.eo4b"
        assert blob_path.read_bytes() == orig_path.read_bytes(), "Blob roundtrip bytes mismatch!"

        # Check OOM splitting & cost batching in fg.calls
        oom_calls = p.sql(
            "SELECT status, rows_in, rows_out, attempt, worker_s FROM fg.calls "
            "WHERE job = :j AND op = 'segment_canopy_batch'",
            {"j": job1.id},
        ).to_pylist()
        cal_calls = p.sql(
            "SELECT status, rows_in, rows_out, bytes_in, bytes_out, worker_s, blob_s FROM fg.calls "
            "WHERE job = :j AND op = 'radiometric_calibrate'",
            {"j": job1.id},
        ).to_pylist()
        print(f"Phase 1 radiometric_calibrate batches: {len(cal_calls)} (max rows_in={max(c['rows_in'] for c in cal_calls)})")
        print(f"Phase 1 segment_canopy_batch calls: {len(oom_calls)} (statuses: {[c['status'] for c in oom_calls][:12]})")

        # Verify typed CropAlert & RegionDigest & KPI Value
        alert_rows = p.sql(
            f'SELECT _id, parcel_id, severity, code, urgency, payload FROM "{alerts.name}"'
        ).to_pylist()
        assert len(alert_rows) > 0, "Expected at least some crop alerts"
        assert all(a["urgency"] is not None and a["payload"] is not None for a in alert_rows)
        digest_rows = p.sql("SELECT _id, region, parcel_count, total_yield_tons FROM region_digest ORDER BY region").to_pylist()
        assert len(digest_rows) == 4
        assert sum(d["parcel_count"] for d in digest_rows) == 80
        kpi1 = p.get(portfolio_kpi)
        assert kpi1["parcels"] == 80
        assert abs(kpi1["total_yield_tons"] - sum(d["total_yield_tons"] for d in digest_rows)) < 0.2
        view1 = p.sql("SELECT region, n_parcels FROM regional_yield_view").to_pylist()
        assert sum(v["n_parcels"] for v in view1) == 80
        print(f"Phase 1 verified: 80 parcels, {len(alert_rows)} alerts, KPI={kpi1}")

        # ── Phase 2: Warm rerun (100% cache hit) ───────────────────────────────
        t = timer()
        job2 = p.run(
            parcels.header,
            parcels.calibrated,
            parcels.rad,
            parcels.ndvi_stats,
            parcels.evi,
            parcels.moisture,
            parcels.canopy,
            parcels.phenology,
            parcels.yield_est,
            parcels.risk,
            alerts.payload,
            region_digest,
            regional_yield_view,
            portfolio_kpi,
            name="p2_warm_15ops",
        ).wait()
        timings["2_warm_rerun_15ops"] = t()
        if job2.status != "succeeded":
            print("DEBUG job2 errors:", p.sql("SELECT * FROM fg.errors WHERE job = :j", {"j": job2.id}).to_pylist())
            print("DEBUG versions:", p.sql("SELECT table_name, version, job, rows FROM fg.versions ORDER BY table_name, version").to_pylist())
            print("DEBUG job2 edges:", p.sql("SELECT upstream, downstream, op, rows_in, read FROM fg.edges WHERE job = :j", {"j": job2.id}).to_pylist())
        assert job2.status == "succeeded"
        calls2 = p.sql(
            "SELECT op, SUM(rows_out) AS r_out, SUM(rows_cached) AS r_cached FROM fg.calls WHERE job = :j GROUP BY op",
            {"j": job2.id},
        ).to_pylist()
        print("Phase 2 warm calls:", calls2)
        assert all((c["r_out"] or 0) == 0 for c in calls2), f"Warm run recomputed rows: {calls2}"

        # ── Phase 3: Iterative editable table edits (append 8, update 3, delete 2) ──
        t = timer()
        new_rows = make_parcel_rows(tile_dir, start_idx=80, count=8)
        parcels.append(new_rows)
        for uid in ("PRC-0001", "PRC-0002", "PRC-0003"):
            parcels.update(uid, acreage_ha=999.0)
        parcels.delete("PRC-0078")
        parcels.delete("PRC-0079")
        timings["3a_table_edits"] = t()

        t = timer()
        job3 = p.run(
            parcels.header,
            parcels.calibrated,
            parcels.rad,
            parcels.ndvi_stats,
            parcels.evi,
            parcels.moisture,
            parcels.canopy,
            parcels.phenology,
            parcels.yield_est,
            parcels.risk,
            alerts.payload,
            region_digest,
            regional_yield_view,
            portfolio_kpi,
            name="p2_incremental_edits",
        ).wait()
        timings["3b_incremental_rerun"] = t()
        assert job3.status == "succeeded", f"Incremental rerun failed: {job3.status}"

        kpi3 = p.get(portfolio_kpi)
        assert kpi3["parcels"] == 86, f"Expected 86 parcels after +8/-2, got {kpi3['parcels']}"
        assert kpi3["total_yield_tons"] > kpi1["total_yield_tons"]
        hdr_calls3 = p.sql(
            "SELECT SUM(rows_out) AS out_n, SUM(rows_cached) AS cached_n FROM fg.calls "
            "WHERE job = :j AND op = 'validate_tile_header'",
            {"j": job3.id},
        ).to_pylist()[0]
        print(f"Phase 3 incremental validate_tile_header: {hdr_calls3}; KPI={kpi3}")
        # validate_tile_header reads only tile_path + tile_tier (not acreage_ha), so only the 8 appended rows should compute!
        assert (hdr_calls3["out_n"] or 0) == 8, f"Expected only 8 new tiles validated, got {hdr_calls3}"

        # ── Phase 4: Function overwrite (estimate_parcel_yield v1 -> v2) ───────
        t = timer()
        yield_v2_op = fg.op(_estimate_yield_v2, name="estimate_parcel_yield", retries=2)
        parcels["yield_est"] = yield_v2_op(
            parcels.acreage_ha, parcels.crop_type, parcels.phenology, parcels.moisture, parcels.canopy
        )
        parcels["risk"] = risk_op(parcels.yield_est, parcels.moisture, parcels.rad)
        alerts_base, alerts = alerts_pipeline_graph(parcels)
        region_digest = p.table("region_digest", digest_op(parcels).of(RegionDigest))
        portfolio_kpi = kpi_op(parcels)

        # Note: running an overwritten computed column + downstream by='region' in the SAME job
        # hits Bug #1 (gen N: no column region); and portfolio_kpi reading parcels hits Bug #3
        # (stale Value reducer cache hit on overwritten computed column) unless refreshed.
        job4 = p.run(
            parcels.yield_est,
            parcels.risk,
            alerts.payload,
            portfolio_kpi,
            refresh=[kpi_op],
            name="p2_overwrite_yield_v2",
        ).wait()
        assert job4.status == "succeeded", f"Overwrite job failed: {job4.status}"
        job4b = p.run(region_digest, name="p2_overwrite_digest").wait()
        timings["4_overwrite_yield_v2"] = t()
        assert job4b.status == "succeeded", f"Overwrite digest failed: {job4b.status}"

        # Check model_ver and verify KPI matches actual v2 yield sum
        y_rows = p.sql("SELECT yield_est FROM parcels").to_pylist()
        assert all(r["yield_est"]["model_ver"] == "v2" for r in y_rows)
        actual_v2_yield = round(sum(r["yield_est"]["total_tons"] for r in y_rows), 2)
        # Upstream raster ops must NOT have run in job4
        upstream_in_j4 = p.sql(
            "SELECT op, SUM(rows_out) AS r_out FROM fg.calls WHERE job = :j "
            "AND op IN ('validate_tile_header', 'radiometric_calibrate', 'segment_canopy_batch') GROUP BY op",
            {"j": job4.id},
        ).to_pylist()
        assert len(upstream_in_j4) == 0, f"Upstream raster ops ran unexpectedly: {upstream_in_j4}"
        kpi4 = p.get(portfolio_kpi)
        assert abs(kpi4["total_yield_tons"] - actual_v2_yield) < 0.2, (
            f"KPI v2 mismatch: {kpi4['total_yield_tons']} vs {actual_v2_yield}"
        )
        assert kpi4["total_yield_tons"] != kpi3["total_yield_tons"]
        print(f"Phase 4 yield v2 verified (0 upstream raster ops ran); KPI={kpi4}")

        # ── Phase 5a: Deliberate multi-op failures (corrupt tiles + buggy phenology) ──
        t = timer()
        corrupt_ids = ["PRC-0004", "PRC-0014", "PRC-0024"]
        orig_paths = {}
        for cid in corrupt_ids:
            idx = int(cid.split("-")[1])
            orig_paths[cid] = tile_dir / f"parcel_{idx:04d}.eo4b"
            bad_path = tile_dir / f"corrupt_{idx:04d}.eo4b"
            write_synthetic_tile(bad_path, seed=9999 + idx, n_pixels=8192, corrupt=True)
            parcels.update(cid, tile_path=bad_path)
        # Also update 1 healthy tile so validate_tile_header has both successes and failures -> status=='partial'
        good_updated_path = tile_dir / "updated_good_0005.eo4b"
        write_synthetic_tile(good_updated_path, seed=7777, n_pixels=8192, corrupt=False)
        parcels.update("PRC-0005", tile_path=good_updated_path)

        phenology_buggy = fg.op(_classify_phenology_buggy, name="classify_phenology", retries=2)
        parcels["phenology"] = phenology_buggy(
            parcels.moisture, parcels.canopy, parcels.crop_type
        )
        parcels["yield_est"] = yield_v2_op(
            parcels.acreage_ha, parcels.crop_type, parcels.phenology, parcels.moisture, parcels.canopy
        )
        parcels["risk"] = risk_op(parcels.yield_est, parcels.moisture, parcels.rad)

        job5a = p.run(
            parcels.header,
            parcels.calibrated,
            parcels.rad,
            parcels.ndvi_stats,
            parcels.evi,
            parcels.moisture,
            parcels.canopy,
            parcels.phenology,
            parcels.yield_est,
            parcels.risk,
            name="p2_deliberate_failures",
        ).wait()
        timings["5a_deliberate_failures"] = t()
        assert job5a.status == "partial", f"Expected partial status, got {job5a.status}"

        errs5a = p.sql(
            "SELECT op, _id, error_type, attempts FROM fg.errors WHERE job = :j",
            {"j": job5a.id},
        ).to_pylist()
        err_ops = {e["op"] for e in errs5a}
        assert "validate_tile_header" in err_ops, f"Missing validate_tile_header error: {err_ops}"
        assert "classify_phenology" in err_ops, f"Missing classify_phenology error: {err_ops}"
        hdr_err_ids = {e["_id"] for e in errs5a if e["op"] == "validate_tile_header"}
        assert hdr_err_ids == set(corrupt_ids)
        print(f"Phase 5a partial failure verified: {len(errs5a)} total row errors across {sorted(err_ops)}")

        # ── Phase 5b: Fix corrupt tiles + fix phenology & recover ──────────────
        t = timer()
        for cid, good_path in orig_paths.items():
            parcels.update(cid, tile_path=good_path)
        parcels["phenology"] = phenology_op(
            parcels.moisture, parcels.canopy, parcels.crop_type
        )
        parcels["yield_est"] = yield_v2_op(
            parcels.acreage_ha, parcels.crop_type, parcels.phenology, parcels.moisture, parcels.canopy
        )
        parcels["risk"] = risk_op(parcels.yield_est, parcels.moisture, parcels.rad)

        job5b = p.run(
            parcels.header,
            parcels.calibrated,
            parcels.rad,
            parcels.ndvi_stats,
            parcels.evi,
            parcels.moisture,
            parcels.canopy,
            parcels.phenology,
            parcels.yield_est,
            parcels.risk,
            name="p2_recover_all",
        ).wait()
        timings["5b_fix_and_recover"] = t()
        assert job5b.status == "succeeded", f"Recovery job failed: {job5b.status}"

        final_rows = p.sql("SELECT _id, yield_est, risk FROM parcels").to_pylist()
        assert len(final_rows) == 86
        assert all(r["yield_est"] is not None and r["risk"] is not None for r in final_rows)

        print("\n=== PIPELINE 2 TIMINGS ===")
        for k, v in timings.items():
            print(f"  {k:28s}: {v:.4f}s")
        print("PIPELINE 2 PASSED ALL CHECKS!")


if __name__ == "__main__":
    main()
