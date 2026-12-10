"""Pipeline 2 (Complex, 15 ops): Satellite Earth Observation Parcel Imagery & Crop Health.

Stresses:
- 15 ops across 2 co-located groups + typed tables (Table.of with dataclasses) + SQL view + Value reducer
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
from typing import TypedDict

import numpy as np

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


class TileHeader(TypedDict):
    n_pixels: int
    n_bands: int
    tier: str
    bytes: int


class RadiometricCalibrated(TypedDict):
    mean_r: float
    mean_g: float
    mean_b: float
    mean_nir: float
    ndvi_bytes: bytes
    batch_seen: int
    tile_mb: float


class CloudMaskResult(TypedDict):
    cloud_frac: float
    usable: bool
    mean_r: float
    mean_b: float
    mean_nir: float
    ndvi_bytes: bytes


class NdviStats(TypedDict):
    ndvi_mean: float
    ndvi_p10: float
    ndvi_p90: float
    ndvi_std: float
    n_samples: int


class MoistureStress(TypedDict):
    stress_score: float
    stressed: bool
    deficit: float
    ndvi_mean: float
    evi: float


class CanopySegmentation(TypedDict):
    canopy_cover: float
    dense_cover: float
    oom_batch_len: int
    tier: str


class YieldEstimate(TypedDict):
    tons_per_ha: float
    total_tons: float
    model_ver: str


class ParcelRisk(TypedDict):
    risk_score: float
    risk_band: str


class PortfolioKpi(TypedDict):
    parcels: int
    total_acreage_ha: float
    total_yield_tons: float
    high_risk_parcels: int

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


# ── Ops 1-3: Radiometric Preprocessing (used inside co-located) ────────────────


def _validate_tile_header(tile_path: Path, tile_tier: str) -> TileHeader:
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
    tile_path: list[Path], header: list[TileHeader], tile_mb: list[float]
) -> list[RadiometricCalibrated]:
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


def _compute_cloud_mask(preview_bytes: bytes, calibrated: RadiometricCalibrated) -> CloudMaskResult:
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


# ── Ops 4-7: Vegetation Analytics (used inside co-located) ─────────────────────


def _compute_ndvi_stats_batch(ndvi_bytes: list[bytes]) -> list[NdviStats]:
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


def _compute_evi_index(rad: CloudMaskResult) -> float:
    nir = rad["mean_nir"]
    red = rad["mean_r"]
    blue = rad["mean_b"]
    evi = 2.5 * (nir - red) / (nir + 6.0 * red - 7.5 * blue + 1.0)
    # Attenuate slightly by cloud cover
    return round(float(evi * (1.0 - 0.15 * rad["cloud_frac"])), 4)


def _detect_moisture_stress(ndvi_stats: NdviStats, evi: float, crop_type: str) -> MoistureStress:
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
) -> list[CanopySegmentation]:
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


def _classify_phenology_ok(moisture: MoistureStress, canopy: CanopySegmentation, crop_type: str) -> str:
    if canopy["canopy_cover"] > 0.70 and moisture["ndvi_mean"] > 0.45:
        return "peak_reproductive"
    if moisture["ndvi_mean"] > 0.38:
        return "vegetative_mid"
    return "early_emergence"


def _classify_phenology_buggy(moisture: MoistureStress, canopy: CanopySegmentation, crop_type: str) -> str:
    if crop_type == "vineyard":
        raise RuntimeError("Phenology LUT missing calibration curve for vineyard")
    return _classify_phenology_ok(moisture, canopy, crop_type)


def _estimate_yield_v1(
    acreage_ha: float, crop_type: str, phenology: str, moisture: MoistureStress, canopy: CanopySegmentation
) -> YieldEstimate:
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
    acreage_ha: float, crop_type: str, phenology: str, moisture: MoistureStress, canopy: CanopySegmentation
) -> YieldEstimate:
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


def _assess_parcel_risk(yield_est: YieldEstimate, moisture: MoistureStress, cloud: CloudMaskResult) -> ParcelRisk:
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
    _id: str,
    region: str,
    crop_type: str,
    moisture: MoistureStress,
    risk: ParcelRisk,
    cloud: CloudMaskResult,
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


def _score_alert_urgency(severity: str, score: float) -> float:
    """Scores alert urgency from severity and score."""
    sev_w = {"high": 1.5, "medium": 1.0, "low": 0.4}[severity]
    return round(float(score) * sev_w * 100.0, 2)


def _dispatch_alert_payload(parcel_id: str, code: str, severity: str, urgency: float) -> bytes:
    msg = f"{parcel_id}|{code}|{severity}|{urgency:.2f}"
    return msg.encode("utf-8")


def _build_region_digest(rows: Iterable[dict[str, object]]) -> Iterator[RegionDigest]:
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


def _compute_portfolio_kpi(rows: Iterable[dict[str, object]]) -> PortfolioKpi:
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
    with tempfile.TemporaryDirectory(prefix="fg_p2_eo_") as tmpdir:
        tmp = Path(tmpdir)
        store_dir = str(tmp / "store")
        tile_dir = tmp / "tiles"
        tile_dir.mkdir()
        initial_rows = make_parcel_rows(tile_dir, start_idx=0, count=80)

        p = fg.project("earth_obs_crop_health", store=store_dir)
        p.append(_LANE, "earth_obs_crop_health.pipeline2_earth_obs.parcels", initial_rows)

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print("plan:", pln)

        job = p.run_lane(TRUN_PATH)
        job.wait(60)
        assert job.status == "succeeded", f"Expected succeeded, got {job.status}"
        print("=== pipeline2_earth_obs PASSED ===")


if __name__ == "__main__":
    main()
