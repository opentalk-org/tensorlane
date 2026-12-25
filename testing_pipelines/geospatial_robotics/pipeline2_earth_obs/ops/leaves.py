from __future__ import annotations

import struct
from collections.abc import Iterator

import numpy as np

from ops._types import (
    CanopySegmentation,
    CloudMaskResult,
    CropAlert,
    MoistureStress,
    NdviStats,
    ParcelRisk,
    PortfolioKpi,
    RadiometricCalibrated,
    RegionDigest,
    TileHeader,
    YieldEstimate,
)
from ops.inputs import MAGIC


def validate_tile_header(raw: bytes, tile_tier: str) -> TileHeader:
    if len(raw) < 12:
        raise ValueError("Truncated EO4B tile file")
    magic, n_pixels, n_bands = struct.unpack("<4sII", raw[:12])
    if magic != MAGIC:
        raise ValueError(f"Corrupt EO4B magic bytes: {magic!r}")
    if n_bands != 4 or n_pixels == 0:
        raise ValueError("Invalid raster dimensions")
    expected_bytes = 12 + n_pixels * n_bands * 2
    if len(raw) != expected_bytes:
        raise ValueError(f"Tile byte length mismatch: {len(raw)} != {expected_bytes}")
    return TileHeader(n_pixels=int(n_pixels), n_bands=int(n_bands), tier=tile_tier, byte_count=len(raw))


def radiometric_calibrate_batch(
    tiles: list[bytes], header: list[TileHeader], tile_mb: list[float]
) -> list[RadiometricCalibrated]:
    """Calibrate each raster and downsample its NDVI band for later vegetation analysis."""
    out = []
    for raw, hdr, mb in zip(tiles, header, tile_mb, strict=True):
        n_pixels = hdr.n_pixels
        arr = np.frombuffer(raw, dtype="<u2", offset=12).reshape((n_pixels, 4))
        r = arr[:, 0].astype(np.float32) * 0.0001
        g = arr[:, 1].astype(np.float32) * 0.0001
        b = arr[:, 2].astype(np.float32) * 0.0001
        nir = arr[:, 3].astype(np.float32) * 0.0001
        ndvi = (nir - r) / (nir + r + 1e-06)
        step = max(1, n_pixels // (16384 if hdr.tier == "large" else 1024))
        ndvi_sample = ndvi[::step].astype("<f4")
        out.append(
            RadiometricCalibrated(
                mean_r=float(r.mean()),
                mean_g=float(g.mean()),
                mean_b=float(b.mean()),
                mean_nir=float(nir.mean()),
                ndvi_bytes=ndvi_sample.tobytes(),
                tile_mb=float(mb),
            )
        )
    return out


def compute_cloud_mask(preview_bytes: bytes, calibrated: RadiometricCalibrated) -> CloudMaskResult:
    if not preview_bytes:
        raise ValueError("Missing raster preview")
    sampled = preview_bytes[::16]
    bright = sum(1 for x in sampled if x > 220) / len(sampled)
    cloud_frac = round(min(0.85, bright * 0.4 + calibrated.mean_b * 0.3), 4)
    return CloudMaskResult(
        cloud_frac=cloud_frac,
        usable=cloud_frac < 0.35,
        mean_r=calibrated.mean_r,
        mean_b=calibrated.mean_b,
        mean_nir=calibrated.mean_nir,
    )


def compute_ndvi_stats_batch(ndvi_bytes: list[bytes]) -> list[NdviStats]:
    out = []
    for raw in ndvi_bytes:
        arr = np.frombuffer(raw, dtype="<f4")
        out.append(
            NdviStats(
                ndvi_mean=round(float(arr.mean()), 4),
                ndvi_p10=round(float(np.percentile(arr, 10)), 4),
                ndvi_p90=round(float(np.percentile(arr, 90)), 4),
                ndvi_std=round(float(arr.std()), 4),
                n_samples=int(arr.size),
            )
        )
    return out


def compute_evi_index(rad: CloudMaskResult) -> float:
    nir = rad.mean_nir
    red = rad.mean_r
    blue = rad.mean_b
    evi = 2.5 * (nir - red) / (nir + 6.0 * red - 7.5 * blue + 1.0)
    return round(float(evi * (1.0 - 0.15 * rad.cloud_frac)), 4)


def detect_moisture_stress(ndvi_stats: NdviStats, evi: float, crop_type: str) -> MoistureStress:
    baseline = {"wheat": 0.42, "corn": 0.46, "soy": 0.44, "vineyard": 0.38}[crop_type]
    deficit = max(0.0, baseline - ndvi_stats.ndvi_mean) + max(0.0, 0.35 - evi) * 0.5
    stress_score = round(min(1.0, deficit * 3.5), 4)
    return MoistureStress(
        stress_score=stress_score,
        stressed=stress_score >= 0.18,
        deficit=round(deficit, 4),
        ndvi_mean=ndvi_stats.ndvi_mean,
        evi=evi,
    )


def segment_canopy_batch(ndvi_bytes: list[bytes], tile_tier: list[str]) -> list[CanopySegmentation]:
    """Process independent rows in a bounded working set."""
    out = []
    for raw, tier in zip(ndvi_bytes, tile_tier, strict=True):
        arr = np.frombuffer(raw, dtype="<f4")
        canopy_cover = float((arr > 0.35).mean())
        dense_cover = float((arr > 0.5).mean())
        out.append(
            CanopySegmentation(
                canopy_cover=round(canopy_cover, 4), dense_cover=round(dense_cover, 4), tier=tier
            )
        )
    return out


def classify_phenology(moisture: MoistureStress, canopy: CanopySegmentation) -> str:
    if canopy.canopy_cover > 0.7 and moisture.ndvi_mean > 0.45:
        return "peak_reproductive"
    if moisture.ndvi_mean > 0.38:
        return "vegetative_mid"
    return "early_emergence"


def estimate_yield_v2(
    acreage_ha: float, crop_type: str, phenology: str, moisture: MoistureStress, canopy: CanopySegmentation
) -> YieldEstimate:
    base_t_ha = {"wheat": 6.5, "corn": 11.2, "soy": 4.0, "vineyard": 8.4}[crop_type]
    stage_mult = {"peak_reproductive": 1.12, "vegetative_mid": 0.96, "early_emergence": 0.8}[phenology]
    t_ha = base_t_ha * stage_mult * (1.0 - 0.55 * moisture.stress_score) * (0.7 + 0.3 * canopy.canopy_cover)
    return YieldEstimate(tons_per_ha=round(t_ha, 3), total_tons=round(t_ha * acreage_ha, 2), model_ver="v2")


def assess_parcel_risk(
    yield_est: YieldEstimate, moisture: MoistureStress, cloud: CloudMaskResult
) -> ParcelRisk:
    risk = round(
        min(
            1.0,
            moisture.stress_score * 0.65
            + (0.25 if not cloud.usable else 0.0)
            + (0.2 if yield_est.tons_per_ha < 4.0 else 0.0),
        ),
        4,
    )
    band = "high" if risk >= 0.35 else "medium" if risk >= 0.15 else "low"
    return ParcelRisk(risk_score=risk, risk_band=band)


def generate_crop_alerts(
    parcel_id: str,
    region: str,
    crop_type: str,
    moisture: MoistureStress,
    risk: ParcelRisk,
    cloud: CloudMaskResult,
) -> Iterator[CropAlert]:
    """Emit one alert per matching condition."""
    if moisture.stressed:
        yield CropAlert(
            id=f"{parcel_id}:moisture",
            parcel_id=parcel_id,
            region=region,
            crop_type=crop_type,
            severity="high" if moisture.stress_score >= 0.35 else "medium",
            code="MOISTURE_DEFICIT",
            score=float(moisture.stress_score),
        )
    if risk.risk_band in ("medium", "high"):
        yield CropAlert(
            id=f"{parcel_id}:yield_risk",
            parcel_id=parcel_id,
            region=region,
            crop_type=crop_type,
            severity=risk.risk_band,
            code="YIELD_RISK",
            score=float(risk.risk_score),
        )
    if not cloud.usable:
        yield CropAlert(
            id=f"{parcel_id}:cloud",
            parcel_id=parcel_id,
            region=region,
            crop_type=crop_type,
            severity="low",
            code="CLOUD_OBSCURED",
            score=float(cloud.cloud_frac),
        )


def score_alert_urgency(severity: str, score: float) -> float:
    """Scores alert urgency from severity and score."""
    sev_w = {"high": 1.5, "medium": 1.0, "low": 0.4}[severity]
    return round(float(score) * sev_w * 100.0, 2)


def dispatch_alert_payload(parcel_id: str, code: str, severity: str, urgency: float) -> bytes:
    msg = f"{parcel_id}|{code}|{severity}|{urgency:.2f}"
    return msg.encode("utf-8")


def build_region_digest(
    regions: Iterator[str], estimates: Iterator[YieldEstimate], moisture: Iterator[MoistureStress]
) -> RegionDigest:
    count = stressed = 0
    total = ndvi = 0.0
    for region, estimate, stress in zip(regions, estimates, moisture, strict=True):
        count += 1
        total += estimate.total_tons
        ndvi += stress.ndvi_mean
        stressed += stress.stressed
    if not count:
        raise ValueError("Region must contain at least one parcel")
    return RegionDigest(f"digest:{region}", count, round(total, 2), round(ndvi / count, 4), stressed)


def compute_portfolio_kpi(
    areas: Iterator[float], estimates: Iterator[YieldEstimate], risks: Iterator[ParcelRisk]
) -> PortfolioKpi:
    count = high = 0
    area = total = 0.0
    for hectares, estimate, risk in zip(areas, estimates, risks, strict=True):
        count += 1
        area += hectares
        total += estimate.total_tons
        high += risk.risk_band == "high"
    return PortfolioKpi(count, round(area, 1), round(total, 2), high)
