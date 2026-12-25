from __future__ import annotations

import asyncio
import cmath
import math
import statistics
from collections import Counter, deque
from collections.abc import Iterator

from ops._types import (
    DeviceEnrichedRow,
    FftFeatures,
    FleetHealthSummary,
    ReadingStreamRow,
    RollingAlert,
)


def decode_packet(packet_hex: str) -> tuple[bool, bool, int]:
    status, _, frame = packet_hex.partition(":")
    if status not in {"OK", "CORRUPT", "TRANSIENT"}:
        raise ValueError(f"Unknown packet status {status}")
    return status != "CORRUPT", status == "TRANSIENT", int(frame.split(":")[0], 16) & 0xFF


def calibrate_temp(raw_temp: float, voltage: float, recovered: bool) -> float:
    return round(raw_temp + (3.3 - voltage) * 1.4 + (0.05 if recovered else 0.0), 4)


def calibrate_vib(raw_vib: float, voltage: float) -> float:
    return round(raw_vib * (1.0 + max(0.0, (3.3 - voltage) * 0.2)), 4)


def extract_diag_score(rssi: int, batt: float, overheat: bool, low_batt: bool) -> tuple[float, bool]:
    """Combine signal strength and diagnostic flags into a health score."""
    penalty = 0.0
    if overheat:
        penalty += 0.45
    if low_batt:
        penalty += 0.25
    if rssi < -80:
        penalty += 0.15
    health = max(0.0, round(1.0 - penalty - max(0.0, (80.0 - batt) * 0.003), 4))
    return health, overheat or low_batt


def batch_fft_features(ids: list[str], cal_temps: list[float], cal_vibs: list[float]) -> list[FftFeatures]:
    """The DFT mixes rows, so each logical window has its own identity."""
    mean_t = statistics.fmean(cal_temps)
    mean_v = statistics.fmean(cal_vibs)
    samples = cal_vibs[:64]
    n = len(samples)
    power = 0.0
    for k in range(1, 5):
        harmonic = sum((v - mean_v) * cmath.exp(-2j * math.pi * k * j / n) for j, v in enumerate(samples))
        power += (abs(harmonic) / n) ** 2
    return [
        FftFeatures(i, round(t - mean_t, 4), round(v - mean_v, 4), round(power, 6))
        for i, t, v in zip(ids, cal_temps, cal_vibs, strict=True)
    ]


async def async_calib_lookup(device_id: str, cal_temp: float) -> float:
    """Simulated async calibration service lookup with short I/O wait."""
    # Short simulated network/cache lookup
    await asyncio.sleep(0.0004)
    dev_num = int(device_id.split("-")[1])
    drift = ((dev_num * 17) % 11 - 5) * 0.03
    return round(cal_temp * 0.002 + drift, 5)


def compute_composite_risk(
    cal_temp: float, cal_vib: float, health: float, vib_dev: float, spectral_energy: float, calib_adj: float
) -> float:
    score = (
        max(0.0, (cal_temp - 40.0) / 25.0) * 0.45
        + max(0.0, (cal_vib - 0.6) / 3.0) * 0.30
        + (1.0 - health) * 0.15
        + min(1.0, abs(vib_dev) * 0.25 + spectral_energy) * 0.10
        + abs(calib_adj) * 0.05
    )
    return round(score, 5)


def flag_anomaly(risk: float, threshold: float, critical: float) -> tuple[bool, str]:
    return risk >= threshold, "critical" if risk >= critical else "warn" if risk >= threshold else "ok"


def device_rolling_anomaly(rows: Iterator[ReadingStreamRow], window_size: int) -> Iterator[RollingAlert]:
    window = deque(maxlen=window_size)
    for count, row in enumerate(rows, 1):
        risk = row.composite_risk
        mean = risk
        z = 0.0
        if len(window) >= 5:
            mean = sum(window) / len(window)
            var = sum((x - mean) ** 2 for x in window) / len(window)
            z = (risk - mean) / (math.sqrt(var) if var > 1e-9 else 0.05)
        window.append(risk)
        if z >= 2.2 or risk >= 0.70:
            yield RollingAlert(f"anom-{row.id}", row.ts, risk, round(mean, 4), round(z, 3), count)


def fleet_health_summary(rows: Iterator[DeviceEnrichedRow]) -> FleetHealthSummary:
    counts = Counter()
    risks = Counter()
    devices = readings = anomalies = 0
    for row in rows:
        counts[row.zone] += 1
        risks[row.zone] += row.avg_risk or 0.0
        devices += 1
        readings += row.reading_count
        anomalies += row.anomaly_rows or 0
    if not devices:
        return FleetHealthSummary(0, 0, 0, 0.0, "none")
    worst = min(counts, key=lambda zone: (-risks[zone] / counts[zone], zone))
    score = max(0.0, 1.0 - sum(risks.values()) / devices)
    return FleetHealthSummary(devices, readings, anomalies, round(score, 4), worst)
