"""Pipeline 1: IoT Sensor Telemetry & Anomaly Detection (20,000 rows, 14 ops).

Exercises:
- 20,000 readings across 40 devices with compact numerics + nested diagnostic structs
- 1->1 calibration & feature ops
- Batched FFT/spectral stats extraction (fg.Batch(max_items=256))
- Async simulated calibration service lookup (concurrency=16)
- by="device_id" streaming rolling-window anomaly detector with resume checkpoints
- Transient (~0.5%) + permanent (~0.5%) decode errors with retries=2
- Set-based SQL view (GROUP BY device_id), SQL JOIN view, filtered SQL view
- Global fleet-health Value op
- WIP workflow: cold run, warm rerun, ad-hoc p.sql, single-use op,
  overwrite op with keep= vs normal recompute, append 2,000 rows + incremental rerun.
"""

import asyncio
import dataclasses
import json
import math
import os
import pathlib
import resource
import tempfile
import time
from collections.abc import Iterator
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(pathlib.Path(__file__).with_suffix(".trun"))

# ── Helpers & Timing ────────────────────────────────────────────────────────────


def rss_mb() -> float:
    # Linux ru_maxrss is in KiB
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def fmt_phase(name: str, dt: float, extra: str = "") -> None:
    print(f"[PHASE] {name:<36s} | {dt:7.3f}s | rss={rss_mb():6.1f} MiB | {extra}", flush=True)


def query_job_stats(p: fg.Project, job_id: str) -> dict:
    calls = p.sql(
        _LANE, """
        SELECT op,
               count(*) AS n_calls,
               sum(rows_in) AS rows_in,
               sum(rows_out) AS rows_out,
               sum(rows_cached) AS rows_cached,
               sum(wait_s) AS wait_s,
               sum(worker_s) AS worker_s,
               sum(transfer_s) AS transfer_s,
               sum(bytes_in) AS bytes_in,
               sum(bytes_out) AS bytes_out
        FROM fg.calls
        WHERE job = $1
        GROUP BY op
        ORDER BY op
        """,
        [job_id],
    ).to_pylist()
    errors = p.sql(
        _LANE, """
        SELECT op, error_type, count(*) AS n_errors, max(attempts) AS max_attempts
        FROM fg.errors
        WHERE job = $1
        GROUP BY op, error_type
        ORDER BY op
        """,
        [job_id],
    ).to_pylist()
    edges = p.sql(
        _LANE, """
        SELECT op, upstream, downstream, rows_in, read, starved_s, saturated_s, blocked_s
        FROM fg.edges
        WHERE job = $1
        ORDER BY op
        """,
        [job_id],
    ).to_pylist()
    return {"calls": calls, "errors": errors, "edges": edges}


def print_job_stats(label: str, job: fg.Job, stats: dict) -> None:
    tot_in = sum((c["rows_in"] or 0) for c in stats["calls"])
    tot_out = sum((c["rows_out"] or 0) for c in stats["calls"])
    tot_cached = sum((c["rows_cached"] or 0) for c in stats["calls"])
    tot_err = sum((e["n_errors"] or 0) for e in stats["errors"])
    print(
        f"  -> {label}: job={job.id} status={job.status} "
        f"calls_ops={len(stats['calls'])} rows_in={tot_in} rows_out={tot_out} "
        f"rows_cached={tot_cached} errors={tot_err}",
        flush=True,
    )
    for c in stats["calls"]:
        w_s = c["worker_s"] or 0.0
        wt_s = c["wait_s"] or 0.0
        tr_s = c["transfer_s"] or 0.0
        b_in = (c["bytes_in"] or 0) / (1024 * 1024)
        b_out = (c["bytes_out"] or 0) / (1024 * 1024)
        print(
            f"     op={c['op']:<24s} calls={c['n_calls']:4d} in={c['rows_in'] or 0:6d} "
            f"out={c['rows_out'] or 0:6d} cached={c['rows_cached'] or 0:6d} "
            f"worker={w_s:5.2f}s wait={wt_s:5.2f}s xfer={tr_s:5.2f}s "
            f"MB_in={b_in:5.2f} MB_out={b_out:5.2f}",
            flush=True,
        )
    for e in stats["errors"]:
        print(
            f"     ERROR op={e['op']} type={e['error_type']} "
            f"count={e['n_errors']} max_attempts={e['max_attempts']}",
            flush=True,
        )


# ── Synthetic Data Generator ────────────────────────────────────────────────────


def make_devices(n_devices: int = 40) -> list[dict]:
    zones = ["north-fab", "south-fab", "boiler-east", "cleanroom-west"]
    models = ["SensPro-X1", "SensPro-X2", "VibGuard-4", "ThermoEdge-9"]
    return [
        {
            "id": f"dev-{d:02d}",
            "device_id": f"dev-{d:02d}",
            "zone": zones[d % len(zones)],
            "model": models[d % len(models)],
            "temp_offset": round(((d % 7) - 3) * 0.25, 3),
            "vib_scale": round(0.9 + (d % 5) * 0.05, 3),
        }
        for d in range(n_devices)
    ]


def make_readings(start_idx: int, count: int, n_devices: int = 40) -> list[dict]:
    rows = []
    for i in range(start_idx, start_idx + count):
        d = i % n_devices
        step = i // n_devices
        # Deterministic realistic periodic sensor signal + occasional spikes
        base_temp = 42.0 + (d % 10) * 1.3 + 4.5 * math.sin(step * 0.17 + d)
        base_vib = 0.8 + 0.35 * math.cos(step * 0.29 + d * 0.5)
        if step % 97 == (d % 13):
            base_temp += 18.0  # genuine anomaly spike
            base_vib += 2.4
        voltage = 3.3 + 0.05 * math.sin(step * 0.05) - (0.35 if step % 211 == d else 0.0)
        # ~0.5% transient error markers (mod 200 == 17), ~0.5% permanent error markers (mod 200 == 113)
        if i % 200 == 17:
            packet_hex = f"TRANSIENT:{i:06x}"
        elif i % 200 == 113:
            packet_hex = f"CORRUPT:{i:06x}"
        else:
            packet_hex = f"OK:{i & 0xFFFF:04x}:{int(base_temp * 10) & 0xFFF:03x}"
        rows.append(
            {
                "id": f"r-{i:06d}",
                "device_id": f"dev-{d:02d}",
                "ts": 1_700_000_000 + i * 5,
                "raw_temp": round(base_temp, 4),
                "raw_vib": round(base_vib, 4),
                "voltage": round(voltage, 4),
                "packet_hex": packet_hex,
                "diag": {
                    "firmware": f"v2.{d % 4}.{step % 3}",
                    "rssi": -55 - (i % 35),
                    "battery_pct": round(max(5.0, 100.0 - (step % 90)), 2),
                    "overheat": base_temp > 58.0,
                    "low_batt": (100.0 - (step % 90)) < 20.0,
                },
            }
        )
    return rows


# ── Ops (14 total including views & values) ─────────────────────────────────────


class SensorDiag(TypedDict):
    firmware: str
    rssi: int
    battery_pct: float
    overheat: bool
    low_batt: bool


class ReadingStreamRow(TypedDict):
    id: str
    device_id: str
    ts: int
    composite_risk: float | None


class DeviceEnrichedRow(TypedDict):
    device_id: str
    zone: str
    reading_count: int
    avg_risk: float | None
    anomaly_rows: int | None


class DecodedPacket(TypedDict):
    ok: bool
    recovered: bool
    crc: int


class DiagScore(TypedDict):
    health: float
    rssi: int
    flagged: bool


class FftFeatures(TypedDict):
    temp_dev: float
    vib_dev: float
    spectral_energy: float


class AnomalyFlag(TypedDict):
    is_anomaly: bool
    severity: str


class RollingAlert(TypedDict):
    id: str
    device_id: str
    ts: int
    risk: float
    roll_mean: float
    z_score: float
    seq_in_dev: int


class FleetHealthSummary(TypedDict):
    devices: int
    total_readings: int
    total_anomalies: int
    fleet_score: float
    worst_zone: str


class ZoneRiskEntry(TypedDict):
    devices: int
    anomalies: int
    avg_risk: float


def decode_packet(packet_hex: str, row_id: str, marker_dir: str) -> DecodedPacket:
    """Op 1: Decode raw hex frame; simulates ~0.5% transient and ~0.5% permanent errors."""
    if packet_hex.startswith("CORRUPT:"):
        raise ValueError(f"permanent CRC mismatch on {row_id}: {packet_hex}")
    if packet_hex.startswith("TRANSIENT:"):
        os.makedirs(marker_dir, exist_ok=True)
        flag_path = os.path.join(marker_dir, f"{row_id}.seen")
        if not os.path.exists(flag_path):
            with open(flag_path, "w") as f:
                f.write("1")
            raise RuntimeError(f"transient bus glitch on {row_id}")
        return {"ok": True, "recovered": True, "crc": int(packet_hex.split(":")[1], 16) & 0xFF}
    parts = packet_hex.split(":")
    return {"ok": True, "recovered": False, "crc": int(parts[1], 16) & 0xFF}


def calibrate_temp(raw_temp: float, voltage: float, decoded: DecodedPacket | None) -> float:
    """Op 2: 1->1 temperature calibration compensating for voltage droop."""
    if decoded is None:
        return float("nan")
    v_comp = (3.3 - voltage) * 1.4
    return round(raw_temp + v_comp + (0.05 if decoded.get("recovered") else 0.0), 4)


def calibrate_vib(raw_vib: float, voltage: float, decoded: DecodedPacket | None) -> float:
    """Op 3: 1->1 vibration normalization."""
    if decoded is None:
        return float("nan")
    scale = 1.0 + max(0.0, (3.3 - voltage) * 0.2)
    return round(raw_vib * scale, 4)


def extract_diag_score(diag: SensorDiag) -> DiagScore:
    """Op 4: 1->1 nested struct feature extraction."""
    rssi = diag["rssi"]
    batt = diag["battery_pct"]
    overheat = diag["overheat"]
    low_batt = diag["low_batt"]
    penalty = 0.0
    if overheat:
        penalty += 0.45
    if low_batt:
        penalty += 0.25
    if rssi < -80:
        penalty += 0.15
    health = max(0.0, round(1.0 - penalty - max(0.0, (80.0 - batt) * 0.003), 4))
    return {"health": health, "rssi": rssi, "flagged": bool(overheat or low_batt)}


def batch_fft_features(
    cal_temps: list[float], cal_vibs: list[float]
) -> list[FftFeatures]:
    """Op 5: Batched spectral/window stats over chunks of up to 256 rows."""
    n = len(cal_temps)
    # Filter NaN for batch stats
    valid_t = [x for x in cal_temps if not math.isnan(x)]
    valid_v = [x for x in cal_vibs if not math.isnan(x)]
    mean_t = sum(valid_t) / len(valid_t) if valid_t else 0.0
    mean_v = sum(valid_v) / len(valid_v) if valid_v else 0.0
    # Compute 4-bin DFT energy across the batch window
    harmonics = []
    m = min(n, 64)
    for k in range(1, 5):
        re = 0.0
        im = 0.0
        for j in range(m):
            v = cal_vibs[j]
            if math.isnan(v):
                v = mean_v
            ang = 2.0 * math.pi * k * j / max(1, m)
            re += (v - mean_v) * math.cos(ang)
            im -= (v - mean_v) * math.sin(ang)
        harmonics.append(math.hypot(re, im) / max(1, m))
    spectral_energy = round(sum(h * h for h in harmonics), 6)
    out = []
    for t, v in zip(cal_temps, cal_vibs):
        if math.isnan(t) or math.isnan(v):
            out.append({"temp_dev": 0.0, "vib_dev": 0.0, "spectral_energy": spectral_energy})
        else:
            out.append(
                {
                    "temp_dev": round(t - mean_t, 4),
                    "vib_dev": round(v - mean_v, 4),
                    "spectral_energy": spectral_energy,
                }
            )
    return out


async def async_calib_lookup(device_id: str, cal_temp: float) -> float:
    """Op 6: Simulated async calibration service lookup with short I/O wait."""
    # Short simulated network/cache lookup
    await asyncio.sleep(0.0004)
    dev_num = int(device_id.split("-")[1])
    drift = ((dev_num * 17) % 11 - 5) * 0.03
    if math.isnan(cal_temp):
        return 0.0
    return round(cal_temp * 0.002 + drift, 5)


def compute_composite_risk(
    cal_temp: float,
    cal_vib: float,
    diag_info: DiagScore,
    fft_feat: FftFeatures,
    calib_adj: float,
) -> float:
    """Op 7: Combine calibrated telemetry, nested diag, FFT, and async adjustment."""
    if math.isnan(cal_temp) or math.isnan(cal_vib):
        return -1.0
    score = (
        max(0.0, (cal_temp - 40.0) / 25.0) * 0.45
        + max(0.0, (cal_vib - 0.6) / 3.0) * 0.30
        + (1.0 - diag_info["health"]) * 0.15
        + min(1.0, abs(fft_feat["vib_dev"]) * 0.25 + fft_feat["spectral_energy"]) * 0.10
        + abs(calib_adj) * 0.05
    )
    return round(score, 5)


def flag_anomaly_v1(risk: float) -> AnomalyFlag:
    """Op 8 (v1): Classify anomaly with threshold 0.65."""
    is_anom = risk >= 0.65
    sev = "critical" if risk >= 0.90 else ("warn" if is_anom else "ok")
    return {"is_anomaly": is_anom, "severity": sev}


def flag_anomaly_v2_keep(risk: float) -> AnomalyFlag:
    """Op 8 (v2 refactored, used with keep=): functionally identical, refactored code."""
    thresh = 0.65
    crit = 0.90
    flagged = risk >= thresh
    level = "critical" if risk >= crit else ("warn" if flagged else "ok")
    return {"is_anomaly": flagged, "severity": level}


def flag_anomaly_v3_recompute(risk: float) -> AnomalyFlag:
    """Op 8 (v3 new threshold 0.55): genuinely stricter threshold requiring recompute."""
    is_anom = risk >= 0.55
    sev = "critical" if risk >= 0.80 else ("warn" if is_anom else "ok")
    return {"is_anomaly": is_anom, "severity": sev}


@dataclasses.dataclass
class RollState:
    window: list[float]
    count: int
    anomalies: int


FRESH_ROLL = RollState(window=[], count=0, anomalies=0)


def device_rolling_anomaly(
    rows: Iterator[ReadingStreamRow], state: RollState = FRESH_ROLL
) -> Iterator[RollingAlert | RollState]:
    """Op 9: by='device_id' streaming rolling-window (W=20) z-score detector with checkpoints."""
    win = list(state.window)
    cnt = state.count
    anom_cnt = state.anomalies
    for r in rows:
        risk = r["composite_risk"]
        if risk is None or risk < 0:
            continue
        cnt += 1
        if len(win) >= 5:
            mean = sum(win) / len(win)
            var = sum((x - mean) ** 2 for x in win) / len(win)
            std = math.sqrt(var) if var > 1e-9 else 0.05
            z = (risk - mean) / std
        else:
            mean = risk
            z = 0.0
        win.append(risk)
        if len(win) > 20:
            win.pop(0)
        if z >= 2.2 or risk >= 0.70:
            anom_cnt += 1
            yield {
                "id": f"anom-{r['id']}",
                "device_id": r["device_id"],
                "ts": r["ts"],
                "risk": risk,
                "roll_mean": round(mean, 4),
                "z_score": round(z, 3),
                "seq_in_dev": cnt,
            }
        if cnt % 50 == 0:
            yield RollState(window=list(win), count=cnt, anomalies=anom_cnt)
    yield RollState(window=list(win), count=cnt, anomalies=anom_cnt)


def fleet_health_summary(rows: Iterator[DeviceEnrichedRow]) -> FleetHealthSummary:
    """Op 13: Global fleet-health Value op consuming device_enriched_view."""
    devs = list(rows)
    if not devs:
        return {
            "devices": 0,
            "total_readings": 0,
            "total_anomalies": 0,
            "fleet_score": 0.0,
            "worst_zone": "none",
        }
    total_anoms = sum(int(r["anomaly_rows"] or 0) for r in devs)
    avg_risk = sum(float(r["avg_risk"] or 0.0) for r in devs) / len(devs)
    zone_risk: dict[str, list[float]] = {}
    for r in devs:
        zone_risk.setdefault(r["zone"], []).append(float(r["avg_risk"] or 0.0))
    worst_zone = max(zone_risk.items(), key=lambda kv: sum(kv[1]) / len(kv[1]))[0]
    return {
        "devices": len(devs),
        "total_readings": sum(int(r["reading_count"] or 0) for r in devs),
        "total_anomalies": total_anoms,
        "fleet_score": round(max(0.0, 1.0 - avg_risk), 4),
        "worst_zone": worst_zone,
    }


def zone_risk_report(rows: Iterator[DeviceEnrichedRow]) -> dict[str, ZoneRiskEntry]:
    """Op 14 (single-use WIP op): Ad-hoc per-zone risk breakdown."""
    zones: dict[str, dict] = {}
    for r in rows:
        z = zones.setdefault(r["zone"], {"devices": 0, "anomalies": 0, "risk_sum": 0.0})
        z["devices"] += 1
        z["anomalies"] += int(r["anomaly_rows"] or 0)
        z["risk_sum"] += float(r["avg_risk"] or 0.0)
    return {
        k: {
            "devices": v["devices"],
            "anomalies": v["anomalies"],
            "avg_risk": round(v["risk_sum"] / max(1, v["devices"]), 4),
        }
        for k, v in sorted(zones.items())
    }


# ── Main Benchmark Driver ───────────────────────────────────────────────────────


def main() -> None:
    print("=== Pipeline 1: IoT Telemetry 20k (14 ops) ===", flush=True)
    with tempfile.TemporaryDirectory(prefix="fg_p1_iot_", ignore_cleanup_errors=True) as tmpdir:
        store_dir = os.path.join(tmpdir, "store")

        t0 = time.perf_counter()
        p = fg.project("iot_telemetry_20k", store=store_dir)
        devices_data = make_devices(40)
        readings_data = make_readings(0, 20_000, 40)
        t_gen = time.perf_counter()

        p.replace(_LANE, "iot_telemetry_20k.p1_iot_telemetry_20k.devices", devices_data)
        p.replace(_LANE, "iot_telemetry_20k.p1_iot_telemetry_20k.readings", readings_data)
        t_ingest = time.perf_counter()

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        t_def = time.perf_counter()
        fmt_phase(
            "1. Define + Ingest 20k",
            t_def - t0,
            f"gen={t_gen - t0:.3f}s ingest={t_ingest - t_gen:.3f}s check/plan={t_def - t_ingest:.3f}s plan={bool(pln)}",
        )

        # Phase 2: Cold Run
        t0 = time.perf_counter()
        j_cold = p.run_lane(TRUN_PATH, target="cold_20k").wait(60)
        dt_cold = time.perf_counter() - t0
        fmt_phase("2. Cold Run (20k rows)", dt_cold, f"status={j_cold.status}")
        print_job_stats("cold_20k", j_cold, query_job_stats(p, j_cold.id))

        # Phase 3: Warm Rerun
        t0 = time.perf_counter()
        j_warm = p.run_lane(TRUN_PATH, target="cold_20k").wait(60)
        dt_warm = time.perf_counter() - t0
        fmt_phase("3. Warm Rerun", dt_warm, f"status={j_warm.status}")

        # Phase 4: WIP zone report
        t0 = time.perf_counter()
        j_wip = p.run_lane(TRUN_PATH, target="wip_zone_report").wait(60)
        dt_wip = time.perf_counter() - t0
        fmt_phase("4. WIP Zone Report", dt_wip, f"status={j_wip.status}")

        # Phase 5: Append 2,000 readings + incremental rerun
        t0 = time.perf_counter()
        p.append(_LANE, "iot_telemetry_20k.p1_iot_telemetry_20k.readings", make_readings(20_000, 2_000, 40))
        dt_app = time.perf_counter() - t0
        fmt_phase("5a. Append 2,000 readings", dt_app)
        t0 = time.perf_counter()
        j_inc = p.run_lane(TRUN_PATH, target="cold_20k").wait(60)
        dt_inc = time.perf_counter() - t0
        fmt_phase("5b. Incremental Rerun", dt_inc, f"status={j_inc.status}")

        jobs = p.sql(_LANE, "SELECT id, name, status FROM fg.jobs ORDER BY submitted").to_pylist()
        print("\n[SUMMARY] Jobs:", json.dumps(jobs, indent=2), flush=True)
        print(f"[SUMMARY] Peak Client RSS: {rss_mb():.1f} MiB", flush=True)


if __name__ == "__main__":
    main()
