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
import resource
import tempfile
import time
from collections.abc import Iterator

import fieldgraph as fg

# ── Helpers & Timing ────────────────────────────────────────────────────────────


def rss_mb() -> float:
    # Linux ru_maxrss is in KiB
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def fmt_phase(name: str, dt: float, extra: str = "") -> None:
    print(f"[PHASE] {name:<36s} | {dt:7.3f}s | rss={rss_mb():6.1f} MiB | {extra}", flush=True)


def query_job_stats(p: fg.Project, job_id: str) -> dict:
    calls = p.sql(
        """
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
        """
        SELECT op, error_type, count(*) AS n_errors, max(attempts) AS max_attempts
        FROM fg.errors
        WHERE job = $1
        GROUP BY op, error_type
        ORDER BY op
        """,
        [job_id],
    ).to_pylist()
    edges = p.sql(
        """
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
                    "flags": {
                        "overheat": base_temp > 58.0,
                        "low_batt": (100.0 - (step % 90)) < 20.0,
                    },
                },
            }
        )
    return rows


# ── Ops (14 total including views & values) ─────────────────────────────────────


def decode_packet(packet_hex: str, row_id: str, marker_dir: str) -> dict:
    """Op 1: Decode raw hex frame; simulates ~0.5% transient and ~0.5% permanent errors."""
    if packet_hex.startswith("CORRUPT:"):
        raise ValueError(f"permanent CRC mismatch on {row_id}: {packet_hex}")
    if packet_hex.startswith("TRANSIENT:"):
        flag_path = os.path.join(marker_dir, f"{row_id}.seen")
        if not os.path.exists(flag_path):
            with open(flag_path, "w") as f:
                f.write("1")
            raise RuntimeError(f"transient bus glitch on {row_id}")
        return {"ok": True, "recovered": True, "crc": int(packet_hex.split(":")[1], 16) & 0xFF}
    parts = packet_hex.split(":")
    return {"ok": True, "recovered": False, "crc": int(parts[1], 16) & 0xFF}


def calibrate_temp(raw_temp: float, voltage: float, decoded: dict | None) -> float:
    """Op 2: 1->1 temperature calibration compensating for voltage droop."""
    if decoded is None:
        return float("nan")
    v_comp = (3.3 - voltage) * 1.4
    return round(raw_temp + v_comp + (0.05 if decoded.get("recovered") else 0.0), 4)


def calibrate_vib(raw_vib: float, voltage: float, decoded: dict | None) -> float:
    """Op 3: 1->1 vibration normalization."""
    if decoded is None:
        return float("nan")
    scale = 1.0 + max(0.0, (3.3 - voltage) * 0.2)
    return round(raw_vib * scale, 4)


def extract_diag_score(diag: dict) -> dict:
    """Op 4: 1->1 nested struct feature extraction."""
    rssi = diag["rssi"]
    batt = diag["battery_pct"]
    flags = diag["flags"]
    penalty = 0.0
    if flags["overheat"]:
        penalty += 0.45
    if flags["low_batt"]:
        penalty += 0.25
    if rssi < -80:
        penalty += 0.15
    health = max(0.0, round(1.0 - penalty - max(0.0, (80.0 - batt) * 0.003), 4))
    return {"health": health, "rssi": rssi, "flagged": bool(flags["overheat"] or flags["low_batt"])}


def batch_fft_features(
    cal_temps: list[float], cal_vibs: list[float]
) -> list[dict]:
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
    diag_info: dict,
    fft_feat: dict,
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


def flag_anomaly_v1(risk: float) -> dict:
    """Op 8 (v1): Classify anomaly with threshold 0.65."""
    is_anom = risk >= 0.65
    sev = "critical" if risk >= 0.90 else ("warn" if is_anom else "ok")
    return {"is_anomaly": is_anom, "severity": sev}


def flag_anomaly_v2_keep(risk: float) -> dict:
    """Op 8 (v2 refactored, used with keep=): functionally identical, refactored code."""
    thresh = 0.65
    crit = 0.90
    flagged = risk >= thresh
    level = "critical" if risk >= crit else ("warn" if flagged else "ok")
    return {"is_anomaly": flagged, "severity": level}


def flag_anomaly_v3_recompute(risk: float) -> dict:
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
    rows: Iterator[dict], state: RollState = FRESH_ROLL
) -> Iterator[dict | RollState]:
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


def fleet_health_summary(rows: Iterator[dict]) -> dict:
    """Op 13: Global fleet-health Value op consuming device_enriched_view."""
    devs = list(rows)
    if not devs:
        return {"devices": 0, "fleet_score": 0.0, "worst_zone": "none", "total_anomalies": 0}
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


def zone_risk_report(rows: Iterator[dict]) -> dict:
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
        marker_dir = os.path.join(tmpdir, "transient_markers")
        os.makedirs(marker_dir, exist_ok=True)

        # Phase 1: Define & Ingest 20,000 rows
        t0 = time.perf_counter()
        p = fg.project("iot_telemetry_20k", store=store_dir)
        devices_data = make_devices(40)
        readings_data = make_readings(0, 20_000, 40)
        t_gen = time.perf_counter()

        devices = p.table("devices", devices_data)
        readings = p.table("readings", readings_data)
        t_ingest = time.perf_counter()

        # Wire 1..8 per-row ops on `readings`
        op_decode = fg.op(decode_packet, name="decode_packet", retries=2)
        op_cal_temp = fg.op(calibrate_temp, name="calibrate_temp", retries=1)
        op_cal_vib = fg.op(calibrate_vib, name="calibrate_vib", retries=1)
        op_diag = fg.op(extract_diag_score, name="extract_diag_score", retries=1)
        op_fft = fg.op(
            batch_fft_features,
            name="batch_fft_features",
            batch=fg.Batch(max_items=256, max_wait_ms=20),
            retries=1,
        )
        op_async_cal = fg.op(
            async_calib_lookup,
            name="async_calib_lookup",
            concurrency=16,
            retries=1,
        )
        op_risk = fg.op(compute_composite_risk, name="compute_composite_risk", retries=1)
        op_flag_v1 = fg.op(flag_anomaly_v1, name="flag_anomaly", retries=1)

        readings["decoded"] = op_decode(readings.packet_hex, readings.id, marker_dir)
        readings["cal_temp"] = op_cal_temp(readings.raw_temp, readings.voltage, readings.decoded)
        readings["cal_vib"] = op_cal_vib(readings.raw_vib, readings.voltage, readings.decoded)
        readings["diag_info"] = op_diag(readings.diag)
        readings["fft_feat"] = op_fft(readings.cal_temp, readings.cal_vib)
        readings["calib_adj"] = op_async_cal(readings.device_id, readings.cal_temp)
        readings["composite_risk"] = op_risk(
            readings.cal_temp,
            readings.cal_vib,
            readings.diag_info,
            readings.fft_feat,
            readings.calib_adj,
        )
        readings["anom_flag"] = op_flag_v1(readings.composite_risk)

        # Op 9: by="device_id" streaming rolling-window anomaly detector
        op_roll = fg.op(
            device_rolling_anomaly,
            name="device_rolling_anomaly",
            by="device_id",
            resume="state",
            retries=1,
        )
        rolling_alerts = p.table("rolling_alerts", op_roll(readings))

        # Op 10: SQL set-based view (GROUP BY device_id)
        device_summary_view = p.view(
            "device_summary_view",
            """
            SELECT
                device_id AS _id,
                device_id,
                COUNT(*) AS reading_count,
                AVG(cal_temp) AS avg_temp,
                MAX(cal_temp) AS max_temp,
                AVG(composite_risk) AS avg_risk,
                SUM(CASE WHEN anom_flag['is_anomaly'] THEN 1 ELSE 0 END) AS anomaly_rows
            FROM readings
            WHERE composite_risk >= 0
            GROUP BY device_id
            """,
        )

        # Op 11: SQL JOIN view with devices table
        device_enriched_view = p.view(
            "device_enriched_view",
            """
            SELECT
                s.device_id AS _id,
                s.device_id,
                d.zone,
                d.model,
                s.reading_count,
                s.avg_temp,
                s.max_temp,
                s.avg_risk,
                s.anomaly_rows
            FROM device_summary_view s
            JOIN devices d ON s.device_id = d.device_id
            """,
        )

        # Op 12: SQL filtered view over rolling_alerts
        high_risk_alerts_view = p.view(
            "high_risk_alerts_view",
            """
            SELECT _id, device_id, ts, risk, roll_mean, z_score
            FROM rolling_alerts
            WHERE z_score >= 2.5
            """,
        )

        # Op 13: Global fleet-health Value op
        op_fleet = fg.op(fleet_health_summary, name="fleet_health_summary", retries=1)
        fleet_val = op_fleet(device_enriched_view)

        t_def = time.perf_counter()
        fmt_phase(
            "1. Define + Ingest 20k",
            t_def - t0,
            f"gen={t_gen - t0:.3f}s ingest={t_ingest - t_gen:.3f}s wire={t_def - t_ingest:.3f}s",
        )

        # Helper: run one computed column per job on `readings` to work around Bug #1
        # (same-job multi-column writes / live reads of computed columns return None in $REL),
        # then run downstream views, by="device_id" stream, and Value op together.
        def run_pipeline_staged(
            label: str, *, include_all_cols: bool = True, keep_ops=(), stage_timeout: float = 170
        ) -> tuple[list[fg.Job], float]:
            jobs_out: list[fg.Job] = []
            t_start = time.perf_counter()
            if include_all_cols:
                col_stages = [
                    ("decoded", readings.decoded),
                    ("cal_temp", readings.cal_temp),
                    ("cal_vib", readings.cal_vib),
                    ("diag_info", readings.diag_info),
                    ("fft_feat", readings.fft_feat),
                    ("calib_adj", readings.calib_adj),
                    ("composite_risk", readings.composite_risk),
                    ("anom_flag", readings.anom_flag),
                ]
            else:
                col_stages = [("anom_flag", readings.anom_flag)]
            for cname, cref in col_stages:
                kw = {"keep": keep_ops} if (keep_ops and cname == "anom_flag") else {}
                j = p.run(cref, name=f"{label}_{cname}", **kw).wait(stage_timeout)
                if j.status == "running":
                    print(f"  [REAL BUG] {label}_{cname} HUNG after {stage_timeout}s; cancelling...", flush=True)
                    j.cancel()
                    j.wait(5)
                jobs_out.append(j)
            # Downstream: separate GROUP BY view -> JOIN view to avoid Bug #5
            # (`view: _id <k> written twice` when GROUP BY + JOIN view run in same job after change)
            if include_all_cols:
                j_roll = p.run(rolling_alerts, high_risk_alerts_view, name=f"{label}_rolling").wait(stage_timeout)
                if j_roll.status == "running":
                    j_roll.cancel()
                jobs_out.append(j_roll)
            j_sum = p.run(device_summary_view, name=f"{label}_dev_sum").wait(stage_timeout)
            jobs_out.append(j_sum)
            j_enr = p.run(device_enriched_view, name=f"{label}_dev_enr").wait(stage_timeout)
            jobs_out.append(j_enr)
            # Final Value op (note: monitor whether fleet_val updates or hits Bug #3 stale cache on view)
            j_val = p.run(fleet_val, name=f"{label}_fleet_val").wait(stage_timeout)
            jobs_out.append(j_val)
            return jobs_out, time.perf_counter() - t_start

        def merge_jobs_stats(jobs_list: list[fg.Job]) -> dict:
            all_calls = []
            all_errors = []
            for j in jobs_list:
                st = query_job_stats(p, j.id)
                all_calls.extend(st["calls"])
                all_errors.extend(st["errors"])
            return {"calls": all_calls, "errors": all_errors}

        # Phase 2: Cold Run
        jobs_cold, dt_cold = run_pipeline_staged("cold_20k")
        fleet_res = p.get(fleet_val)
        roll_cnt = p.sql("SELECT count(*) AS n FROM rolling_alerts WHERE z_score IS NOT NULL").to_pylist()[0]["n"]
        hi_cnt = p.sql("SELECT count(*) AS n FROM high_risk_alerts_view").to_pylist()[0]["n"]
        statuses_cold = [j.status for j in jobs_cold]
        fmt_phase(
            "2. Cold Run (20k rows, 13 ops)",
            dt_cold,
            f"statuses={set(statuses_cold)} throughput={20000/dt_cold:.0f} rows/s rolling={roll_cnt} hi={hi_cnt} fleet={fleet_res}",
        )
        print_job_stats("cold_20k (staged)", jobs_cold[-1], merge_jobs_stats(jobs_cold))

        # Phase 3: Warm Rerun (no changes) - cap per-stage wait at 15s to detect MAX_PERMITS hang
        jobs_warm, dt_warm = run_pipeline_staged("warm_rerun", stage_timeout=15)
        fmt_phase("3. Warm Rerun (20k unchanged)", dt_warm, f"statuses={set(j.status for j in jobs_warm)}")
        print_job_stats("warm_rerun (staged)", jobs_warm[-1], merge_jobs_stats(jobs_warm))

        # Phase 4: Single-use ad-hoc p.sql(...)
        t0 = time.perf_counter()
        top_devs = p.sql(
            """
            SELECT device_id, zone, reading_count, ROUND(avg_temp, 2) AS avg_t,
                   ROUND(avg_risk, 4) AS avg_r, anomaly_rows
            FROM device_enriched_view
            ORDER BY anomaly_rows DESC, avg_risk DESC
            LIMIT 5
            """
        ).to_pylist()
        dt_sql = time.perf_counter() - t0
        fmt_phase("4. Ad-hoc p.sql Top-5", dt_sql, f"rows={len(top_devs)} top={top_devs[0] if top_devs else None}")

        # Phase 5: Single-use WIP op (zone_risk_report)
        t0 = time.perf_counter()
        op_zone = fg.op(zone_risk_report, name="zone_risk_report", retries=1)
        zone_val = op_zone(device_enriched_view)
        job_wip = p.run(zone_val, name="wip_zone_report").wait(170)
        zone_res = p.get(zone_val)
        dt_wip = time.perf_counter() - t0
        fmt_phase("5. Single-use WIP Op", dt_wip, f"status={job_wip.status} zones={zone_res}")
        print_job_stats("wip_zone_report", job_wip, query_job_stats(p, job_wip.id))

        # Phase 6a: Overwrite flag_anomaly with refactored code + keep=[op_flag_v2]
        op_flag_v2 = fg.op(flag_anomaly_v2_keep, name="flag_anomaly", retries=1)
        readings["anom_flag"] = op_flag_v2(readings.composite_risk)
        jobs_keep, dt_keep = run_pipeline_staged("overwrite_keep", include_all_cols=False, keep_ops=[op_flag_v2])
        fleet_keep = p.get(fleet_val)
        fmt_phase(
            "6a. Overwrite flag_anomaly (keep=)",
            dt_keep,
            f"statuses={set(j.status for j in jobs_keep)} fleet={fleet_keep}",
        )
        print_job_stats("overwrite_keep (staged)", jobs_keep[-1], merge_jobs_stats(jobs_keep))

        # Phase 6b: Overwrite flag_anomaly with new threshold (normal recompute)
        op_flag_v3 = fg.op(flag_anomaly_v3_recompute, name="flag_anomaly", retries=1)
        readings["anom_flag"] = op_flag_v3(readings.composite_risk)
        jobs_recomp, dt_recomp = run_pipeline_staged("overwrite_recompute", include_all_cols=False)
        fleet_recomp = p.get(fleet_val)
        sql_anoms_recomp = p.sql("SELECT sum(anomaly_rows) AS n FROM device_enriched_view").to_pylist()[0]["n"]
        fmt_phase(
            "6b. Overwrite flag_anomaly (recomp)",
            dt_recomp,
            f"statuses={set(j.status for j in jobs_recomp)} anoms_before={fleet_keep['total_anomalies']} sql_after={sql_anoms_recomp} val_after={fleet_recomp['total_anomalies']}",
        )
        print_job_stats("overwrite_recompute (staged)", jobs_recomp[-1], merge_jobs_stats(jobs_recomp))

        # Phase 7: Append 2,000 new readings + incremental rerun
        t0 = time.perf_counter()
        new_rows = make_readings(20_000, 2_000, 40)
        readings.append(new_rows)
        dt_append = time.perf_counter() - t0
        fmt_phase("7a. Append 2,000 new readings", dt_append, f"added={len(new_rows)}")

        jobs_inc, dt_inc = run_pipeline_staged("incremental_2k", stage_timeout=30)
        fleet_inc = p.get(fleet_val)
        sql_tot_inc = p.sql("SELECT sum(reading_count) AS r, sum(anomaly_rows) AS a FROM device_enriched_view").to_pylist()[0]
        roll_cnt_inc = p.sql("SELECT count(*) AS n FROM rolling_alerts WHERE z_score IS NOT NULL").to_pylist()[0]["n"]
        fmt_phase(
            "7b. Incremental Rerun (+2k rows)",
            dt_inc,
            f"statuses={set(j.status for j in jobs_inc)} throughput={2000/dt_inc:.0f} new_rows/s rolling={roll_cnt_inc} sql_view={sql_tot_inc} val_fleet={fleet_inc}",
        )
        print_job_stats("incremental_2k (staged)", jobs_inc[-1], merge_jobs_stats(jobs_inc))

        # Summary of total errors & jobs
        jobs = p.sql("SELECT id, name, status FROM fg.jobs ORDER BY submitted").to_pylist()
        print("\n[SUMMARY] Jobs:", json.dumps(jobs, indent=2), flush=True)
        print(f"[SUMMARY] Peak Client RSS: {rss_mb():.1f} MiB", flush=True)


if __name__ == "__main__":
    main()
