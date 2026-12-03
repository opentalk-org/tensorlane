"""Pipeline 1 (Small, 3 ops): Cross-Border Customs HS-Code Classification & Duty Estimation.

Tests fast iteration on a minimal, sharp workflow:
- 3 ops: async HS-code classifier (simulated latency + concurrency), sync landed duty
  estimator, and a single-use ad-hoc audit op (Value reducer)
- Warm rerun cache verification
- Single-use ad-hoc .sql analytical query with bound params
- Function overwrite (classifier v1 -> v2 tariff schedule change) & downstream propagation
- Injected op crash (partial failure, retries, fg.errors) + fix & recovery
"""

from __future__ import annotations

import asyncio
import tempfile
import time
from collections.abc import Iterable

import fieldgraph as fg

BASE_RATES_V1 = {
    "electronics": ("8517.13", "85", 0.025),
    "apparel": ("6204.62", "62", 0.120),
    "steel": ("7208.51", "72", 0.050),
    "pharma": ("3004.90", "30", 0.000),
    "machinery": ("8479.89", "84", 0.035),
}

BASE_RATES_V2 = {
    "electronics": ("8517.13", "85", 0.025),
    "apparel": ("6204.62", "62", 0.120),
    "steel": ("7208.51", "72", 0.150),  # Section 232 tariff hike: 5% -> 15%
    "pharma": ("3004.90", "30", 0.000),
    "machinery": ("8479.89", "84", 0.045),  # +1% adjustment
}

ORIGIN_PREFERENCE = {"DE": 0.90, "JP": 0.95, "VN": 1.00, "BR": 1.05, "MX": 0.80}


def make_shipments(n: int = 120) -> list[dict]:
    categories = list(BASE_RATES_V1.keys())
    origins = list(ORIGIN_PREFERENCE.keys())
    rows = []
    for i in range(n):
        cat = categories[i % len(categories)]
        orig = origins[(i // len(categories)) % len(origins)]
        rows.append(
            {
                "id": f"SHP-{i:04d}",
                "description": f"{cat} commercial consignment lot #{i}",
                "category": cat,
                "origin_country": orig,
                "declared_value_usd": round(500.0 + (i % 25) * 185.5, 2),
                "weight_kg": round(12.0 + (i % 15) * 8.4, 2),
            }
        )
    return rows


async def _classify_hs_v1(description: str, origin_country: str) -> dict:
    """Simulated external customs taxonomy API lookup (12ms latency)."""
    await asyncio.sleep(0.012)
    cat = description.split()[0]
    hs_code, chapter, base_rate = BASE_RATES_V1[cat]
    pref = ORIGIN_PREFERENCE.get(origin_country, 1.0)
    return {
        "hs_code": hs_code,
        "chapter": chapter,
        "effective_rate": round(base_rate * pref, 6),
        "schedule_ver": "v1",
    }


async def _classify_hs_v2(description: str, origin_country: str) -> dict:
    """Updated tariff schedule v2 (steel hike + machinery adjustment)."""
    await asyncio.sleep(0.012)
    cat = description.split()[0]
    hs_code, chapter, base_rate = BASE_RATES_V2[cat]
    pref = ORIGIN_PREFERENCE.get(origin_country, 1.0)
    return {
        "hs_code": hs_code,
        "chapter": chapter,
        "effective_rate": round(base_rate * pref, 6),
        "schedule_ver": "v2",
    }


def _estimate_duty_v1(declared_value_usd: float, weight_kg: float, hs: dict) -> float:
    base_duty = declared_value_usd * hs["effective_rate"]
    handling = 25.0 + 0.45 * weight_kg
    return round(base_duty + handling, 2)


def _estimate_duty_buggy(declared_value_usd: float, weight_kg: float, hs: dict) -> float:
    if hs["chapter"] == "72" and declared_value_usd > 3000.0:
        raise ValueError(f"Tariff quota overflow for chapter 72 value={declared_value_usd}")
    base_duty = declared_value_usd * hs["effective_rate"]
    handling = 25.0 + 0.45 * weight_kg
    return round(base_duty + handling, 2)


def _estimate_duty_fixed(declared_value_usd: float, weight_kg: float, hs: dict) -> float:
    base_duty = declared_value_usd * hs["effective_rate"]
    quota_surcharge = 150.0 if (hs["chapter"] == "72" and declared_value_usd > 3000.0) else 0.0
    handling = 25.0 + 0.45 * weight_kg
    return round(base_duty + quota_surcharge + handling, 2)


def _single_use_exposure_audit(rows: Iterable[dict]) -> dict:
    """One-off exposure summary across all classified shipments."""
    total_val = 0.0
    total_duty = 0.0
    high_duty_count = 0
    count = 0
    for r in rows:
        count += 1
        total_val += float(r["declared_value_usd"])
        d = float(r["duty"])
        total_duty += d
        if d >= 250.0:
            high_duty_count += 1
    return {
        "shipment_count": count,
        "total_value_usd": round(total_val, 2),
        "total_duty_usd": round(total_duty, 2),
        "high_duty_count": high_duty_count,
    }


def phase_timer():
    t0 = time.perf_counter()
    return lambda: time.perf_counter() - t0


def main() -> None:
    timings: dict[str, float] = {}
    rows = make_shipments(120)

    with tempfile.TemporaryDirectory(prefix="fg_p1_customs_") as tmpdir:
        elapsed = phase_timer()
        p = fg.project("customs_hs_triage", store=tmpdir)
        shipments = p.table("shipments", rows)
        timings["0_setup_ingest_120"] = elapsed()

        classify_hs = fg.op(_classify_hs_v1, name="classify_hs", concurrency=10, retries=2)
        estimate_duty = fg.op(_estimate_duty_v1, name="estimate_duty", retries=2)

        shipments["hs"] = classify_hs(shipments.description, shipments.origin_country)
        shipments["duty"] = estimate_duty(
            shipments.declared_value_usd, shipments.weight_kg, shipments.hs
        )

        # Phase 1: Cold run
        elapsed = phase_timer()
        job1 = p.run(shipments.hs, shipments.duty, name="p1_cold").wait()
        timings["1_cold_run_2ops"] = elapsed()
        assert job1.status == "succeeded", f"Expected succeeded, got {job1.status}"

        # Verify correctness of Phase 1
        res1 = p.sql(
            "SELECT _id, category, origin_country, declared_value_usd, weight_kg, hs, duty "
            "FROM shipments ORDER BY _pos"
        ).to_pylist()
        assert len(res1) == 120
        for row in res1:
            expected_rate = round(
                BASE_RATES_V1[row["category"]][2] * ORIGIN_PREFERENCE[row["origin_country"]], 6
            )
            assert abs(row["hs"]["effective_rate"] - expected_rate) < 1e-9
            expected_duty = _estimate_duty_v1(
                row["declared_value_usd"], row["weight_kg"], row["hs"]
            )
            assert abs(row["duty"] - expected_duty) < 1e-6

        calls1 = p.sql(
            "SELECT op, status, SUM(rows_in) AS r_in, SUM(rows_out) AS r_out, "
            "SUM(rows_cached) AS r_cached, SUM(wait_s) AS wait_s, SUM(worker_s) AS worker_s "
            "FROM fg.calls WHERE job = :j GROUP BY op, status",
            {"j": job1.id},
        ).to_pylist()
        print("Phase 1 calls:", calls1)

        # Phase 2: Warm rerun (must be 100% cached)
        elapsed = phase_timer()
        job2 = p.run(shipments.hs, shipments.duty, name="p1_warm").wait()
        timings["2_warm_rerun"] = elapsed()
        assert job2.status == "succeeded"
        calls2 = p.sql(
            "SELECT op, rows_in, rows_out, rows_cached FROM fg.calls WHERE job = :j",
            {"j": job2.id},
        ).to_pylist()
        prog2 = job2.progress().to_pylist()
        print("Phase 2 progress:", prog2, "calls:", calls2)
        assert all(c["rows_out"] == 0 for c in calls2), f"Expected 0 recomputed calls: {calls2}"
        for pr in prog2:
            assert pr["done"] == 0, f"Expected 0 recomputed on warm run, got {pr}"

        # Phase 3: Single-use .sql query with params
        elapsed = phase_timer()
        sql_summary = p.sql(
            """
            SELECT origin_country,
                   COUNT(*) AS n_shipments,
                   ROUND(SUM(duty), 2) AS total_duty,
                   ROUND(AVG(duty), 2) AS avg_duty
            FROM shipments
            WHERE duty >= :min_duty
            GROUP BY origin_country
            ORDER BY total_duty DESC
            """,
            {"min_duty": 100.0},
        ).to_pylist()
        timings["3_single_use_sql"] = elapsed()
        assert len(sql_summary) == 5
        expected_high_count = sum(1 for r in res1 if r["duty"] >= 100.0)
        assert sum(r["n_shipments"] for r in sql_summary) == expected_high_count
        print("Phase 3 SQL summary:", sql_summary)

        # Phase 4: Single-use op (stream Value reducer run once)
        elapsed = phase_timer()
        audit_op = fg.op(_single_use_exposure_audit, name="single_use_exposure_audit")
        audit_val = audit_op(shipments)
        job4 = p.run(audit_val, name="p1_single_use_op").wait()
        timings["4_single_use_op"] = elapsed()
        assert job4.status == "succeeded", f"Single-use op failed: {job4.status}"
        audit_result = p.get(audit_val)
        expected_total_duty = round(sum(r["duty"] for r in res1), 2)
        assert audit_result["shipment_count"] == 120
        assert abs(audit_result["total_duty_usd"] - expected_total_duty) < 1e-2
        print("Phase 4 single-use op result:", audit_result)

        # Phase 5: Function overwrite (classify_hs v1 -> v2)
        elapsed = phase_timer()
        classify_hs_v2 = fg.op(_classify_hs_v2, name="classify_hs", concurrency=10, retries=2)
        shipments["hs"] = classify_hs_v2(shipments.description, shipments.origin_country)
        shipments["duty"] = estimate_duty(
            shipments.declared_value_usd, shipments.weight_kg, shipments.hs
        )
        job5 = p.run(shipments.hs, shipments.duty, name="p1_overwrite_v2").wait()
        timings["5_function_overwrite_v2"] = elapsed()
        assert job5.status == "succeeded"

        res5 = p.sql(
            "SELECT _id, category, origin_country, declared_value_usd, weight_kg, hs, duty "
            "FROM shipments ORDER BY _pos"
        ).to_pylist()
        assert all(r["hs"]["schedule_ver"] == "v2" for r in res5)
        steel_before = sum(r["duty"] for r in res1 if r["category"] == "steel")
        steel_after = sum(r["duty"] for r in res5 if r["category"] == "steel")
        assert steel_after > steel_before * 1.5, (
            f"Steel duty should jump significantly: {steel_before} -> {steel_after}"
        )
        # Verify fg.ops current
        cur_ops = p.sql("SELECT name, op_key FROM fg.ops WHERE current ORDER BY name").to_pylist()
        print(f"Phase 5 steel duty {steel_before:.2f} -> {steel_after:.2f}; current ops: {len(cur_ops)}")

        # Phase 6a: Injected op crash (buggy estimate_duty on high-value steel)
        elapsed = phase_timer()
        expected_fail_ids = {
            r["_id"]
            for r in res5
            if r["hs"]["chapter"] == "72" and r["declared_value_usd"] > 3000.0
        }
        assert len(expected_fail_ids) > 0, "Need at least 1 row triggering injected crash"

        estimate_duty_buggy = fg.op(_estimate_duty_buggy, name="estimate_duty", retries=2)
        shipments["duty"] = estimate_duty_buggy(
            shipments.declared_value_usd, shipments.weight_kg, shipments.hs
        )
        job6a = p.run(shipments.duty, name="p1_injected_crash").wait()
        timings["6a_injected_crash"] = elapsed()
        assert job6a.status == "partial", f"Expected partial, got {job6a.status}"

        errs = p.sql(
            "SELECT op, _id, attempts, error_type, message FROM fg.errors WHERE job = :j",
            {"j": job6a.id},
        ).to_pylist()
        err_ids = {e["_id"] for e in errs}
        assert err_ids == expected_fail_ids, f"Error IDs mismatch: {err_ids} vs {expected_fail_ids}"
        assert all(e["attempts"] == 2 and e["error_type"] == "ValueError" for e in errs)
        # Verify non-failing rows have valid non-null duties and failing rows are NULL
        partial_rows = p.sql("SELECT _id, duty FROM shipments").to_pylist()
        null_ids = {r["_id"] for r in partial_rows if r["duty"] is None}
        assert null_ids == expected_fail_ids
        print(f"Phase 6a partial failure verified: {len(errs)} rows failed with 2 attempts each")

        # Phase 6b: Fix op & rerun
        elapsed = phase_timer()
        estimate_duty_fixed = fg.op(_estimate_duty_fixed, name="estimate_duty", retries=2)
        shipments["duty"] = estimate_duty_fixed(
            shipments.declared_value_usd, shipments.weight_kg, shipments.hs
        )
        job6b = p.run(shipments.duty, name="p1_fixed_recovery").wait()
        timings["6b_fix_and_recover"] = elapsed()
        assert job6b.status == "succeeded", f"Expected succeeded after fix, got {job6b.status}"

        res6b = p.sql("SELECT _id, declared_value_usd, weight_kg, hs, duty FROM shipments").to_pylist()
        assert all(r["duty"] is not None for r in res6b)
        for r in res6b:
            exp = _estimate_duty_fixed(r["declared_value_usd"], r["weight_kg"], r["hs"])
            assert abs(r["duty"] - exp) < 1e-6

        print("\n=== PIPELINE 1 TIMINGS ===")
        for k, v in timings.items():
            print(f"  {k:28s}: {v:.4f}s")
        print("PIPELINE 1 PASSED ALL CHECKS!")


if __name__ == "__main__":
    main()
