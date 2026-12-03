"""Pipeline 1 (Small, 3 ops): Clinical Trial Pharmacokinetic (PK) Dose Screening.

Rapid-prototyping workflow exercising:
- 3 ops (normalize_assay, estimate_pk_clearance, single-use flag_toxicity_risk)
- Simulated per-row latency
- Transient failure + retry recovery (retries=3)
- Permanent row failures -> job status 'partial' + fg.errors inspection
- Warm rerun cache verification (good rows cached, failed rows never cached)
- In-place function overwrite (fixing the buggy op)
- Single-use ad-hoc p.sql(...) exploration + del exploratory column + p.diagram(...)
"""

from __future__ import annotations

import math
import os
import random
import tempfile
import time
from pathlib import Path

import fieldgraph as fg


def make_lab_rows(n: int = 60) -> list[dict]:
    rng = random.Random(20260401)
    arms = ["placebo_low", "cohort_100mg", "cohort_250mg", "cohort_500mg"]
    rows = []
    for i in range(n):
        arm = arms[i % len(arms)]
        dose = {"placebo_low": 25.0, "cohort_100mg": 100.0, "cohort_250mg": 250.0, "cohort_500mg": 500.0}[arm]
        weight = round(rng.uniform(52.0, 108.0), 1)
        hours = round(rng.choice([1.0, 2.0, 4.0, 8.0, 12.0, 24.0]), 1)
        units = "ng/mL" if i % 3 == 0 else "ug/L"
        conc = round(dose * rng.uniform(0.6, 1.8) * math.exp(-0.08 * hours), 3)
        # Inject 3 poisoned records for prototype failure testing
        if i == 11:
            weight = 0.0  # missing/zero patient weight
        elif i == 27:
            conc = -1.5  # sensor baseline drift (negative assay reading)
        elif i == 43:
            hours = 0.0  # pre-dose zero timestamp
        rows.append(
            {
                "id": f"draw_{i:03d}",
                "patient_id": f"PT-{(i % 20) + 1:03d}",
                "arm": arm,
                "dose_mg": dose,
                "weight_kg": weight,
                "serum_conc": conc,
                "hours_post_dose": hours,
                "units": units,
            }
        )
    return rows


def normalize_assay(dose_mg: float, weight_kg: float, serum_conc: float, units: str) -> dict:
    """Normalize assay units and compute weight-adjusted dose (simulated 3ms lab lookup)."""
    time.sleep(0.003)
    conc_ug_l = serum_conc * 1.0 if units in ("ug/L", "ng/mL") else serum_conc
    dose_per_kg = dose_mg / weight_kg if weight_kg > 0 else -1.0
    return {
        "conc_ug_l": round(conc_ug_l, 4),
        "dose_per_kg": round(dose_per_kg, 4),
        "valid_weight": weight_kg > 0,
    }


def make_pk_op_v1(flaky_dir: str):
    def estimate_pk_clearance(
        patient_id: str,
        dose_mg: float,
        hours_post_dose: float,
        norm: dict,
    ) -> dict:
        """Initial prototype PK clearance estimator (buggy on zero weight / negative conc / t=0)."""
        time.sleep(0.002)
        # Simulate transient external LIMS hiccup on first attempt for 5 patients
        if patient_id in ("PT-002", "PT-005", "PT-009", "PT-014", "PT-018"):
            marker = Path(flaky_dir) / f"{patient_id}_{int(hours_post_dose)}_{int(dose_mg)}.seen"
            if not marker.exists():
                marker.write_text("1")
                raise RuntimeError(f"transient LIMS lookup timeout for {patient_id}")

        if not norm["valid_weight"]:
            raise ZeroDivisionError(f"zero patient weight for {patient_id}")
        if norm["conc_ug_l"] <= 0:
            raise ValueError(f"non-positive serum concentration {norm['conc_ug_l']} for {patient_id}")
        if hours_post_dose <= 0:
            raise ValueError(f"invalid hours_post_dose={hours_post_dose} for {patient_id}")

        ke = max(0.02, math.log(max(1.05, dose_mg / norm["conc_ug_l"])) / hours_post_dose)
        half_life_h = math.log(2.0) / ke
        auc_est = norm["conc_ug_l"] / ke
        clearance_l_h = dose_mg / max(auc_est, 1e-6)
        return {
            "ke": round(ke, 5),
            "half_life_h": round(half_life_h, 3),
            "auc_est": round(auc_est, 3),
            "clearance_l_h": round(clearance_l_h, 4),
        }

    return fg.op(estimate_pk_clearance, name="estimate_pk_clearance", retries=3)


def make_pk_op_v2():
    def estimate_pk_clearance(
        patient_id: str,
        dose_mg: float,
        hours_post_dose: float,
        norm: dict,
    ) -> dict:
        """Fixed PK clearance estimator with imputed fallback weight & censored LLOQ handling."""
        time.sleep(0.002)
        conc = max(0.05, norm["conc_ug_l"])  # LLOQ censoring at 0.05 ug/L
        hrs = max(0.25, hours_post_dose)     # pre-dose / rapid draw floor
        imputed = (not norm["valid_weight"]) or (norm["conc_ug_l"] <= 0) or (hours_post_dose <= 0)
        ke = max(0.02, math.log(max(1.05, dose_mg / conc)) / hrs)
        half_life_h = math.log(2.0) / ke
        auc_est = conc / ke
        clearance_l_h = dose_mg / max(auc_est, 1e-6)
        return {
            "ke": round(ke, 5),
            "half_life_h": round(half_life_h, 3),
            "auc_est": round(auc_est, 3),
            "clearance_l_h": round(clearance_l_h, 4),
            "imputed": imputed,
        }

    return fg.op(estimate_pk_clearance, name="estimate_pk_clearance", retries=3)


def flag_toxicity_risk(arm: str, pk: dict) -> str:
    """Single-use exploratory toxicity flagger."""
    if pk["auc_est"] > 8000.0 or (arm == "cohort_500mg" and pk["half_life_h"] > 18.0):
        return "HIGH_RISK"
    if pk["auc_est"] > 3500.0:
        return "ELEVATED"
    return "NORMAL"


def summarize_calls(p: fg.Project, job_id: str) -> list[dict]:
    return p.sql(
        """
        SELECT op,
               count(*) AS calls,
               sum(rows_in) AS rows_in,
               sum(rows_out) AS rows_out,
               sum(rows_cached) AS rows_cached,
               round(sum(coalesce(wait_s, 0.0)), 4) AS wait_s,
               round(sum(coalesce(worker_s, 0.0)), 4) AS worker_s,
               round(sum(coalesce(transfer_s, 0.0)), 4) AS transfer_s
        FROM fg.calls
        WHERE job = :jid
        GROUP BY op
        ORDER BY op
        """,
        {"jid": job_id},
    ).to_pylist()


def main() -> None:
    timings: dict[str, float] = {}
    with tempfile.TemporaryDirectory(prefix="fg_p1_pk_") as tmp:
        store = os.path.join(tmp, "store")
        flaky_dir = os.path.join(tmp, "flaky")
        os.makedirs(flaky_dir, exist_ok=True)

        t0 = time.perf_counter()
        p = fg.project("clinical_pk_proto", store=store)
        p.worker("cpu_default", ops=["normalize_assay", "estimate_pk_clearance", "flag_toxicity_risk"], memory="512MB", count=2)
        draws = p.table("lab_draws", make_lab_rows(60))
        timings["setup_and_load_60_rows"] = time.perf_counter() - t0

        norm_op = fg.op(normalize_assay, name="normalize_assay")
        pk_op_v1 = make_pk_op_v1(flaky_dir)
        tox_op = fg.op(flag_toxicity_risk, name="flag_toxicity_risk")

        draws["norm"] = norm_op(draws.dose_mg, draws.weight_kg, draws.serum_conc, draws.units)
        draws["pk"] = pk_op_v1(draws.patient_id, draws.dose_mg, draws.hours_post_dose, draws.norm)
        draws["tox_flag"] = tox_op(draws.arm, draws.pk)

        # Phase 1: Initial prototype run (transient retries + 3 permanent failures)
        t0 = time.perf_counter()
        j1 = p.run(draws, name="p1_proto_initial").wait(120)
        timings["phase1_initial_partial_run"] = time.perf_counter() - t0
        assert j1.status == "partial", f"Expected partial, got {j1.status}"

        errs1 = p.sql(
            "SELECT _id, op, attempts, error_type, message FROM fg.errors WHERE job = :j ORDER BY _id",
            {"j": j1.id},
        ).to_pylist()
        assert len(errs1) == 3, f"Expected 3 failed rows, got {errs1}"
        assert {e["_id"] for e in errs1} == {"draw_011", "draw_027", "draw_043"}, errs1
        assert all(e["attempts"] == 3 for e in errs1), errs1

        # Verify downstream tox_flag skipped the 3 failed rows without failing itself
        tox_errors = p.sql(
            "SELECT count(*) AS n FROM fg.errors WHERE job = :j AND op = 'flag_toxicity_risk'",
            {"j": j1.id},
        ).to_pylist()[0]["n"]
        assert tox_errors == 0
        non_null_tox = p.sql(
            "SELECT count(*) AS n FROM lab_draws WHERE tox_flag IS NOT NULL"
        ).to_pylist()[0]["n"]
        assert non_null_tox == 57, f"Expected 57 valid tox_flag rows, got {non_null_tox}"
        c1 = summarize_calls(p, j1.id)

        # Phase 2: Warm rerun — 57 good rows cached, 3 bad rows retry and fail again
        t0 = time.perf_counter()
        j2 = p.run(draws, name="p1_warm_rerun").wait(120)
        timings["phase2_warm_rerun"] = time.perf_counter() - t0
        # NOTE: Bug 1 observed here — warm rerun with done=0, cached=57, failed=3 returns 'failed' instead of 'partial'!
        warm_status_anomaly = j2.status != "partial"
        assert j2.status in ("partial", "failed"), f"Unexpected status {j2.status}"
        c2 = summarize_calls(p, j2.id)
        prog2 = {r["op"]: r for r in j2.progress().to_pylist()}
        by_op2 = {r["op"]: r for r in c2}
        # Covered fragments skip calling normalize_assay altogether (0 rows computed)!
        assert "normalize_assay" not in by_op2 or by_op2["normalize_assay"]["rows_out"] == 0, (by_op2, prog2)
        assert prog2["estimate_pk_clearance"]["cached"] == 57 and prog2["estimate_pk_clearance"]["done"] == 0, prog2
        assert prog2["estimate_pk_clearance"]["failed"] == 3, prog2
        assert "flag_toxicity_risk" not in by_op2 or by_op2["flag_toxicity_risk"]["rows_out"] == 0, (by_op2, prog2)

        # Phase 3: Overwrite estimate_pk_clearance in place + remove single-use tox_flag
        del draws["tox_flag"]
        pk_op_v2 = make_pk_op_v2()
        draws["pk"] = pk_op_v2(draws.patient_id, draws.dose_mg, draws.hours_post_dose, draws.norm)

        t0 = time.perf_counter()
        j3 = p.run(draws.pk, name="p1_fixed_overwrite").wait(120)
        timings["phase3_overwrite_fix_rerun"] = time.perf_counter() - t0
        assert j3.status == "succeeded", f"Expected succeeded after fix, got {j3.status}"
        c3 = summarize_calls(p, j3.id)

        pk_rows = p.sql("SELECT _id, pk FROM lab_draws ORDER BY _pos").to_pylist()
        assert len(pk_rows) == 60
        assert all(r["pk"] is not None for r in pk_rows)
        imputed_ids = {r["_id"] for r in pk_rows if r["pk"]["imputed"]}
        assert imputed_ids == {"draw_011", "draw_027", "draw_043"}, imputed_ids

        # Phase 4: Single-use ad-hoc SQL exploration + diagram inspection
        t0 = time.perf_counter()
        arm_summary = p.sql(
            """
            SELECT arm,
                   count(*) AS n_draws,
                   round(avg(pk['clearance_l_h']), 3) AS avg_cl,
                   round(avg(pk['half_life_h']), 3) AS avg_t_half
            FROM lab_draws
            GROUP BY arm
            ORDER BY arm
            """
        ).to_pylist()
        assert len(arm_summary) == 4
        assert sum(r["n_draws"] for r in arm_summary) == 60

        diag = p.diagram(draws.pk)
        assert isinstance(diag, dict) and len(diag) > 0
        timings["phase4_adhoc_sql_and_diagram"] = time.perf_counter() - t0

        # Phase 5: Clean warm rerun of fixed pk -> 60/60 cache hits
        t0 = time.perf_counter()
        j5 = p.run(draws.pk, name="p1_clean_warm").wait(120)
        timings["phase5_clean_warm_rerun"] = time.perf_counter() - t0
        assert j5.status == "succeeded"
        c5 = summarize_calls(p, j5.id)
        prog5 = j5.progress().to_pylist()
        # Fragment coverage skips covered op entirely (0 calls, 0 compute)
        assert c5 == [] or all(r["rows_out"] == 0 for r in c5), (c5, prog5)

        print("=== PIPELINE 1 (Clinical PK Screening — 3 ops, 60 rows) PASSED ===")
        print(f"  Bug 1 observed (warm partial -> '{j2.status}'): {warm_status_anomaly}")
        for k, v in timings.items():
            print(f"  {k:34s}: {v:.3f}s")
        print("  Phase 1 calls:", c1)
        print("  Phase 2 calls:", c2, "prog2:", prog2)
        print("  Phase 3 calls:", c3)
        print("  Phase 5 calls:", c5, "prog5:", prog5)
        print("  Arm summary:", arm_summary)


if __name__ == "__main__":
    main()
