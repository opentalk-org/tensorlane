"""Pipeline 1 (Small, 3 ops): Clinical Trial Pharmacokinetic (PK) Dose Screening."""

from __future__ import annotations

import math
import os
import random
import tempfile
import time
from pathlib import Path
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


class NormAssay(TypedDict):
    conc_ug_l: float
    dose_per_kg: float
    valid_weight: bool


class PkClearance(TypedDict):
    ke: float
    half_life_h: float
    auc_est: float
    clearance_l_h: float
    imputed: bool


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
        if i == 11:
            weight = 0.0
        elif i == 27:
            conc = -1.5
        elif i == 43:
            hours = 0.0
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


def normalize_assay(dose_mg: float, weight_kg: float, serum_conc: float, units: str) -> NormAssay:
    """Normalize assay units and compute weight-adjusted dose (simulated 3ms lab lookup)."""
    time.sleep(0.003)
    conc_ug_l = serum_conc * 1.0 if units in ("ug/L", "ng/mL") else serum_conc
    dose_per_kg = dose_mg / weight_kg if weight_kg > 0 else -1.0
    return {
        "conc_ug_l": round(conc_ug_l, 4),
        "dose_per_kg": round(dose_per_kg, 4),
        "valid_weight": weight_kg > 0,
    }


def estimate_pk_clearance(
    patient_id: str,
    dose_mg: float,
    hours_post_dose: float,
    norm: NormAssay,
) -> PkClearance:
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


def flag_toxicity_risk(arm: str, pk: PkClearance) -> str:
    """Single-use exploratory toxicity flagger."""
    if pk["auc_est"] > 8000.0 or (arm == "cohort_500mg" and pk["half_life_h"] > 18.0):
        return "HIGH_RISK"
    if pk["auc_est"] > 3500.0:
        return "ELEVATED"
    return "NORMAL"


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="fg_p1_pk_") as tmp:
        store = os.path.join(tmp, "store")
        p = fg.project("clinical_pk_proto", store=store)
        p.append(_LANE, "clinical_pk_proto.p1_clinical_pk_screening.lab_draws", make_lab_rows(60))

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print("plan:", pln)

        job = p.run_lane(TRUN_PATH)
        job.wait(60)
        assert job.status == "succeeded", f"Expected succeeded, got {job.status}"

        pk_rows = p.sql(_LANE, "SELECT _id, pk FROM clinical_pk_proto.p1_clinical_pk_screening.lab_draws ORDER BY _pos").to_pylist()
        assert len(pk_rows) == 60
        assert all(r["pk"] is not None for r in pk_rows)
        imputed_ids = {r["_id"] for r in pk_rows if r["pk"]["imputed"]}
        assert imputed_ids == {"draw_011", "draw_027", "draw_043"}, imputed_ids

        print("=== PIPELINE 1 (Clinical PK Screening) PASSED ===")


if __name__ == "__main__":
    main()
