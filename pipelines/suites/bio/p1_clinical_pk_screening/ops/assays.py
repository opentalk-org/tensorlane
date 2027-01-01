"""Synthetic assay workload. The scores are illustrative only."""

import math
import random
from collections.abc import Iterator

from ops._types import LabDraw, NormAssay, PKResult


def normalize_assay(
    dose_mg: float, weight_kg: float, serum_conc: float, units: str
) -> NormAssay:
    # The two units have identical numerical values.
    if units not in ("ug/L", "ng/mL"):
        raise ValueError(f"unknown concentration unit {units!r}")
    valid = weight_kg > 0
    return NormAssay(
        round(serum_conc, 4), round(dose_mg / weight_kg, 4) if valid else None, valid
    )


def estimate_pk_clearance(draw: LabDraw, norm: NormAssay) -> PKResult:
    dose_mg = draw.dose_mg
    hours_post_dose = draw.hours_post_dose
    conc_ug_l = norm.conc_ug_l
    valid_weight = norm.valid_weight
    conc = max(0.05, conc_ug_l)
    hrs = max(0.25, hours_post_dose)
    imputed = not valid_weight or conc_ug_l <= 0 or hours_post_dose <= 0
    ke = max(0.02, math.log(max(1.05, dose_mg / conc)) / hrs)
    half_life_h = math.log(2.0) / ke
    auc_est = conc / ke
    clearance_l_h = dose_mg / max(auc_est, 1e-6)
    return PKResult(
        draw.id,
        draw.patient_id,
        draw.arm,
        draw.dose_mg,
        draw.weight_kg,
        draw.serum_conc,
        draw.hours_post_dose,
        draw.units,
        norm.conc_ug_l,
        norm.dose_per_kg,
        norm.valid_weight,
        round(ke, 5),
        round(half_life_h, 3),
        round(auc_est, 3),
        round(clearance_l_h, 4),
        imputed,
    )


def flag_toxicity_risk(arm: str, auc_est: float, half_life_h: float) -> str:
    if auc_est > 8000.0 or (arm == "cohort_500mg" and half_life_h > 18.0):
        return "HIGH_RISK"
    if auc_est > 3500.0:
        return "ELEVATED"
    return "NORMAL"


def make_lab_rows(n: int, seed: int) -> Iterator[LabDraw]:
    rng = random.Random(seed)
    arms = ["placebo_low", "cohort_100mg", "cohort_250mg", "cohort_500mg"]
    for i in range(n):
        arm = arms[i % len(arms)]
        dose = {
            "placebo_low": 25.0,
            "cohort_100mg": 100.0,
            "cohort_250mg": 250.0,
            "cohort_500mg": 500.0,
        }[arm]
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
        yield LabDraw(
            id=f"draw_{i:03d}",
            patient_id=f"PT-{i % 20 + 1:03d}",
            arm=arm,
            dose_mg=dose,
            weight_kg=weight,
            serum_conc=conc,
            hours_post_dose=hours,
            units=units,
        )
