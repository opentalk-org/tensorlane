from collections.abc import Iterator

from ops._types import CohortSummary, GeneFinding, GeneFindingRow


def expand_gene_findings(
    id: str,
    patient_id: str,
    gene: str,
    acmg_cls: str,
    cal_prob: float,
    actionability: float,
    qualifies: bool,
) -> Iterator[GeneFinding]:
    """1->N expansion producing 1-3 candidate therapy/pathway findings for qualifying variants."""
    if not qualifies:
        return
    therapy_map = {
        "BRCA1": ["PARP_inhibitor", "Platinum_chemo", "Surveillance_MRI"],
        "BRCA2": ["PARP_inhibitor", "Platinum_chemo"],
        "TP53": ["Targeted_trial", "Enhanced_screening"],
        "EGFR": ["Osimertinib", "Erlotinib", "Combo_TKI"],
        "KRAS": ["Sotorasib", "MEK_combo"],
        "BRAF": ["Dabrafenib_Trametinib", "Encorafenib"],
        "ALK": ["Alectinib", "Lorlatinib"],
        "PIK3CA": ["Alpelisib", "PI3K_trial"],
        "MLH1": ["Pembrolizumab", "Colon_surveillance"],
        "MSH2": ["Pembrolizumab", "Lynch_protocol"],
        "LDLR": ["PCSK9_inhibitor", "High_intensity_statin"],
        "MYH7": ["Mavacamten", "ICD_evaluation"],
    }
    therapies = therapy_map.get(gene, ["Standard_monitoring"])
    limit = 3 if actionability >= 0.70 else (2 if actionability >= 0.52 else 1)
    for idx, therapy in enumerate(therapies[:limit]):
        yield GeneFinding(
            id=f"{id}_F{idx}",
            variant_id=id,
            patient_id=patient_id,
            gene=gene,
            acmg_cls=acmg_cls,
            cal_prob=cal_prob,
            actionability=actionability,
            therapy=therapy,
            rank_in_variant=idx + 1,
        )


def gf_drug_match(therapy: str, actionability: float) -> float:
    targeted = {
        "PARP_inhibitor",
        "Osimertinib",
        "Sotorasib",
        "Dabrafenib_Trametinib",
        "Alectinib",
        "Mavacamten",
    }
    base = 0.90 if therapy in targeted else 0.65
    return round(min(1.0, base * (0.55 + 0.45 * actionability)), 4)


def gf_dose_factor(therapy: str, rank_in_variant: int) -> float:
    return round(
        max(
            0.5,
            1.0
            - 0.12 * (rank_in_variant - 1)
            - (0.05 if "combo" in therapy.lower() else 0.0),
        ),
        4,
    )


def gf_efficacy_score(match: float, cal_prob: float) -> float:
    return round(0.6 * match + 0.4 * cal_prob, 4)


def gf_toxicity_risk(therapy: str, dose: float) -> float:
    high_tox = {"Platinum_chemo", "Combo_TKI", "MEK_combo", "Alpelisib"}
    base = 0.45 if therapy in high_tox else 0.18
    return round(min(1.0, base * dose), 4)


def gf_trial_eligible(acmg_cls: str, cal_prob: float) -> bool:
    return bool(acmg_cls in {"PATHOGENIC", "LIKELY_PATHOGENIC"} or cal_prob >= 0.62)


def gf_evidence_tier(acmg_cls: str, match: float) -> str:
    if acmg_cls == "PATHOGENIC" and match >= 0.75:
        return "TIER_1A"
    if match >= 0.65:
        return "TIER_1B"
    if match >= 0.48:
        return "TIER_2C"
    return "TIER_3"


def gf_net_benefit(eff: float, tox: float, dose: float) -> float:
    return round(max(0.0, eff * dose - 0.45 * tox), 4)


def gf_summary_tag(gene: str, therapy: str, tier: str) -> str:
    return f"{gene}:{therapy}[{tier}]"


def cf_renal_adjust(egfr: float, therapy: str) -> float:
    if egfr < 45.0 and therapy in {"Platinum_chemo", "Alpelisib", "PARP_inhibitor"}:
        return 0.65
    if egfr < 60.0:
        return 0.85
    return 1.0


def cf_age_risk(age: int, tier: str) -> float:
    base = 0.15 if age < 50 else (0.35 if age < 70 else 0.55)
    return round(min(1.0, base + (0.2 if tier == "TIER_1A" else 0.0)), 4)


def cf_family_boost(family_history: bool, tier: str) -> float:
    if family_history and tier in {"TIER_1A", "TIER_1B"}:
        return 0.15
    return 0.05 if family_history else 0.0


def cf_contraindication(egfr: float, age: int, therapy: str) -> bool:
    return bool(
        (egfr < 32.0 and therapy == "Platinum_chemo")
        or (age > 82 and "combo" in therapy.lower())
    )


def cf_adjusted_benefit(
    net_benefit: float, renal: float, fam_boost: float, contra: bool
) -> float:
    if contra:
        return 0.0
    return round(min(1.0, net_benefit * renal + fam_boost), 4)


def cf_urgency_tier(adj_ben: float, age_r: float, trial_el: bool) -> str:
    if adj_ben >= 0.62 or (adj_ben >= 0.50 and age_r >= 0.45):
        return "URGENT"
    if adj_ben >= 0.35 or trial_el:
        return "PRIORITY"
    return "ROUTINE"


def cf_billing_code(urgency: str, phenotype_code: str) -> str:
    prefix = {"URGENT": "CPT-81479", "PRIORITY": "CPT-81445", "ROUTINE": "CPT-81408"}[
        urgency
    ]
    return f"{prefix}:{phenotype_code}"


def cf_clinician_note(
    gene: str, therapy: str, urgency: str, adj_ben: float, contra: bool
) -> str:
    flag = "CONTRAINDICATED" if contra else f"benefit={adj_ben:.3f}"
    return f"[{urgency}] {gene}/{therapy} ({flag})"


def cohort_summary(rows: Iterator[GeneFindingRow]) -> CohortSummary:
    """Stream-to-Value rollup across the gene findings table."""
    total = 0
    tier1 = 0
    trial_ok = 0
    benefit_sum = 0.0
    gene_counts: dict[str, int] = {}
    for r in rows:
        total += 1
        if r.gf_evidence_tier in {"TIER_1A", "TIER_1B"}:
            tier1 += 1
        if r.gf_trial_eligible:
            trial_ok += 1
        benefit_sum += float(r.gf_net_benefit)
        g = r.gene
        gene_counts[g] = gene_counts.get(g, 0) + 1
    top_genes = sorted(gene_counts.items(), key=lambda kv: (-kv[1], kv[0]))[:3]
    return CohortSummary(
        total_findings=total,
        tier1_count=tier1,
        trial_eligible_count=trial_ok,
        mean_net_benefit=round(benefit_sum / max(1, total), 5),
        top_genes=[g for g, _ in top_genes],
    )
