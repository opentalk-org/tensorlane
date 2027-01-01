import json
from collections.abc import Iterator

from ops._types import (
    ChromBurden,
    ChromState,
    ClinicalFinding,
    CohortAlleleStats,
    SampleReport,
    VariantStats,
)


def project_snp_finding(
    id: str, sample_id: str, chrom: str, gene: str, pathogenicity: float
) -> Iterator[ClinicalFinding]:
    """Op 10 (writer 1 -> clinical_findings): Project high-risk SNPs (>=0.62) into unified findings."""
    if pathogenicity is not None and pathogenicity >= 0.62:
        yield ClinicalFinding(
            id=f"SNP_{id}",
            sample_id=sample_id,
            chrom=chrom,
            gene=gene,
            finding_type="SNP",
            severity_score=pathogenicity,
        )


def project_sv_finding(
    id: str, sample_id: str, chrom: str, gene: str, score: float, disruptive: bool
) -> Iterator[ClinicalFinding]:
    """Op 11 (writer 2 -> clinical_findings): Project disruptive SVs into unified findings."""
    if disruptive:
        yield ClinicalFinding(
            id=f"SV_{id}",
            sample_id=sample_id,
            chrom=chrom,
            gene=gene,
            finding_type="SV",
            severity_score=score,
        )


def flag_actionable(finding_type: str, severity_score: float) -> str:
    """Op 12 (1->1 on multi-writer clinical_findings): Clinical actionability tier."""
    if severity_score >= 0.85:
        return "TIER_1A"
    if severity_score >= 0.72:
        return "TIER_1B"
    if finding_type == "SV" and severity_score >= 0.65:
        return "TIER_2C"
    return "VUS"


def generate_sample_report(
    id: str,
    patient_code: str,
    panel: str,
    qc_pass: bool,
    mean_depth: float,
    stats: list[CohortAlleleStats],
) -> Iterator[SampleReport]:
    """Op 15 (1->N consuming Value): Build final sample clinical report rows."""
    (cohort,) = stats
    payload = {
        "sample": id,
        "patient": patient_code,
        "panel": panel,
        "qc_pass": qc_pass,
        "mean_depth": mean_depth,
        "cohort_variants": cohort.total_variants,
        "cohort_mean_path": cohort.mean_pathogenicity,
    }
    yield SampleReport(
        id=f"RPT_{id}",
        sample_id=id,
        panel=panel,
        report_json=json.dumps(payload, sort_keys=True),
    )


def per_chrom_burden(
    chroms: Iterator[str], scores: Iterator[float], interval: int
) -> Iterator[ChromBurden | ChromState]:
    """Emit the running counts and the final burden on separate ports."""
    count = high = 0
    total = 0.0
    for chrom, score in zip(chroms, scores, strict=True):
        count += 1
        high += score >= 0.70
        total += score
        if count % interval == 0:
            yield ChromState(count, total, high)
    if count:
        yield ChromBurden(f"burden_{chrom}", count, high, round(total / count, 4))
        if count % interval:
            yield ChromState(count, total, high)


def cohort_allele_stats(rows: Iterator[VariantStats]) -> CohortAlleleStats:
    count = high = 0
    vaf = scores = 0.0
    for row in rows:
        count += 1
        vaf += row.vaf
        scores += row.pathogenicity
        high += row.high_conf
    return CohortAlleleStats(
        count, round(vaf / max(count, 1), 4), round(scores / max(count, 1), 4), high
    )
