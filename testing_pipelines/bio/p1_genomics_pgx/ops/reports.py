import asyncio
import math
from collections.abc import Iterator

from ops._types import CohortRiskSummary, DosingRec, GeneBurden, Recommendation, Risk


def cohort_risk_summary(rows: Iterator[Risk]) -> CohortRiskSummary:
    """N->1 stream reduction producing a cohort-level clinical summary Value."""
    total = 0
    sum_score = 0.0
    sum_risk = 0.0
    pathways: dict[str, int] = {}
    for row in rows:
        total += 1
        sum_score += float(row.path_score)
        sum_risk += float(row.gene_risk)
        pw = row.pathway
        pathways[pw] = pathways.get(pw, 0) + 1
    top_pw = (
        min(pathways.items(), key=lambda kv: (-kv[1], kv[0]))[0] if pathways else "NONE"
    )
    return CohortRiskSummary(
        total_candidates=total,
        mean_path_score=round(sum_score / total, 4) if total else 0.0,
        mean_gene_risk=round(sum_risk / total, 4) if total else 0.0,
        top_pathway=top_pw,
    )


def expand_dosing_recs(
    variant_id: str,
    gene: str,
    pos: int,
    alt: str,
    hgvs_key: str,
    consequence_class: str,
    path_score: float,
    gene_risk: float,
) -> Iterator[DosingRec]:
    """1->N expansion generating 1-3 candidate dosing recommendations per high-impact variant."""
    n_recs = 2 if gene_risk >= 0.55 else 1
    if path_score >= 0.85:
        n_recs += 1
    stars = 3 if gene_risk >= 0.70 else (2 if gene_risk >= 0.45 else 1)
    for slot in range(n_recs):
        yield DosingRec(
            rec_id=f"{variant_id}_rec{slot}",
            variant_id=variant_id,
            gene=gene,
            pos=pos,
            alt=alt,
            hgvs_key=hgvs_key,
            consequence_class=consequence_class,
            priority=round(path_score * (1.0 - 0.1 * slot), 4),
            evidence_stars=stars,
        )


async def clinvar_enrich(
    variant_id: str, alt: str, hgvs_key: str
) -> tuple[int, str, bool]:
    """Async external ClinVar annotation lookup with simulated latency."""
    await asyncio.sleep(0.002)  # 2ms simulated remote API latency
    if alt == "POISON":
        raise ValueError(f"ClinVar rejected malformed allele POISON for {variant_id}")
    h = sum(ord(ch) for ch in hgvs_key)
    stars = (h % 4) + 1
    sig = ["Pathogenic", "Likely_pathogenic", "Conflicting", "Uncertain"][h % 4]
    return (stars, sig, stars >= 2)


def protein_domain_batch(
    pos: list[int], gene: list[str], score: list[float]
) -> list[tuple[str, float, bool]]:
    """Simulate Pfam structural domain overlap and folding ddG calculation."""
    out = []
    for p, g, s in zip(pos, gene, score, strict=True):
        # Light deterministic math
        phase = (p % 1000) / 1000.0
        ddg = round(0.5 + 3.2 * s * (0.6 + 0.4 * math.sin(phase * math.pi * 2.0)), 4)
        in_active_site = (p % 7) in (0, 1, 2)
        out.append(
            (f"PF{(sum((ord(c) for c in g)) + p % 50) % 9999:04d}", ddg, in_active_site)
        )
    return out


def clinical_brief_adhoc(gene: str, path_score: float, ddg: float) -> str:
    """Format the recommendation priority and domain score."""
    urgency = "HIGH" if (path_score >= 0.85 and ddg >= 2.0) else "STANDARD"
    return f"[{urgency}] {gene} score={path_score:.3f} ddG={ddg:.2f}"


def gene_burden_stream(rows: Iterator[Recommendation]) -> Iterator[GeneBurden]:
    """Partitioned by='gene' stream op computing per-gene dosing recommendation burden."""
    gene_name = None
    cnt = 0
    max_prio = 0.0
    sum_prio = 0.0
    variants_seen: set[str] = set()
    for r in rows:
        gene_name = r.gene
        cnt += 1
        sc = float(r.priority)
        max_prio = max(max_prio, sc)
        sum_prio += sc
        variants_seen.add(r.variant_id)
    if gene_name is not None:
        yield GeneBurden(
            id=f"burden_{gene_name}",
            rec_count=cnt,
            unique_variants=len(variants_seen),
            max_priority=round(max_prio, 4),
            mean_priority=round(sum_prio / cnt, 4),
        )
