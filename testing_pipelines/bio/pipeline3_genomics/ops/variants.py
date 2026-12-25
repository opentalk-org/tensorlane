import asyncio
from collections.abc import Iterator

from ops._types import (
    AcmgCriteria,
    CalledVariant,
    ClinicalSample,
    GeneLocus,
    SampleQcMetrics,
    TranscriptAnnotation,
)

GENES = ("BRCA1", "BRCA2", "TP53", "MLH1", "MSH2", "MYBPC3", "LDLR", "PALB2")
BASES = "ACGT"


def qc_sample_metrics(mean_depth: float, q30_rate: float) -> tuple[bool, str, float]:
    passed = mean_depth >= 80.0 and q30_rate >= 0.85
    grade = (
        "A"
        if (mean_depth >= 120.0 and q30_rate >= 0.93)
        else ("B" if passed else "FAIL")
    )
    return (passed, grade, round(mean_depth * q30_rate, 2))


def call_variants(
    _id: str, cohort: str, panel: str, n_calls_seed: int, qc: SampleQcMetrics
) -> Iterator[CalledVariant]:
    """1->N expansion: call 5-7 genomic variants per sequencing sample."""
    s_num = int(_id.split("-")[1])
    for k in range(n_calls_seed):
        gene = GENES[(s_num + k * 3) % len(GENES)]
        pos = 100_000 + ((s_num * 97 + k * 1313) % 850_000)
        ref = BASES[(s_num + k) % 4]
        alt = BASES[(s_num + k + 1 + (k % 2)) % 4]
        if ref == alt:
            alt = BASES[(BASES.index(ref) + 1) % 4]
        # Occasionally produce a short indel
        if (s_num + k) % 7 == 0:
            alt = ref + BASES[(s_num + 2) % 4]
        vaf = round(0.22 + ((s_num * 13 + k * 7) % 65) * 0.01 + s_num * 0.00013, 5)
        qual = round(qc.usable_depth * (0.6 + 0.4 * vaf), 2)
        yield CalledVariant(
            variant_id=f"{_id}:v{k}",
            sample_id=_id,
            cohort=cohort,
            panel=panel,
            gene=gene,
            chrom=f"chr{GENES.index(gene) % 17 + 1}",
            pos=pos,
            ref=ref,
            alt=alt,
            vaf=vaf,
            qual=qual,
        )


def normalize_allele(ref: str, alt: str, pos: int) -> tuple[str, int, int]:
    vtype = "SNV" if (len(ref) == 1 and len(alt) == 1) else "INDEL"
    return (vtype, len(alt) - len(ref), pos)


def map_gene_locus(pos: int) -> tuple[int, bool, str]:
    exon = (pos // 10_000) % 16 + 1
    coding = (exon % 5) != 0
    domain = (
        "catalytic"
        if (coding and exon <= 8)
        else ("regulatory" if coding else "intronic")
    )
    return (exon, coding, domain)


async def lookup_pop_af(gene: str, pos: int, alt: str) -> float:
    """Simulated async gnomAD population allele frequency lookup (4ms)."""
    await asyncio.sleep(0.004)
    bucket = (pos // 7 + len(gene) * 31 + ord(alt[0])) % 100
    if bucket < 35:
        return 0.00005  # ultra-rare
    if bucket < 65:
        return 0.0008  # rare
    if bucket < 85:
        return 0.009  # low-freq
    return 0.085


def predict_sift_score(
    locus: list[GeneLocus], vaf: list[float]
) -> list[tuple[float, str]]:
    """Emit the synthetic score and the version that produced it."""
    results = []
    for loc, freq in zip(locus, vaf, strict=True):
        is_coding = bool(loc.coding)
        dom = loc.domain
        if not is_coding:
            val = 0.85
        elif dom == "catalytic":
            val = round(max(0.001, 0.04 - 0.02 * freq), 4)
        else:
            val = round(min(0.95, 0.18 + 0.10 * freq), 4)
        results.append((val, "v2_refactored"))
    return results


def predict_polyphen_score(locus: list[GeneLocus], pop_af: list[float]) -> list[float]:
    out = []
    for loc, af in zip(locus, pop_af, strict=True):
        base = 0.92 if loc.domain == "catalytic" else (0.55 if loc.coding else 0.08)
        if loc.vtype == "INDEL":
            base = min(0.99, base + 0.06)
        if af > 0.05:
            base *= 0.25
        out.append(round(base, 4))
    return out


def compute_cadd_score(
    pop_af: float, sift: float, polyphen: float, vtype: str
) -> float:
    rarity_pts = (
        14.0
        if pop_af < 0.0005
        else (9.5 if pop_af < 0.005 else (4.0 if pop_af < 0.02 else 1.0))
    )
    sift_pts = (1.0 - sift) * 10.0
    pp_pts = float(polyphen) * 11.0
    indel_bonus = 3.5 if vtype == "INDEL" else 0.0
    return round(rarity_pts + sift_pts + pp_pts + indel_bonus, 3)


def annotate_transcripts(
    _id: str,
    sample_id: str,
    gene: str,
    chrom: str,
    pos: int,
    ref: str,
    alt: str,
    cadd_score: float,
    locus: GeneLocus,
) -> Iterator[TranscriptAnnotation]:
    """1->N expansion: emit 2 transcripts for high-CADD variants, 1 otherwise."""
    n_tx = 2 if cadd_score >= 18.0 else 1
    for t_idx in range(n_tx):
        effect = (
            "frameshift"
            if locus.vtype == "INDEL"
            else ("missense" if locus.coding else "intronic")
        )
        yield TranscriptAnnotation(
            tx_id=f"{_id}:tx{t_idx}",
            variant_id=_id,
            sample_id=sample_id,
            gene=gene,
            chrom=chrom,
            pos=pos,
            ref=ref,
            alt=alt,
            cadd_score=cadd_score,
            transcript=f"ENST{100000 + GENES.index(gene) * 100 + t_idx}",
            canonical=t_idx == 0,
            effect=effect,
        )


def assign_acmg_criteria(
    tx_id: str, cadd_score: float, effect: str, canonical: bool
) -> AcmgCriteria:
    tags = []
    if effect == "frameshift" and canonical:
        tags.append("PVS1")
    if cadd_score >= 25.0:
        tags.append("PP3_strong")
    elif cadd_score >= 18.0:
        tags.append("PP3")
    if cadd_score < 8.0:
        tags.append("BP4")
    return AcmgCriteria(tx_id, tags, len(tags) * (2 if "PVS1" in tags else 1))


def classify_clinical_tier(tags: list[str], cadd_score: float, canonical: bool) -> str:
    if "PVS1" in tags or ("PP3_strong" in tags and canonical and cadd_score >= 28.0):
        return "Pathogenic"
    if "PP3_strong" in tags or ("PP3" in tags and canonical):
        return "Likely_Pathogenic"
    if "BP4" in tags:
        return "Benign"
    return "VUS"


def format_hgvs_note(
    gene: str, transcript: str, pos: int, ref: str, alt: str, tier: str
) -> str:
    return f"{transcript}({gene}):c.{pos}{ref}>{alt} [{tier}]"


def audit_actionability(gene: str, tier: str, hgvs: str) -> tuple[bool, str, int]:
    actionable = tier in ("Pathogenic", "Likely_Pathogenic") and gene in (
        "BRCA1",
        "BRCA2",
        "TP53",
        "MLH1",
        "MSH2",
    )
    return (actionable, "urgent" if actionable else "routine", len(hgvs))


def make_samples(start_idx: int, count: int) -> Iterator[ClinicalSample]:
    panels = ("hereditary_oncology", "cardiomyopathy", "pan_clinical")
    cohorts = ("cohort_alpha", "cohort_beta", "cohort_gamma")
    for i in range(start_idx, start_idx + count):
        yield ClinicalSample(
            id=f"SMP-{i:04d}",
            patient_code=f"PT-{10000 + i}",
            cohort=cohorts[i % len(cohorts)],
            panel=panels[i % len(panels)],
            mean_depth=round(85.0 + i % 15 * 6.5, 1),
            q30_rate=round(0.88 + i % 10 * 0.011, 3),
            n_calls_seed=5 + i % 3,
        )
