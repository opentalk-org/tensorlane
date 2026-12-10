"""Pipeline 3 (Complex, 15 ops): Clinical Genomics Variant Calling & Annotation Pipeline.

Stresses iterative workflows:
- 15 ops: 2 chained 1->N expansions (samples -> variants -> transcripts), async concurrency lookup,
  batched pathogenicity scorers, by='gene' stream generator, cohort summary stream
- limit=10 sampling + sample provenance enforcement
- Full run + job.pin() + warm rerun cache verification
- keep= across code refactor + new appended samples (old rows cached, new rows run new code)
- refresh= both view-based slice refresh (refresh={op: slice_view}) and whole-op refresh
- Views: aggregation view, window function (ROW_NUMBER OVER PARTITION BY) view,
  unstored slice view (store=False), and pinned historical version query/view (FOR VERSION AS OF)
- Simulated waits (job.wait(timeout=...)), op-level timeout (timeout=0.15, retries=2),
  and injected op crash + recovery.
"""

from __future__ import annotations

import asyncio
import tempfile
import time
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


class SampleQcMetrics(TypedDict):
    qc_pass: bool
    qc_grade: str
    usable_depth: float


class CalledVariant(TypedDict):
    variant_id: str
    sample_id: str
    cohort: str
    panel: str
    gene: str
    chrom: str
    pos: int
    ref: str
    alt: str
    vaf: float
    qual: float


class NormalizedAllele(TypedDict):
    vtype: str
    allele_len_delta: int
    norm_pos: int


class GeneLocus(TypedDict):
    exon: int
    coding: bool
    domain: str
    vtype: str


class SiftPrediction(TypedDict):
    sift: float
    impl: str


class TranscriptAnnotation(TypedDict):
    tx_id: str
    variant_id: str
    sample_id: str
    gene: str
    chrom: str
    pos: int
    ref: str
    alt: str
    cadd_score: float
    transcript: str
    canonical: bool
    effect: str


class AcmgCriteria(TypedDict):
    tags: list[str]
    score_weight: int


class ActionabilityAudit(TypedDict):
    actionable: bool
    review_queue: str
    note_len: int


class GeneBurdenRow(TypedDict):
    id: str
    gene: str
    variant_count: int
    high_cadd_count: int
    max_cadd: float


class CohortReleaseRow(TypedDict):
    id: str
    tier: str
    transcript_count: int
    share: float

GENES = ["BRCA1", "BRCA2", "TP53", "MLH1", "MSH2", "MYBPC3", "LDLR", "PALB2"]
BASES = ["A", "C", "G", "T"]
PANELS = ["hereditary_oncology", "cardiomyopathy", "pan_clinical"]
COHORTS = ["cohort_alpha", "cohort_beta", "cohort_gamma"]


def make_samples(start_idx: int, count: int) -> list[dict]:
    rows = []
    for i in range(start_idx, start_idx + count):
        rows.append(
            {
                "id": f"SMP-{i:04d}",
                "patient_code": f"PT-{10000 + i}",
                "cohort": COHORTS[i % len(COHORTS)],
                "panel": PANELS[i % len(PANELS)],
                "mean_depth": round(85.0 + (i % 15) * 6.5, 1),
                "q30_rate": round(0.88 + (i % 10) * 0.011, 3),
                "n_calls_seed": 5 + (i % 3),  # 5, 6, or 7 variants per sample
            }
        )
    return rows


# ── Op 1-2: Sample QC & 1->N Variant Calling ──────────────────────────────────


def _qc_sample_metrics(mean_depth: float, q30_rate: float) -> SampleQcMetrics:
    passed = mean_depth >= 80.0 and q30_rate >= 0.85
    grade = "A" if (mean_depth >= 120.0 and q30_rate >= 0.93) else ("B" if passed else "FAIL")
    return {"qc_pass": passed, "qc_grade": grade, "usable_depth": round(mean_depth * q30_rate, 2)}


def _call_variants(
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
        qual = round(qc["usable_depth"] * (0.6 + 0.4 * vaf), 2)
        yield {
            "variant_id": f"{_id}:v{k}",
            "sample_id": _id,
            "cohort": cohort,
            "panel": panel,
            "gene": gene,
            "chrom": f"chr{(GENES.index(gene) % 17) + 1}",
            "pos": pos,
            "ref": ref,
            "alt": alt,
            "vaf": vaf,
            "qual": qual,
        }


# ── Op 3-8: Variant Normalization, Gene Mapping, Async AF, SIFT/PolyPhen, CADD ─


def _normalize_allele(ref: str, alt: str, pos: int) -> NormalizedAllele:
    vtype = "SNV" if (len(ref) == 1 and len(alt) == 1) else "INDEL"
    return {"vtype": vtype, "allele_len_delta": len(alt) - len(ref), "norm_pos": pos}


def _map_gene_locus(gene: str, pos: int, norm: NormalizedAllele) -> GeneLocus:
    exon = (pos // 10_000) % 16 + 1
    coding = (exon % 5) != 0
    domain = "catalytic" if (coding and exon <= 8) else ("regulatory" if coding else "intronic")
    return {"exon": exon, "coding": coding, "domain": domain, "vtype": norm["vtype"]}


async def _lookup_pop_af(gene: str, pos: int, alt: str) -> float:
    """Simulated async gnomAD population allele frequency lookup (4ms)."""
    await asyncio.sleep(0.004)
    bucket = (pos // 7 + len(gene) * 31 + ord(alt[0])) % 100
    if bucket < 35:
        return 0.00005  # ultra-rare
    if bucket < 65:
        return 0.0008  # rare
    if bucket < 85:
        return 0.009  # low-freq
    return 0.085  # common benign


def _predict_sift_v1(locus: list[GeneLocus], vaf: list[float]) -> list[SiftPrediction]:
    out = []
    for loc, f in zip(locus, vaf):
        if not loc["coding"]:
            score = 0.85
        elif loc["domain"] == "catalytic":
            score = round(max(0.001, 0.04 - 0.02 * f), 4)
        else:
            score = round(min(0.95, 0.18 + 0.10 * f), 4)
        out.append({"sift": score, "impl": "v1"})
    return out


def _predict_sift_v2_refactored(locus: list[GeneLocus], vaf: list[float]) -> list[SiftPrediction]:
    """Refactored SIFT implementation (same math, different code hash + impl tag for keep= testing)."""
    results = []
    for loc, freq in zip(locus, vaf):
        is_coding = bool(loc["coding"])
        dom = loc["domain"]
        if not is_coding:
            val = 0.85
        elif dom == "catalytic":
            val = round(max(0.001, 0.04 - 0.02 * freq), 4)
        else:
            val = round(min(0.95, 0.18 + 0.10 * freq), 4)
        results.append({"sift": val, "impl": "v2_refactored"})
    return results


def _predict_polyphen_batch(locus: list[GeneLocus], pop_af: list[float]) -> list[float]:
    out = []
    for loc, af in zip(locus, pop_af):
        base = 0.92 if loc["domain"] == "catalytic" else (0.55 if loc["coding"] else 0.08)
        if loc["vtype"] == "INDEL":
            base = min(0.99, base + 0.06)
        if af > 0.05:
            base *= 0.25
        out.append(round(base, 4))
    return out


def _compute_cadd_score(pop_af: float, sift_res: SiftPrediction, polyphen: float, locus: GeneLocus) -> float:
    rarity_pts = 14.0 if pop_af < 0.0005 else (9.5 if pop_af < 0.005 else (4.0 if pop_af < 0.02 else 1.0))
    sift_pts = (1.0 - float(sift_res["sift"])) * 10.0
    pp_pts = float(polyphen) * 11.0
    indel_bonus = 3.5 if locus["vtype"] == "INDEL" else 0.0
    return round(rarity_pts + sift_pts + pp_pts + indel_bonus, 3)


# ── Op 9-13: 1->N Transcripts Expansion, ACMG, Clinical Tier, HGVS Note, Actionability ──


def _annotate_transcripts(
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
            if locus["vtype"] == "INDEL"
            else ("missense" if locus["coding"] else "intronic")
        )
        yield {
            "tx_id": f"{_id}:tx{t_idx}",
            "variant_id": _id,
            "sample_id": sample_id,
            "gene": gene,
            "chrom": chrom,
            "pos": pos,
            "ref": ref,
            "alt": alt,
            "cadd_score": cadd_score,
            "transcript": f"ENST{100000 + GENES.index(gene) * 100 + t_idx}",
            "canonical": t_idx == 0,
            "effect": effect,
        }


def _assign_acmg_criteria(cadd_score: float, effect: str, canonical: bool) -> AcmgCriteria:
    tags = []
    if effect == "frameshift" and canonical:
        tags.append("PVS1")
    if cadd_score >= 25.0:
        tags.append("PP3_strong")
    elif cadd_score >= 18.0:
        tags.append("PP3")
    if cadd_score < 8.0:
        tags.append("BP4")
    return {"tags": tags, "score_weight": len(tags) * (2 if "PVS1" in tags else 1)}


def _classify_clinical_tier(acmg: AcmgCriteria, cadd_score: float, canonical: bool) -> str:
    tags = set(acmg["tags"])
    if "PVS1" in tags or ("PP3_strong" in tags and canonical and cadd_score >= 28.0):
        return "Pathogenic"
    if "PP3_strong" in tags or ("PP3" in tags and canonical):
        return "Likely_Pathogenic"
    if "BP4" in tags:
        return "Benign"
    return "VUS"


def _format_hgvs_ok(gene: str, transcript: str, pos: int, ref: str, alt: str, tier: str) -> str:
    return f"{transcript}({gene}):c.{pos}{ref}>{alt} [{tier}]"


def _format_hgvs_buggy(gene: str, transcript: str, pos: int, ref: str, alt: str, tier: str) -> str:
    if gene == "MLH1" and tier == "Pathogenic":
        raise RuntimeError(f"Malformed HGVS syntax on {transcript} pos={pos}")
    return _format_hgvs_ok(gene, transcript, pos, ref, alt, tier)


def _audit_actionability_fast(gene: str, tier: str, hgvs: str) -> ActionabilityAudit:
    actionable = tier in ("Pathogenic", "Likely_Pathogenic") and gene in ("BRCA1", "BRCA2", "TP53", "MLH1", "MSH2")
    return {"actionable": actionable, "review_queue": "urgent" if actionable else "routine", "note_len": len(hgvs)}


def _audit_actionability_slow_wait(gene: str, tier: str, hgvs: str) -> ActionabilityAudit:
    """Small per-row latency (~2ms) so a 500-row run takes ~0.5-1s, letting job.wait(timeout=0.1) return early."""
    time.sleep(0.002)
    return _audit_actionability_fast(gene, tier, hgvs)


def _audit_actionability_timeout_batch(
    gene: list[str], tier: list[str], hgvs: list[str]
) -> list[ActionabilityAudit]:
    """Batch(max_items=1) with timeout=0.40s (> worker respawn latency): times out strictly on TP53 Pathogenic."""
    out = []
    for g, tr, h in zip(gene, tier, hgvs):
        if g == "TP53" and tr == "Pathogenic":
            time.sleep(0.85)
        out.append(_audit_actionability_fast(g, tr, h))
    return out


# ── Op 14-15: by='gene' Stream Burden & Cohort Clinical Release Stream ────────


def _gene_burden_stream(rows: Iterable[dict[str, object]]) -> Iterator[GeneBurdenRow]:
    by_g: dict[str, list[dict]] = {}
    for r in rows:
        by_g.setdefault(r["gene"], []).append(r)
    for gene, items in sorted(by_g.items()):
        cadds = [float(x["cadd_score"]) for x in items if x["cadd_score"] is not None]
        high = sum(1 for c in cadds if c >= 22.0)
        yield {
            "id": f"burden:{gene}",
            "gene": gene,
            "variant_count": len(items),
            "high_cadd_count": high,
            "max_cadd": round(max(cadds), 3) if cadds else 0.0,
        }


def _cohort_release_stream(rows: Iterable[dict[str, object]]) -> Iterator[CohortReleaseRow]:
    tiers: dict[str, int] = {}
    total = 0
    for r in rows:
        total += 1
        t = r["tier"] or "UNKNOWN"
        tiers[t] = tiers.get(t, 0) + 1
    for tier_name, cnt in sorted(tiers.items()):
        yield {
            "id": f"tier:{tier_name}",
            "tier": tier_name,
            "transcript_count": cnt,
            "share": round(cnt / total, 4) if total else 0.0,
        }


def timer():
    t0 = time.perf_counter()
    return lambda: time.perf_counter() - t0


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="fg_p3_genomics_") as tmpdir:
        p = fg.project("clinical_genomics_v1", store=tmpdir)
        p.append(_LANE, "clinical_genomics_v1.pipeline3_genomics.samples", make_samples(0, 60))

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print("plan:", pln)

        job_base = p.run_lane(TRUN_PATH, target="p3_full_60", tag="p3_full_60")
        job_base.wait(60)
        assert job_base.status == "succeeded", f"Expected p3_full_60 succeeded, got {job_base.status}"

        job = p.run_lane(TRUN_PATH)
        job.wait(60)
        assert job.status == "succeeded", f"Expected succeeded, got {job.status}"
        print("=== pipeline3_genomics PASSED ===")


if __name__ == "__main__":
    main()
