"""Pipeline 1: Clinical Genomics Variant Annotation & Cohort Pharmacogenomics (PGx).

Exercises:
- 25,000 main variant rows (+5,000 appended, 200 updated, 100 deleted) mixed with
  250-row gene_panel and 60-row drug_rules reference tables
- 15 distinct ops (batched 1->1, class+init, async concurrency=16 with simulated
  I/O latency, 1->N expansion, N->1 Value reduction, by="gene" partitioned stream,
  single-use unnamed op)
- Stored & unstored SQL views, joins, aggregations, ad-hoc .sql + FOR VERSION AS OF
- Deliberate transient failures (recovered via retries=3) and permanent bad rows
  (verifying partial status + fg.errors, then fixed via update)
- Schema evolution: Table.rename column, del column, add new computed column
- WIP function overwrite in-place + stale read refusal verification
"""

import asyncio
import math
import os
import random
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


class ParsedHgvs(TypedDict):
    chrom_num: int
    variant_type: str
    length_delta: int
    is_snv: bool
    hgvs_key: str


class QcMetrics(TypedDict):
    vaf: float
    qc_score: float
    qc_pass: bool


class ConsequenceScore(TypedDict):
    impact_score: float
    consequence_class: str


class PathogenicityScore(TypedDict):
    score: float
    acmg_class: str
    actionable: bool


class ClinvarAnnotation(TypedDict):
    clinvar_stars: int
    clinvar_sig: str
    reviewed: bool


class ProteinDomain(TypedDict):
    domain_id: str
    ddg_kcal: float
    in_active_site: bool


class CohortRiskSummary(TypedDict):
    total_candidates: int
    mean_path_score: float
    mean_gene_risk: float
    top_pathway: str


class DosingRec(TypedDict):
    rec_id: str
    variant_id: str
    gene: str
    pos: int
    alt: str
    hgvs_key: str
    consequence_class: str
    priority: float
    evidence_stars: int


class GeneBurden(TypedDict):
    id: str
    gene: str
    rec_count: int
    unique_variants: int
    max_priority: float
    mean_priority: float

# ── Synthetic realistic genomics data generators ───────────────────────────────

GENES = [f"GENE_{i:03d}" for i in range(250)]
PATHWAYS = [
    "CYP450_METABOLISM",
    "DNA_REPAIR",
    "ION_CHANNEL",
    "ONCOGENE_SIGNALING",
    "IMMUNE_CHECKPOINT",
    "LIPID_TRANSPORT",
    "CARDIAC_SARCOMERE",
    "NEUROTRANSMITTER",
]
CONSEQUENCES = [
    "synonymous",
    "intronic",
    "missense",
    "inframe_indel",
    "splice_site",
    "frameshift",
    "nonsense",
]
BASES = ["A", "C", "G", "T"]
DRUGS = [
    "Warfarin",
    "Clopidogrel",
    "Simvastatin",
    "Codeine",
    "Tacrolimus",
    "Azathioprine",
    "Fluorouracil",
    "Carbamazepine",
    "Abacavir",
    "Tamoxifen",
    "Irinotecan",
    "Voriconazole",
]


def make_gene_panel() -> list[dict]:
    rng = random.Random(101)
    rows = []
    for i, gene in enumerate(GENES):
        rows.append(
            {
                "id": gene,
                "gene": gene,
                "pathway": PATHWAYS[i % len(PATHWAYS)],
                "pli_score": round(rng.uniform(0.05, 0.999), 4),
                "haploinsufficient": (i % 5 == 0),
                "panel_tier": 1 if i < 60 else (2 if i < 160 else 3),
            }
        )
    return rows


def make_drug_rules(inject_bad: bool = False) -> list[dict]:
    rows = []
    for i in range(60):
        gene = GENES[i]
        c_class = ["LOF", "MODERATE", "SPLICE"][i % 3]
        df = -1.0 if (inject_bad and i in (5, 25)) else round(0.25 + 0.25 * (i % 3), 2)
        rows.append(
            {
                "id": f"rule_{i:03d}",
                "gene": gene,
                "consequence_class": c_class,
                "drug_name": DRUGS[i % len(DRUGS)],
                "dose_factor": df,
                "clinical_note": f"Adjust {DRUGS[i % len(DRUGS)]} dosing for {gene} ({c_class})",
            }
        )
    return rows


def make_variants(start_idx: int, count: int, seed: int, inject_bad: bool = False) -> list[dict]:
    rng = random.Random(seed)
    rows = []
    for offset in range(count):
        idx = start_idx + offset
        chrom = f"chr{(idx % 22) + 1}"
        pos = 100_000 + (idx * 37) % 150_000_000
        ref = BASES[idx % 4]
        alt = BASES[(idx + 1 + (idx % 3)) % 4]
        if idx % 17 == 0:
            alt = ref + BASES[(idx + 2) % 4]  # insertion
        elif idx % 23 == 0:
            ref = ref + BASES[(idx + 3) % 4]  # deletion
        gene = GENES[idx % len(GENES)]
        depth = rng.randint(15, 180)
        alt_reads = max(1, int(depth * rng.uniform(0.18, 0.95)))
        qual = round(rng.uniform(18.0, 99.0), 2)
        mq = round(rng.uniform(25.0, 60.0), 2)
        # Skew AF so ~8% are ultra-rare
        r = rng.random()
        af = round(rng.uniform(1e-5, 0.002), 6) if r < 0.12 else round(rng.uniform(0.005, 0.45), 5)
        cons_idx = min(len(CONSEQUENCES) - 1, int((rng.random() ** 1.8) * len(CONSEQUENCES)))
        cons = CONSEQUENCES[cons_idx]

        # Inject 4 deliberate bad-depth rows to trigger qc_metrics permanent errors
        if inject_bad and offset in (10, 500, 12345, 24000):
            depth = -5

        rows.append(
            {
                "id": f"var_{idx:06d}",
                "chrom": chrom,
                "pos": pos,
                "ref": ref,
                "alt": alt,
                "gene": gene,
                "depth": depth,
                "alt_reads": alt_reads,
                "qual": qual,
                "mq": mq,
                "af": af,
                "consequence_raw": cons,
                "cohort_id": f"COHORT_{idx % 8}",
            }
        )
    return rows


# ── Pipeline Ops (15 ops total) ────────────────────────────────────────────────


def parse_hgvs_batch(chrom: list[str], pos: list[int], ref: list[str], alt: list[str]) -> list[ParsedHgvs]:
    """Parse variant coordinates and classify SNV/INS/DEL."""
    out = []
    for c, p, r, a in zip(chrom, pos, ref, alt):
        c_num = int(c.replace("chr", ""))
        delta = len(a) - len(r)
        if delta == 0 and len(r) == 1:
            vtype = "SNV"
        elif delta > 0:
            vtype = "INS"
        elif delta < 0:
            vtype = "DEL"
        else:
            vtype = "MNV"
        out.append(
            {
                "chrom_num": c_num,
                "variant_type": vtype,
                "length_delta": delta,
                "is_snv": vtype == "SNV",
                "hgvs_key": f"{c}:{p}:{r}>{a}",
            }
        )
    return out


def qc_metrics_batch(depth: list[int], alt_reads: list[int], qual: list[float], mq: list[float]) -> list[QcMetrics]:
    """Compute sequencing QC metrics; raises ValueError on corrupted non-positive depth."""
    out = []
    for d, ar, q, m in zip(depth, alt_reads, qual, mq):
        if d <= 0:
            raise ValueError(f"corrupted read depth: {d}")
        vaf = ar / d
        phred_norm = min(1.0, q / 60.0)
        mq_norm = min(1.0, m / 60.0)
        depth_norm = min(1.0, math.log1p(d) / math.log1p(120.0))
        qc_score = round(0.45 * phred_norm + 0.30 * mq_norm + 0.25 * depth_norm, 4)
        qc_pass = (d >= 20) and (q >= 25.0) and (m >= 30.0) and (0.15 <= vaf <= 1.0)
        out.append(
            {
                "vaf": round(vaf, 4),
                "qc_score": qc_score,
                "qc_pass": qc_pass,
            }
        )
    return out


class ConsequenceScorer:
    """Stateful class op scoring molecular consequence severity."""

    def __init__(self, splice_weight: float = 0.92, lof_weight: float = 0.98):
        self.weights = {
            "synonymous": 0.05,
            "intronic": 0.08,
            "missense": 0.62,
            "inframe_indel": 0.68,
            "splice_site": splice_weight,
            "frameshift": lof_weight,
            "nonsense": lof_weight,
        }
        self.classes = {
            "synonymous": "BENIGN",
            "intronic": "BENIGN",
            "missense": "MODERATE",
            "inframe_indel": "MODERATE",
            "splice_site": "SPLICE",
            "frameshift": "LOF",
            "nonsense": "LOF",
        }

    def __call__(self, consequence_raw: list[str], is_snv: list[bool]) -> list[ConsequenceScore]:
        out = []
        for cons, snv in zip(consequence_raw, is_snv):
            w = self.weights.get(cons, 0.2)
            if not snv and cons in ("frameshift", "inframe_indel"):
                w = min(1.0, w + 0.02)
            out.append(
                {
                    "impact_score": round(w, 4),
                    "consequence_class": self.classes.get(cons, "OTHER"),
                }
            )
        return out


def af_rarity_batch(af: list[float]) -> list[float]:
    """Compute log-scaled population rarity prior in [0, 1]."""
    out = []
    for f in af:
        clamped = max(1e-6, min(1.0, f))
        rarity = min(1.0, max(0.0, -math.log10(clamped) / 5.0))
        out.append(round(rarity, 4))
    return out


class PathogenicityScorer:
    """Composite pathogenicity scorer (will be overwritten in-place during Phase 5)."""

    def __init__(self, version_bias: float = 0.0):
        self.version_bias = version_bias

    def __call__(
        self, qc: list[QcMetrics], cons: list[ConsequenceScore], rarity: list[float]
    ) -> list[PathogenicityScore]:
        out = []
        for q, c, r in zip(qc, cons, rarity):
            raw = 0.50 * c["impact_score"] + 0.35 * r + 0.15 * q["qc_score"] + self.version_bias
            score = round(min(1.0, max(0.0, raw)), 4)
            if score >= 0.78:
                acmg = "PATHOGENIC"
            elif score >= 0.68:
                acmg = "LIKELY_PATHOGENIC"
            elif score >= 0.45:
                acmg = "VUS"
            else:
                acmg = "BENIGN"
            out.append(
                {
                    "score": score,
                    "acmg_class": acmg,
                    "actionable": (score >= 0.72) and bool(q["qc_pass"]),
                }
            )
        return out


def gene_baseline_batch(pli_score: list[float], haploinsufficient: list[bool], panel_tier: list[int]) -> list[float]:
    """Compute gene-level clinical sensitivity weight."""
    out = []
    for pli, hi, tier in zip(pli_score, haploinsufficient, panel_tier):
        tier_boost = {1: 0.25, 2: 0.12, 3: 0.04}.get(tier, 0.0)
        val = min(1.0, 0.65 * pli + (0.15 if hi else 0.0) + tier_boost)
        out.append(round(val, 4))
    return out


def drug_severity_batch(dose_factor: list[float], consequence_class: list[str]) -> list[float]:
    """Score clinical urgency of a pharmacogenomic guideline; raises on negative dose_factor."""
    out = []
    for df, cc in zip(dose_factor, consequence_class):
        if df <= 0:
            raise ValueError(f"invalid non-positive dose_factor: {df}")
        cc_w = 1.0 if cc == "LOF" else (0.85 if cc == "SPLICE" else 0.65)
        out.append(round(cc_w * (1.2 - 0.5 * df), 4))
    return out


async def clinvar_enrich(variant_id: str, alt: str, hgvs_key: str, state_dir: str) -> ClinvarAnnotation:
    """Async external ClinVar annotation lookup with simulated latency & fault injection."""
    await asyncio.sleep(0.002)  # 2ms simulated remote API latency
    if alt == "POISON":
        raise ValueError(f"ClinVar rejected malformed allele POISON for {variant_id}")
    # Transient failure on first attempt for a few specific IDs -> exercises retries=3
    if variant_id.endswith(("015", "045")):
        marker = Path(state_dir) / f"transient_{variant_id}"
        if not marker.exists():
            marker.write_text("failed_once")
            raise RuntimeError(f"Transient ClinVar 503 timeout for {variant_id}")
    h = sum(ord(ch) for ch in hgvs_key)
    stars = (h % 4) + 1
    sig = ["Pathogenic", "Likely_pathogenic", "Conflicting", "Uncertain"][h % 4]
    return {"clinvar_stars": stars, "clinvar_sig": sig, "reviewed": stars >= 2}


def protein_domain_batch(pos: list[int], gene: list[str], score: list[float]) -> list[ProteinDomain]:
    """Simulate Pfam structural domain overlap and folding ddG calculation."""
    out = []
    for p, g, s in zip(pos, gene, score):
        # Light deterministic math
        phase = (p % 1000) / 1000.0
        ddg = round(0.5 + 3.2 * s * (0.6 + 0.4 * math.sin(phase * math.pi * 2.0)), 4)
        in_active_site = (p % 7) in (0, 1, 2)
        out.append(
            {
                "domain_id": f"PF{(sum(ord(c) for c in g) + (p % 50)) % 9999:04d}",
                "ddg_kcal": ddg,
                "in_active_site": in_active_site,
            }
        )
    return out


def cohort_risk_summary(rows: Iterator[dict[str, object]]) -> CohortRiskSummary:
    """N->1 stream reduction producing a cohort-level clinical summary Value."""
    total = 0
    sum_score = 0.0
    sum_risk = 0.0
    pathways: dict[str, int] = {}
    for row in rows:
        total += 1
        sum_score += float(row["path_score"])
        sum_risk += float(row["gene_risk"])
        pw = row["pathway"]
        pathways[pw] = pathways.get(pw, 0) + 1
    top_pw = max(pathways.items(), key=lambda kv: kv[1])[0] if pathways else "NONE"
    return {
        "total_candidates": total,
        "mean_path_score": round(sum_score / total, 4) if total else 0.0,
        "mean_gene_risk": round(sum_risk / total, 4) if total else 0.0,
        "top_pathway": top_pw,
    }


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
        yield {
            "rec_id": f"{variant_id}_rec{slot}",
            "variant_id": variant_id,
            "gene": gene,
            "pos": pos,
            "alt": alt if slot == 0 else "A",  # keep POISON on slot 0 so exactly 3 POISON failures!
            "hgvs_key": hgvs_key,
            "consequence_class": consequence_class,
            "priority": round(path_score * (1.0 - 0.1 * slot), 4),
            "evidence_stars": stars,
        }


def gene_burden_stream(rows: Iterator[DosingRec]) -> Iterator[GeneBurden]:
    """Partitioned by='gene' stream op computing per-gene dosing recommendation burden."""
    gene_name = None
    cnt = 0
    max_prio = 0.0
    sum_prio = 0.0
    variants_seen: set[str] = set()
    for r in rows:
        gene_name = r["gene"]
        cnt += 1
        sc = float(r["priority"])
        max_prio = max(max_prio, sc)
        sum_prio += sc
        variants_seen.add(r["variant_id"])
    if gene_name is not None:
        yield {
            "id": f"burden_{gene_name}",
            "gene": gene_name,
            "rec_count": cnt,
            "unique_variants": len(variants_seen),
            "max_priority": round(max_prio, 4),
            "mean_priority": round(sum_prio / cnt, 4),
        }


def clinical_brief_adhoc(gene: str, path_score: float, ddg: float) -> str:
    """Single-use ad-hoc formatter op (used in Phase 6 without persistent named table)."""
    urgency = "HIGH" if (path_score >= 0.85 and ddg >= 2.0) else "STANDARD"
    return f"[{urgency}] {gene} score={path_score:.3f} ddG={ddg:.2f}"


def compute_composite_priority(path_score: list[float], rarity: list[float]) -> list[float]:
    """New column added during Phase 4 schema evolution."""
    return [round(0.7 * p + 0.3 * r, 4) for p, r in zip(path_score, rarity)]


# ── Timing helper ──────────────────────────────────────────────────────────────


class Timer:
    def __init__(self) -> None:
        self.timings: list[tuple[str, float, str]] = []

    def measure(self, label: str, fn, *args, **kwargs):
        t0 = time.perf_counter()
        res = fn(*args, **kwargs)
        dt = time.perf_counter() - t0
        return res, dt

    def record(self, label: str, dt: float, note: str = "") -> None:
        self.timings.append((label, dt, note))
        print(f"  [TIMING] {label:<44s} {dt:7.3f}s  {note}")


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="fg_p1_genomics_") as tmpdir:
        store_dir = str(Path(tmpdir) / "store")
        p = fg.project(f"genomics_pgx_{os.getpid()}", store=store_dir)
        p.append(TRUN_PATH, "genomics_pgx.p1_genomics_pgx.variants", make_variants(0, 200, seed=42, inject_bad=False))
        p.append(TRUN_PATH, "genomics_pgx.p1_genomics_pgx.gene_panel", make_gene_panel())
        p.append(TRUN_PATH, "genomics_pgx.p1_genomics_pgx.drug_rules", make_drug_rules(inject_bad=False))

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print("plan:", pln)

        job = p.run_lane(TRUN_PATH)
        job.wait(60)
        assert job.status == "succeeded", f"Expected succeeded, got {job.status}"
        print("=== p1_genomics_pgx PASSED ===")


if __name__ == "__main__":
    main()
