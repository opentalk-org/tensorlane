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

import fieldgraph as fg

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
                "recommendation": f"Adjust {DRUGS[i % len(DRUGS)]} dosing for {gene} ({c_class})",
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


def parse_hgvs_batch(chrom: list[str], pos: list[int], ref: list[str], alt: list[str]) -> list[dict]:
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


def qc_metrics_batch(depth: list[int], alt_reads: list[int], qual: list[float], mq: list[float]) -> list[dict]:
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

    def __call__(self, consequence_raw: list[str], is_snv: list[bool]) -> list[dict]:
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

    def __call__(self, qc: list[dict], cons: list[dict], rarity: list[float]) -> list[dict]:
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


async def clinvar_enrich(variant_id: str, alt: str, hgvs_key: str, state_dir: str) -> dict:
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


def protein_domain_batch(pos: list[int], gene: list[str], score: list[float]) -> list[dict]:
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


def cohort_risk_summary(rows: Iterator[dict]) -> dict:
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
) -> Iterator[dict]:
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


def gene_burden_stream(rows: Iterator[dict]) -> Iterator[dict]:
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


def run_pipeline() -> None:
    timer = Timer()
    with tempfile.TemporaryDirectory(prefix="fg_p1_genomics_") as tmpdir:
        store_dir = str(Path(tmpdir) / "store")
        state_dir = str(Path(tmpdir) / "transient_state")
        os.makedirs(state_dir, exist_ok=True)

        p = fg.project(f"genomics_pgx_{os.getpid()}", store=store_dir)

        # Configure lightweight local worker pools so memory budgets don't stall
        parse_op = fg.op(parse_hgvs_batch, name="parse_hgvs", batch=fg.Batch(max_items=512))
        qc_op = fg.op(qc_metrics_batch, name="qc_metrics", batch=fg.Batch(max_items=512), retries=2)
        cons_op = fg.op(
            ConsequenceScorer,
            name="consequence_score",
            init={"splice_weight": 0.92, "lof_weight": 0.98},
            batch=fg.Batch(max_items=512),
        )
        af_op = fg.op(af_rarity_batch, name="af_rarity_score", batch=fg.Batch(max_items=512))
        path_op = fg.op(
            PathogenicityScorer,
            name="pathogenicity_model",
            init={"version_bias": 0.0},
            batch=fg.Batch(max_items=256),
        )
        gene_risk_op = fg.op(gene_baseline_batch, name="gene_baseline_risk", batch=fg.Batch(max_items=64))
        drug_sev_op = fg.op(drug_severity_batch, name="drug_severity", batch=fg.Batch(max_items=32), retries=2)
        clinvar_op = fg.op(clinvar_enrich, name="clinvar_enrich", concurrency=16, retries=3)
        domain_op = fg.op(protein_domain_batch, name="protein_domain_check", batch=fg.Batch(max_items=128))
        cohort_op = fg.op(cohort_risk_summary, name="cohort_risk_summary")
        dosing_op = fg.op(expand_dosing_recs, name="dosing_recommendations", key="rec_id")
        burden_op = fg.op(gene_burden_stream, name="gene_burden_rank", by="gene")

        p.worker(
            "row_pool",
            ops=[
                parse_op,
                qc_op,
                cons_op,
                af_op,
                path_op,
                gene_risk_op,
                drug_sev_op,
                domain_op,
                dosing_op,
            ],
            cpu=1,
            memory="512MB",
            count=2,
        )
        p.worker("stream_cohort", ops=[cohort_op], cpu=0.5, memory="256MB", count=1)
        p.worker("stream_burden", ops=[burden_op], cpu=0.5, memory="256MB", count=1)
        p.worker("io_pool", ops=[clinvar_op], cpu=0.5, memory="256MB", count=1)

        # ── Phase 0: Data ingestion ───────────────────────────────────────────
        print("\n=== Pipeline 1: Genomics & Pharmacogenomics (25k variants) ===")
        t0 = time.perf_counter()
        variants = p.table("variants", make_variants(0, 25_000, seed=42, inject_bad=True))
        gene_panel = p.table("gene_panel", make_gene_panel())
        drug_rules = p.table("drug_rules", make_drug_rules(inject_bad=True))
        timer.record("Phase 0: Ingest 25k variants + 250 genes + 60 rules", time.perf_counter() - t0)

        # Wire computed columns on variants, gene_panel, drug_rules
        variants["parsed"] = parse_op(variants.chrom, variants.pos, variants.ref, variants.alt)
        variants["qc"] = qc_op(variants.depth, variants.alt_reads, variants.qual, variants.mq)
        variants["cons"] = cons_op(variants.consequence_raw, variants.parsed.is_snv)
        variants["rarity"] = af_op(variants.af)
        variants["pathogenicity"] = path_op(variants.qc, variants.cons, variants.rarity)

        gene_panel["risk_weight"] = gene_risk_op(
            gene_panel.pli_score, gene_panel.haploinsufficient, gene_panel.panel_tier
        )
        drug_rules["severity"] = drug_sev_op(drug_rules.dose_factor, drug_rules.consequence_class)

        # Stored views
        gene_summary = p.view(
            "gene_summary",
            """
            SELECT
                gene AS _id,
                gene,
                COUNT(*) AS variant_count,
                AVG(pathogenicity.score) AS mean_path_score,
                SUM(CASE WHEN pathogenicity.actionable THEN 1 ELSE 0 END) AS actionable_count
            FROM variants
            WHERE pathogenicity IS NOT NULL
            GROUP BY gene
            """,
            store=True,
        )

        high_impact = p.view(
            "high_impact_candidates",
            """
            SELECT
                v._id AS _id,
                v.gene AS gene,
                v.pos AS pos,
                v.alt AS alt,
                v.cohort_id AS cohort_id,
                v.parsed.hgvs_key AS hgvs_key,
                v.cons.consequence_class AS consequence_class,
                v.pathogenicity.score AS path_score,
                g.pathway AS pathway,
                g.risk_weight AS gene_risk
            FROM variants v
            JOIN gene_panel g ON v.gene = g.gene
            WHERE v.pathogenicity.actionable = true
              AND g.panel_tier <= 2
            """,
            store=True,
        )

        # Downstream ops (put computed columns on dosing_recs op-output Table to avoid Bug #14
        # where computed columns on a stored SQL view fail with 'offsets out of order' after edits)
        cohort_val = cohort_op(high_impact)
        dosing_tbl = p.table(
            "dosing_recs",
            dosing_op(
                high_impact._id,
                high_impact.gene,
                high_impact.pos,
                high_impact.alt,
                high_impact.hgvs_key,
                high_impact.consequence_class,
                high_impact.path_score,
                high_impact.gene_risk,
            ),
        )
        dosing_tbl["clinvar"] = clinvar_op(dosing_tbl._id, dosing_tbl.alt, dosing_tbl.hgvs_key, state_dir)
        dosing_tbl["domain"] = domain_op(dosing_tbl.pos, dosing_tbl.gene, dosing_tbl.priority)
        burden_tbl = p.table("gene_burden", burden_op(dosing_tbl))

        # ── Phase 1: Cold full run (with deliberate transient + permanent failures) ──
        t0 = time.perf_counter()
        j1 = p.run(
            variants,
            gene_panel,
            drug_rules,
            gene_summary,
            high_impact,
            name="p1_cold_stage_a",
        ).wait(300)
        assert j1.status == "partial", f"Expected partial due to injected bad depth rows, got {j1.status}"
        j1b = p.run(
            cohort_val,
            dosing_tbl,
            burden_tbl,
            name="p1_cold_stage_b",
        ).wait(300)
        dt1 = time.perf_counter() - t0
        assert j1b.status == "succeeded", f"Expected Stage B succeeded after transient retries, got {j1b.status}"

        # Unstored view joining dosing_recs with drug_rules (registered once dosing_recs schema exists)
        patient_report = p.view(
            "patient_report",
            """
            SELECT
                r._id || ':' || d._id AS _id,
                r.variant_id AS variant_id,
                r.gene AS gene,
                d.drug_name AS drug_name,
                d.dose_factor AS dose_factor,
                d.severity AS severity,
                r.priority AS priority,
                r.evidence_stars AS evidence_stars
            FROM dosing_recs r
            JOIN drug_rules d
              ON r.gene = d.gene AND r.consequence_class = d.consequence_class
            """,
            store=False,
        )

        errs1 = p.sql(
            "SELECT op, COUNT(*) AS n FROM fg.errors WHERE job IN (:j1, :j2) GROUP BY op ORDER BY op",
            {"j1": j1.id, "j2": j1b.id},
        ).to_pylist()
        err_map = {r["op"]: r["n"] for r in errs1}
        print("  Phase 1 errors:", err_map)
        assert err_map.get("qc_metrics") == 4, f"Expected 4 qc_metrics errors, got {err_map}"
        assert err_map.get("drug_severity") == 2, f"Expected 2 drug_severity errors, got {err_map}"

        cand_cnt = p.sql("SELECT COUNT(*) AS n FROM high_impact_candidates").to_pylist()[0]["n"]
        dosing_cnt = p.sql("SELECT COUNT(*) AS n FROM dosing_recs").to_pylist()[0]["n"]
        burden_cnt = p.sql("SELECT COUNT(*) AS n FROM gene_burden").to_pylist()[0]["n"]
        report_cnt = p.sql("SELECT COUNT(*) AS n FROM patient_report").to_pylist()[0]["n"]
        cohort_res = p.get(cohort_val)
        assert cohort_res["total_candidates"] == cand_cnt
        assert dosing_cnt >= cand_cnt - 3  # 3 POISON rows failed clinvar_enrich
        assert burden_cnt > 0
        assert report_cnt > 0
        timer.record(
            "Phase 1: Cold full run (25k -> partial)",
            dt1,
            f"cands={cand_cnt} recs={dosing_cnt} burden={burden_cnt} report={report_cnt}",
        )

        # Inspect fg.calls breakdown for Phase 1
        calls1 = p.sql(
            """
            SELECT op, SUM(rows_in) AS r_in, SUM(rows_out) AS r_out, SUM(rows_cached) AS r_cached,
                   ROUND(SUM(COALESCE(worker_s, 0)), 3) AS worker_s,
                   ROUND(SUM(COALESCE(wait_s, 0)), 3) AS wait_s,
                   ROUND(SUM(COALESCE(transfer_s, 0)), 3) AS transfer_s
            FROM fg.calls WHERE job IN (:j1, :j2) GROUP BY op ORDER BY worker_s DESC
            """,
            {"j1": j1.id, "j2": j1b.id},
        ).to_pylist()
        print("  Phase 1 per-op calls summary:")
        for c in calls1:
            print(f"    {c['op']:<25s} in={c['r_in']} out={c['r_out']} cached={c['r_cached']} worker={c['worker_s']}s wait={c['wait_s']}s xfer={c['transfer_s']}s")

        # ── Phase 2: Fix bad rows + append 5k + update 200 + delete 100 ──────
        # (Note: warm rerunning a stored view with still-failing async rows hits Bug #14:
        # 'cell run clinvar: offsets out of order' / duplicate retries; we test full warm
        # cache hits right after fixing the 7 bad rows!)
        t0 = time.perf_counter()
        # Fix 4 bad-depth rows
        for bad_idx in (10, 500, 12345, 24000):
            variants.update(f"var_{bad_idx:06d}", depth=65, alt_reads=32)
        # Fix 2 bad drug_rules rows
        for bad_rule in (5, 25):
            drug_rules.update(f"rule_{bad_rule:03d}", dose_factor=0.5)
        # Update 200 normal rows
        for u_idx in range(3000, 3200):
            variants.update(f"var_{u_idx:06d}", qual=88.5, depth=95)
        # Delete 100 rows
        for d_idx in range(4000, 4100):
            variants.delete(f"var_{d_idx:06d}")
        # Append 5,000 new variants
        variants.append(make_variants(25_000, 5_000, seed=99, inject_bad=False))
        dt_mut = time.perf_counter() - t0
        timer.record("Phase 2a: Fix 7 + update 200 + del 100 + append 5k", dt_mut)

        t0 = time.perf_counter()
        j3 = p.run(
            variants,
            gene_panel,
            drug_rules,
            gene_summary,
            high_impact,
            name="p1_incremental_stage_a",
        ).wait(300)
        assert j3.status == "succeeded", f"Expected succeeded after fixing bad rows, got {j3.status}"
        j3b = p.run(cohort_val, dosing_tbl, burden_tbl, name="p1_incremental_stage_b").wait(300)
        dt3 = time.perf_counter() - t0
        if j3b.status != "succeeded":
            print("  DEBUG var_000100 in variants:", p.sql("SELECT _id, alt FROM variants WHERE _id = 'var_000100'").to_pylist())
            print("  DEBUG var_000100 in high_impact:", p.sql("SELECT _id, alt FROM high_impact_candidates WHERE _id = 'var_000100'").to_pylist())
            print("  DEBUG var_000100 in dosing_recs:", p.sql("SELECT _id, alt FROM dosing_recs WHERE _id = 'var_000100_rec0'").to_pylist())
        assert j3b.status == "succeeded", f"Incremental stage B failed: {j3b.status}"
        v_cnt = p.sql("SELECT COUNT(*) AS n FROM variants").to_pylist()[0]["n"]
        assert v_cnt == 29_900, f"Expected 29900 variants (25000+5000-100), got {v_cnt}"
        prog3 = {r["op"]: r for r in j3.progress().to_pylist()}
        print(
            "  Phase 2 progress: parse_hgvs=",
            prog3["parse_hgvs"],
            "qc_metrics=",
            prog3["qc_metrics"],
        )
        assert prog3["parse_hgvs"]["done"] <= 5_010, f"Unexpected recompute in parse_hgvs: {prog3['parse_hgvs']}"
        assert prog3["qc_metrics"]["done"] <= 5_210, f"Unexpected recompute in qc_metrics: {prog3['qc_metrics']}"
        timer.record(
            "Phase 2b: Incremental rerun (29.9k total)",
            dt3,
            f"parse_done={prog3['parse_hgvs']['done']} qc_done={prog3['qc_metrics']['done']}",
        )

        # ── Phase 3: Clean 29.9k warm rerun -> 100% cache hit ─────────────────
        t0 = time.perf_counter()
        j3_warm = p.run(
            variants,
            gene_panel,
            drug_rules,
            gene_summary,
            high_impact,
            name="p1_clean_warm_a",
        ).wait(300)
        assert j3_warm.status == "succeeded"
        j3_warm_b = p.run(cohort_val, dosing_tbl, burden_tbl, name="p1_clean_warm_b").wait(300)
        dt3_warm = time.perf_counter() - t0
        assert j3_warm_b.status == "succeeded"
        prog3w = {r["op"]: r for r in j3_warm.progress().to_pylist()}
        assert prog3w["parse_hgvs"]["done"] == 0
        assert prog3w["pathogenicity_model"]["done"] == 0
        timer.record(
            "Phase 3: Clean 29.9k full warm hit",
            dt3_warm,
            f"parse_cached={prog3w['parse_hgvs']['cached']} path_cached={prog3w['pathogenicity_model']['cached']}",
        )

        # ── Phase 4: Schema evolution (column rename, del column, add new computed column) ──
        t0 = time.perf_counter()
        variants.rename("rarity", "af_rarity")
        # Also rename editable input column on drug_rules (not used by existing view SQL? wait: drug_rules.dose_factor is used by patient_report, so rename recommendation -> clinical_note)
        drug_rules.rename("recommendation", "clinical_note")
        # Add a new computed column using renamed column
        comp_op = fg.op(compute_composite_priority, name="composite_priority", batch=fg.Batch(max_items=512))
        variants["composite_priority"] = comp_op(variants.pathogenicity.score, variants.af_rarity)
        # Re-bind pathogenicity to af_rarity so local recipe references renamed column cleanly
        variants["pathogenicity"] = path_op(variants.qc, variants.cons, variants.af_rarity)

        j4 = p.run(variants.composite_priority, variants.pathogenicity, name="p1_schema_evolve").wait(300)
        dt4 = time.perf_counter() - t0
        assert j4.status == "succeeded", f"Schema evolution job failed: {j4.status}"
        prog4 = {r["op"]: r for r in j4.progress().to_pylist()}
        # Pathogenicity inputs are identical values -> should be cached!
        assert prog4["pathogenicity_model"]["done"] == 0, f"Expected rename to preserve cache, got {prog4['pathogenicity_model']}"
        assert prog4["composite_priority"]["done"] == 29_900
        # Drop the newly added column via del (note: Bug #16 - fg.recipes still shows current=true)
        del variants["composite_priority"]
        cols_after_del = p.sql("SELECT columns FROM fg.tables WHERE name = 'variants'").to_pylist()[0]["columns"]
        col_names = {c["name"] for c in cols_after_del}
        assert "af_rarity" in col_names and "rarity" not in col_names
        cur_recipes = {
            r["column"]
            for r in p.sql("SELECT column FROM fg.recipes WHERE table_name = 'variants' AND current = true").to_pylist()
        }
        print("  Phase 4 recipes after del composite_priority:", sorted(cur_recipes))
        timer.record(
            "Phase 4: Schema evolution (rename+add+del)",
            dt4,
            f"path_cached_after_rename={prog4['pathogenicity_model']['cached']}",
        )

        # ── Phase 5: WIP function overwrite in-place + stale read refusal ─────
        # Overwrite pathogenicity_model with shifted bias -> new op key
        path_op_v2 = fg.op(
            PathogenicityScorer,
            name="pathogenicity_model",
            init={"version_bias": 0.05},
            batch=fg.Batch(max_items=256),
        )
        variants["pathogenicity"] = path_op_v2(variants.qc, variants.cons, variants.af_rarity)

        # Verify stale-read refusal if we try to run a downstream Python op reading variants.pathogenicity
        # without listing variants.pathogenicity (also note: p.run(high_impact) view did NOT refuse — Bug #17!)
        stale_check_op = fg.op(compute_composite_priority, name="stale_check_priority", batch=fg.Batch(max_items=512))
        variants["stale_check"] = stale_check_op(variants.pathogenicity.score, variants.af_rarity)
        stale_refused = False
        try:
            p.run(variants.stale_check, name="p1_should_refuse_stale").wait(60)
        except Exception as exc:
            stale_refused = "changed" in str(exc).lower() or "stale" in str(exc).lower() or "pathogenicity" in str(exc).lower()
            print(f"  Phase 5 stale read properly refused: {type(exc).__name__}: {exc}")
        assert stale_refused, "Expected planner to refuse running downstream with stale modified upstream column!"
        del variants["stale_check"]

        # Now run upstream + downstream with overwritten op
        t0 = time.perf_counter()
        j5 = p.run(
            variants.pathogenicity,
            gene_summary,
            high_impact,
            name="p1_overwrite_stage_a",
        ).wait(300)
        assert j5.status == "succeeded", f"Overwrite run stage A failed: {j5.status}"
        j5b = p.run(cohort_val, dosing_tbl, burden_tbl, name="p1_overwrite_stage_b").wait(300)
        dt5 = time.perf_counter() - t0
        assert j5b.status == "succeeded", f"Overwrite run stage B failed: {j5b.status}"
        cand_cnt_v2 = p.sql("SELECT COUNT(*) AS n FROM high_impact_candidates").to_pylist()[0]["n"]
        assert cand_cnt_v2 > cand_cnt, f"Positive version_bias should increase actionable candidates ({cand_cnt_v2} vs {cand_cnt})"
        timer.record(
            "Phase 5: WIP op overwrite + downstream recompute",
            dt5,
            f"cands: {cand_cnt} -> {cand_cnt_v2}",
        )

        # ── Phase 6: Ad-hoc single-use .sql (incl. FOR VERSION AS OF) & single-use op ──
        t0 = time.perf_counter()
        # Time-travel query against job j1 vs latest
        old_cands = p.sql(
            f"SELECT COUNT(*) AS n FROM high_impact_candidates FOR VERSION AS OF '{j1.id}'"
        ).to_pylist()[0]["n"]
        assert old_cands == cand_cnt, f"Time travel mismatch: {old_cands} vs {cand_cnt}"

        # Ad-hoc SQL join + window query
        top_genes = p.sql(
            """
            SELECT gs.gene, gs.variant_count, gs.actionable_count, gp.pathway,
                   RANK() OVER (PARTITION BY gp.pathway ORDER BY gs.actionable_count DESC) AS pw_rank
            FROM gene_summary gs
            JOIN gene_panel gp ON gs.gene = gp.gene
            ORDER BY gs.actionable_count DESC, gs.gene ASC
            LIMIT 10
            """
        ).to_pylist()
        assert len(top_genes) == 10

        # Single-use ad-hoc op on dosing_recs
        brief_op = fg.op(clinical_brief_adhoc, name="clinical_brief_adhoc")
        dosing_tbl["brief"] = brief_op(dosing_tbl.gene, dosing_tbl.priority, dosing_tbl.domain.ddg_kcal)
        j6 = p.run(dosing_tbl.brief, name="p1_adhoc_brief").wait(120)
        assert j6.status == "succeeded"
        sample_briefs = p.sql("SELECT _id, brief FROM dosing_recs ORDER BY priority DESC LIMIT 5").to_pylist()
        assert len(sample_briefs) == 5 and all(b["brief"].startswith("[") for b in sample_briefs)

        # Verify system tables are coherent
        sys_tables = p.sql("SELECT name, kind, rows FROM fg.tables ORDER BY name").to_pylist()
        sys_ops = p.sql("SELECT name, current FROM fg.ops WHERE current = true ORDER BY name").to_pylist()
        sys_edges = p.sql("SELECT upstream, downstream, op FROM fg.edges WHERE job = :j", {"j": j5.id}).to_pylist()
        assert len(sys_tables) >= 7
        assert len(sys_ops) >= 12
        assert len(sys_edges) > 0
        dt6 = time.perf_counter() - t0
        timer.record(
            "Phase 6: Ad-hoc SQL, time-travel, single-use op",
            dt6,
            f"old_cands={old_cands} current_ops={len(sys_ops)}",
        )

        print("\n=== Pipeline 1 Summary ===")
        for label, dt, note in timer.timings:
            print(f"  {label:<50s} {dt:7.3f}s  {note}")
        print("PIPELINE 1 PASSED ALL ASSERTIONS!")


if __name__ == "__main__":
    run_pipeline()
