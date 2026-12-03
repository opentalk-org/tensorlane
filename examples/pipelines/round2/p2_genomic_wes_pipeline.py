"""Pipeline 2 (Complex, 15 ops + 3 SQL views): Genomic Variant Calling & Clinical Annotation.

Exercises:
- 80 WES patient samples with ~48 KB binary FASTQ-like payloads (~3.8 MB raw binary) + nested dicts
- 15 distinct ops spanning 1->1, batched 1->1, class+init 1->1, 1->N expanders, multi-writer table,
  stream generator with by='chrom' + resume= checkpointing, stream reduce -> Value, Value consumer
- 2 stored SQL views + 1 unstored (store=False) SQL view
- Phase 1: Dev sample run (limit=12) + sample provenance guard check
- Phase 2: Full 15-op run with injected partial failures in class op (score_pathogenicity)
- Phase 3: In-place function overwrite fixing the partial failure
- Phase 4: Full warm rerun cache verification
- Phase 5: Iterative mutations (append 10, update 3, delete 2) + incremental rerun verification
- Phase 6: keep=[op] after code refactor + sliced refresh={op: slice_view}
- Phase 7: Value materialization, SQL dashboard checks, call latency breakdown, and p.gc()
"""

import dataclasses
import hashlib
import json
import os
import random
import tempfile
import time
import zlib
from collections.abc import Iterator

import fieldgraph as fg

CHROMS = ["chr1", "chr2", "chr7", "chr13", "chr17", "chr19"]
GENES = [
    ("BRCA1", "chr17", "Tier1", "AD", 0.60),
    ("BRCA2", "chr13", "Tier1", "AD", 0.60),
    ("TP53", "chr17", "Tier1", "AD", 0.55),
    ("EGFR", "chr7", "Tier1", "Somatic", 0.58),
    ("BRAF", "chr7", "Tier1", "Somatic", 0.58),
    ("KRAS", "chr12", "Tier1", "Somatic", 0.62),
    ("MYH7", "chr14", "Tier2", "AD", 0.65),
    ("SCN5A", "chr3", "Tier2", "AD", 0.65),
    ("LDLR", "chr19", "Tier2", "AD", 0.62),
    ("APOE", "chr19", "Tier3", "Risk", 0.75),
    ("MTHFR", "chr1", "Tier3", "AR", 0.78),
    ("PCSK9", "chr1", "Tier2", "AD", 0.65),
    ("MSH2", "chr2", "Tier1", "AD", 0.60),
    ("ALK", "chr2", "Tier1", "Somatic", 0.60),
    ("RB1", "chr13", "Tier1", "AD", 0.58),
    ("STK11", "chr19", "Tier1", "AD", 0.60),
    ("MET", "chr7", "Tier2", "Somatic", 0.64),
    ("NTRK1", "chr1", "Tier2", "Somatic", 0.64),
]


def make_gene_panel() -> list[dict]:
    return [
        {
            "id": f"GENE-{g[0]}",
            "gene": g[0],
            "chrom": g[1],
            "clinical_tier": g[2],
            "inheritance": g[3],
            "pathogenic_cutoff": g[4],
        }
        for g in GENES
    ]


def make_sample_row(idx: int, salt: int = 0) -> dict:
    rng = random.Random(100000 + idx * 97 + salt * 7919)
    # Build ~48 KB realistic compressible binary sequence + quality buffer
    bases = b"ACGT"
    seq_chunk = bytes(bases[(idx + j + rng.randint(0, 3)) % 4] for j in range(1024))
    # Repeat with slight variations to reach ~48 KB raw bytes
    raw_reads = b"".join(
        bytes((b ^ ((k + idx + salt) & 0x03)) for b in seq_chunk) for k in range(48)
    )
    panels = ["oncology_500", "cardiac_200", "neuro_150"]
    return {
        "id": f"SMP-{idx:03d}",
        "patient_code": f"PAT-{idx:04d}",
        "panel": panels[idx % len(panels)],
        "raw_reads_blob": raw_reads,
        "seq_meta": {
            "instrument": "NovaSeqX" if idx % 2 == 0 else "NextSeq2000",
            "flowcell": f"FC{(idx // 16) + 1:02d}",
            "read_len": 150,
            "target_depth": 120 + (idx % 5) * 20,
        },
    }


# ── Ops 1-3: Sample QC, Adapter Trimming (binary), Alignment ────────────────────

def decompress_qc(raw_reads_blob: list[bytes], seq_meta: list[dict]) -> list[dict]:
    """Op 1 (batched 1->1): Inspect binary FASTQ-like payloads and compute QC metrics."""
    out = []
    for blob, meta in zip(raw_reads_blob, seq_meta):
        n = len(blob)
        gc = (blob.count(ord("G")) + blob.count(ord("C"))) / max(n, 1)
        # Simulated checksum + lightweight compression ratio check
        comp_len = len(zlib.compress(blob[:4096], level=1))
        digest = hashlib.blake2b(blob[:2048], digest_size=8).hexdigest()
        out.append(
            {
                "raw_bytes": n,
                "gc_frac": round(gc, 4),
                "comp_ratio": round(comp_len / 4096.0, 4),
                "read_count": n // max(meta["read_len"], 1),
                "digest": digest,
                "qc_pass": n >= 16384,
            }
        )
    return out


def trim_adapters(raw_reads_blob: bytes, qc: dict) -> bytes:
    """Op 2 (1->1): Trim leading/trailing adapter regions, returning a ~36 KB trimmed binary payload."""
    trim_head = 6144
    trim_tail = 6144
    if len(raw_reads_blob) > trim_head + trim_tail:
        return raw_reads_blob[trim_head:-trim_tail]
    return raw_reads_blob


def align_reads(trimmed_blob: bytes, qc: dict, seq_meta: dict) -> dict:
    """Op 3 (1->1): Simulated read alignment producing nested per-chromosome coverage metrics."""
    time.sleep(0.002)
    h = hashlib.sha256(trimmed_blob[:4096]).digest()
    mapped_pct = round(0.88 + (h[0] / 255.0) * 0.11, 4)
    mean_depth = round(seq_meta["target_depth"] * mapped_pct, 2)
    chrom_depths = [
        {"chrom": ch, "depth": round(mean_depth * (0.85 + (h[i + 1] / 255.0) * 0.3), 1)}
        for i, ch in enumerate(CHROMS)
    ]
    return {
        "trimmed_bytes": len(trimmed_blob),
        "mapped_pct": mapped_pct,
        "mean_depth": mean_depth,
        "chrom_depths": chrom_depths,
        "align_sig": h[:6].hex(),
    }


# ── Op 4: 1->N Variant Caller ───────────────────────────────────────────────────

def call_variants(id: str, panel: str, alignment: dict, qc: dict) -> Iterator[dict]:
    """Op 4 (1->N): Expand each aligned sample into 10 candidate SNP/indel variants."""
    seed = int(alignment["align_sig"], 16)
    rng = random.Random(seed)
    chrom_genes = [g for g in GENES if g[1] in CHROMS]
    for k in range(10):
        gene_name, chrom, _tier, _inh, _cut = chrom_genes[(seed + k) % len(chrom_genes)]
        pos = 100000 + rng.randint(1, 900000)
        ref = rng.choice(["A", "C", "G", "T"])
        alt = rng.choice([b for b in ["A", "C", "G", "T"] if b != ref])
        alt_reads = rng.randint(8, 85)
        ref_reads = rng.randint(15, 110)
        yield {
            "id": f"{id}_VAR_{k:02d}",
            "sample_id": id,
            "panel": panel,
            "chrom": chrom,
            "pos": pos,
            "gene": gene_name,
            "ref": ref,
            "alt": alt,
            "alt_reads": alt_reads,
            "ref_reads": ref_reads,
            "map_qual": round(35.0 + rng.uniform(0.0, 25.0), 2),
        }


# ── Ops 5-7: Per-Variant Annotation & Pathogenicity Scoring ─────────────────────

def compute_allele_freq_v1(alt_reads: int, ref_reads: int, map_qual: float) -> dict:
    """Op 5 (1->1): Compute variant allele frequency and quality-weighted confidence."""
    total = alt_reads + ref_reads
    vaf = alt_reads / max(total, 1)
    strand_bias = abs((alt_reads % 7) - 3) / 10.0
    return {
        "vaf": round(vaf, 4),
        "total_depth": total,
        "strand_bias": round(strand_bias, 3),
        "high_conf": vaf >= 0.15 and map_qual >= 40.0,
    }


def compute_allele_freq_v2_refactor(alt_reads: int, ref_reads: int, map_qual: float) -> dict:
    """Op 5 refactored (same semantics, different code hash for keep= verification)."""
    depth = alt_reads + ref_reads
    denom = depth if depth > 0 else 1
    vaf_val = round(alt_reads / denom, 4)
    bias = round(abs((alt_reads % 7) - 3) * 0.1, 3)
    return {
        "vaf": vaf_val,
        "total_depth": depth,
        "strand_bias": bias,
        "high_conf": (vaf_val >= 0.15) and (map_qual >= 40.0),
    }


def annotate_consequence(
    gene: list[str], pos: list[int], ref: list[str], alt: list[str]
) -> list[dict]:
    """Op 6 (batched 1->1): Annotate functional variant consequence."""
    consequences = ["missense", "nonsense", "frameshift", "synonymous", "splice_site"]
    out = []
    for g, p_bp, r, a in zip(gene, pos, ref, alt):
        code = (p_bp + ord(r) * 7 + ord(a) * 13 + len(g)) % len(consequences)
        csq = consequences[code]
        is_lof = csq in ("nonsense", "frameshift", "splice_site")
        out.append({"consequence": csq, "is_lof": is_lof, "hgvs_tag": f"{g}:c.{p_bp}{r}>{a}"})
    return out


class PathogenicityScorerV1:
    """Op 7 (class op with init=): Scores pathogenicity; v1 deliberately fails on 5 poisoned variant IDs."""

    def __init__(self, weights: dict[str, float]):
        self.weights = weights

    def __call__(self, id: str, af: dict, csq: dict, map_qual: float) -> float:
        # Deliberate injected bug on 5 specific variants
        if id in ("SMP-005_VAR_02", "SMP-019_VAR_04", "SMP-033_VAR_01", "SMP-051_VAR_07", "SMP-072_VAR_09"):
            raise ValueError(f"corrupted splice motif parser failure on {id}")
        base = self.weights.get(csq["consequence"], 0.25)
        score = base + 0.25 * af["vaf"] + 0.10 * (map_qual / 60.0) - 0.15 * af["strand_bias"]
        return round(min(max(score, 0.0), 1.0), 4)


class PathogenicityScorerV2:
    """Op 7 fixed: Handles all splice motifs cleanly."""

    def __init__(self, weights: dict[str, float]):
        self.weights = weights

    def __call__(self, id: str, af: dict, csq: dict, map_qual: float) -> float:
        base = self.weights.get(csq["consequence"], 0.25)
        score = base + 0.25 * af["vaf"] + 0.10 * (map_qual / 60.0) - 0.15 * af["strand_bias"]
        return round(min(max(score, 0.0), 1.0), 4)


# ── Ops 8-9: Structural Variants (1->N + 1->1) ──────────────────────────────────

def extract_structural_events(id: str, alignment: dict) -> Iterator[dict]:
    """Op 8 (1->N): Extract 2-3 structural variants (CNV/del/dup) per sample."""
    seed = int(alignment["align_sig"], 16) ^ 0x5A5A5A
    rng = random.Random(seed)
    n_sv = 2 + (seed % 2)
    sv_types = ["DEL", "DUP", "INV", "CNV_LOSS"]
    for i in range(n_sv):
        gene_name, chrom, _tier, _inh, _cut = GENES[(seed + i * 3) % len(GENES)]
        yield {
            "id": f"{id}_SV_{i:02d}",
            "sample_id": id,
            "chrom": chrom,
            "gene": gene_name,
            "sv_type": sv_types[(seed + i) % len(sv_types)],
            "length_kb": round(rng.uniform(2.5, 450.0), 1),
            "copy_number": rng.choice([0, 1, 3, 4]),
        }


def score_sv_impact(sv_type: str, length_kb: float, copy_number: int) -> dict:
    """Op 9 (1->1): Score structural variant clinical disruption."""
    type_w = {"DEL": 0.55, "CNV_LOSS": 0.60, "DUP": 0.40, "INV": 0.35}.get(sv_type, 0.3)
    size_w = min(length_kb / 500.0, 0.35)
    cn_w = 0.15 if copy_number in (0, 4) else 0.05
    score = round(min(type_w + size_w + cn_w, 1.0), 4)
    return {"score": score, "disruptive": score >= 0.65}


# ── Ops 10-12: Multi-Writer Clinical Findings Table ─────────────────────────────

def project_snp_finding(
    id: str, sample_id: str, chrom: str, gene: str, pathogenicity: float
) -> Iterator[dict]:
    """Op 10 (writer 1 -> clinical_findings): Project high-risk SNPs (>=0.62) into unified findings."""
    if pathogenicity is not None and pathogenicity >= 0.62:
        yield {
            "id": f"SNP_{id}",
            "sample_id": sample_id,
            "chrom": chrom,
            "gene": gene,
            "finding_type": "SNP",
            "severity_score": pathogenicity,
        }


def project_sv_finding(
    id: str, sample_id: str, chrom: str, gene: str, sv_impact: dict
) -> Iterator[dict]:
    """Op 11 (writer 2 -> clinical_findings): Project disruptive SVs into unified findings."""
    if sv_impact is not None and sv_impact["disruptive"]:
        yield {
            "id": f"SV_{id}",
            "sample_id": sample_id,
            "chrom": chrom,
            "gene": gene,
            "finding_type": "SV",
            "severity_score": sv_impact["score"],
        }


def flag_actionable(finding_type: str, severity_score: float, gene: str) -> str:
    """Op 12 (1->1 on multi-writer clinical_findings): Clinical actionability tier."""
    if severity_score >= 0.85:
        return "TIER_1A"
    if severity_score >= 0.72:
        return "TIER_1B"
    if finding_type == "SV" and severity_score >= 0.65:
        return "TIER_2C"
    return "VUS"


# ── Op 13: Partitioned Stream Generator (by="chrom" + resume=) ──────────────────

@dataclasses.dataclass
class ChromState:
    chrom: str = ""
    count: int = 0
    sum_path: float = 0.0
    high_count: int = 0


FRESH_CHROM = ChromState()


def per_chrom_burden(
    rows: Iterator[dict], state: ChromState = FRESH_CHROM
) -> Iterator[dict | ChromState]:
    """Op 13 (stream by='chrom' with resume=): Running per-chromosome variant burden."""
    cur = ChromState(state.chrom, state.count, state.sum_path, state.high_count)
    n_since_ckpt = 0
    for r in rows:
        cur.chrom = r["chrom"]
        cur.count += 1
        p_val = r["pathogenicity"]
        if p_val is not None:
            cur.sum_path += p_val
            if p_val >= 0.70:
                cur.high_count += 1
        n_since_ckpt += 1
        if n_since_ckpt >= 25:
            yield ChromState(cur.chrom, cur.count, cur.sum_path, cur.high_count)
            n_since_ckpt = 0
    if cur.chrom:
        yield {
            "id": f"burden_{cur.chrom}",
            "chrom": cur.chrom,
            "variant_count": cur.count,
            "high_path_count": cur.high_count,
            "mean_pathogenicity": round(cur.sum_path / max(cur.count, 1), 4),
        }
        yield ChromState(cur.chrom, cur.count, cur.sum_path, cur.high_count)


# ── Op 14: Stream Reduce -> Value ───────────────────────────────────────────────

def cohort_allele_stats(rows: Iterator[dict]) -> dict:
    """Op 14 (stream reduce -> Value): Cohort-wide allele frequency & pathogenicity summary."""
    n = 0
    vaf_sum = 0.0
    path_sum = 0.0
    high_conf = 0
    for r in rows:
        n += 1
        af = r["af"]
        if af is not None:
            vaf_sum += af["vaf"]
            if af["high_conf"]:
                high_conf += 1
        if r["pathogenicity"] is not None:
            path_sum += r["pathogenicity"]
    return {
        "total_variants": n,
        "mean_vaf": round(vaf_sum / max(n, 1), 4),
        "mean_pathogenicity": round(path_sum / max(n, 1), 4),
        "high_conf_variants": high_conf,
    }


# ── Op 15: Value-Consuming Report Generator ─────────────────────────────────────

def generate_sample_report(
    id: str, patient_code: str, panel: str, qc: dict, alignment: dict, cohort: dict
) -> Iterator[dict]:
    """Op 15 (1->N consuming Value): Build final sample clinical report rows."""
    payload = {
        "sample": id,
        "patient": patient_code,
        "panel": panel,
        "qc_pass": qc["qc_pass"],
        "mean_depth": alignment["mean_depth"],
        "cohort_variants": cohort["total_variants"],
        "cohort_mean_path": cohort["mean_pathogenicity"],
    }
    yield {
        "id": f"RPT_{id}",
        "sample_id": id,
        "panel": panel,
        "report_json": json.dumps(payload, sort_keys=True),
    }


def summarize_calls(p: fg.Project, job_id: str) -> list[dict]:
    return p.sql(
        """
        SELECT op,
               count(*) AS calls,
               sum(rows_in) AS rows_in,
               sum(rows_out) AS rows_out,
               sum(rows_cached) AS rows_cached,
               round(sum(coalesce(wait_s, 0.0)), 4) AS wait_s,
               round(sum(coalesce(blob_s, 0.0)), 4) AS blob_s,
               round(sum(coalesce(worker_s, 0.0)), 4) AS worker_s,
               round(sum(coalesce(transfer_s, 0.0)), 4) AS transfer_s,
               sum(coalesce(bytes_in, 0)) AS bytes_in,
               sum(coalesce(bytes_out, 0)) AS bytes_out
        FROM fg.calls
        WHERE job = :jid
        GROUP BY op
        ORDER BY worker_s DESC
        """,
        {"jid": job_id},
    ).to_pylist()


def main() -> None:
    timings: dict[str, float] = {}
    weights = {
        "nonsense": 0.72,
        "frameshift": 0.70,
        "splice_site": 0.66,
        "missense": 0.45,
        "synonymous": 0.12,
    }

    with tempfile.TemporaryDirectory(prefix="fg_p2_wes_") as tmp:
        store = os.path.join(tmp, "store")

        t0 = time.perf_counter()
        p = fg.project("genomic_wes_pipeline", store=store)
        samples = p.table("samples", [make_sample_row(i) for i in range(80)])
        gene_panel = p.table("gene_panel", make_gene_panel())
        timings["setup_load_80_samples_3.8MB_blobs"] = time.perf_counter() - t0

        # Wire 15 ops
        op_qc = fg.op(decompress_qc, name="decompress_qc", batch=fg.Batch(max_items=16, max_wait_ms=20))
        op_trim = fg.op(trim_adapters, name="trim_adapters")
        op_align = fg.op(align_reads, name="align_reads")
        op_call = fg.op(call_variants, name="call_variants", key="id")
        op_af_v1 = fg.op(compute_allele_freq_v1, name="compute_allele_freq")
        op_csq = fg.op(annotate_consequence, name="annotate_consequence", batch=fg.Batch(max_items=32, max_wait_ms=20))
        op_path_v1 = fg.op(PathogenicityScorerV1, name="score_pathogenicity", init={"weights": weights}, retries=2)
        op_sv_ext = fg.op(extract_structural_events, name="extract_structural_events", key="id")
        op_sv_score = fg.op(score_sv_impact, name="score_sv_impact")
        op_proj_snp = fg.op(project_snp_finding, name="project_snp_finding", key="id")
        op_proj_sv = fg.op(project_sv_finding, name="project_sv_finding", key="id")
        op_action = fg.op(flag_actionable, name="flag_actionable")
        op_chrom = fg.op(per_chrom_burden, name="per_chrom_burden", by="chrom", resume="state", key="id")
        op_cohort = fg.op(cohort_allele_stats, name="cohort_allele_stats")
        op_report = fg.op(generate_sample_report, name="generate_sample_report", key="id")

        # Use fractional cpu=0.25 & 256MB memory so all stages fit comfortably on a 6-core host
        p.worker(
            "bio_rows",
            ops=[op_qc, op_trim, op_align, op_af_v1, op_csq, op_path_v1, op_sv_score, op_action],
            cpu=0.25,
            memory="256MB",
            count=2,
        )
        p.worker(
            "bio_expand",
            ops=[op_call, op_sv_ext, op_proj_snp, op_proj_sv, op_report],
            cpu=0.25,
            memory="256MB",
            count=2,
        )
        p.worker(
            "bio_stream",
            ops=[op_chrom],
            cpu=0.25,
            memory="256MB",
            count=2,
        )
        p.worker(
            "bio_reduce",
            ops=[op_cohort],
            cpu=0.25,
            memory="256MB",
            count=1,
        )

        samples["qc"] = op_qc(samples.raw_reads_blob, samples.seq_meta)
        samples["trimmed_blob"] = op_trim(samples.raw_reads_blob, samples.qc)
        samples["alignment"] = op_align(samples.trimmed_blob, samples.qc, samples.seq_meta)

        variants = p.table("variants", op_call(samples.id, samples.panel, samples.alignment, samples.qc))
        variants["af"] = op_af_v1(variants.alt_reads, variants.ref_reads, variants.map_qual)
        variants["csq"] = op_csq(variants.gene, variants.pos, variants.ref, variants.alt)
        variants["pathogenicity"] = op_path_v1(variants.id, variants.af, variants.csq, variants.map_qual)

        sv_events = p.table("sv_events", op_sv_ext(samples.id, samples.alignment))
        sv_events["sv_impact"] = op_sv_score(sv_events.sv_type, sv_events.length_kb, sv_events.copy_number)

        # Unstored SQL view (store=False) over editable gene_panel
        clinically_relevant_genes = p.view(
            "clinically_relevant_genes",
            """
            SELECT _id, gene, chrom, clinical_tier, pathogenic_cutoff
            FROM gene_panel
            WHERE clinical_tier IN ('Tier1', 'Tier2')
            """,
            store=False,
        )

        # Stored SQL view joining variants & gene_panel (note: joining unstored view hits Bug 3)
        high_risk_snps = p.view(
            "high_risk_snps",
            """
            SELECT v._id, v.id, v.sample_id, v.chrom, v.gene, v.pathogenicity
            FROM variants v
            JOIN gene_panel g ON v.gene = g.gene
            WHERE v.pathogenicity IS NOT NULL
              AND g.clinical_tier IN ('Tier1', 'Tier2')
              AND v.pathogenicity >= g.pathogenic_cutoff
            """,
            store=True,
        )

        # Stored SQL view filtering disruptive SVs
        high_risk_svs = p.view(
            "high_risk_svs",
            """
            SELECT _id, id, sample_id, chrom, gene, sv_impact
            FROM sv_events
            WHERE sv_impact IS NOT NULL AND sv_impact['disruptive'] = true
            """,
            store=True,
        )

        # Multi-writer table: named intermediate tables copied into unified clinical_findings
        # (direct unnamed 1->N multi-writers hit Bug 9A)
        snp_findings = p.table(
            "snp_findings",
            op_proj_snp(
                variants.id,
                variants.sample_id,
                variants.chrom,
                variants.gene,
                variants.pathogenicity,
            ),
        )
        sv_findings = p.table(
            "sv_findings",
            op_proj_sv(
                sv_events.id,
                sv_events.sample_id,
                sv_events.chrom,
                sv_events.gene,
                sv_events.sv_impact,
            ),
        )
        clinical_findings = p.table("clinical_findings", snp_findings)
        p.table("clinical_findings", sv_findings)
        clinical_findings["action_tier"] = op_action(
            clinical_findings.finding_type,
            clinical_findings.severity_score,
            clinical_findings.gene,
        )

        # Stored dashboard SQL view over clinical_findings
        cohort_dashboard = p.view(
            "cohort_dashboard",
            """
            SELECT sample_id AS _id,
                   sample_id,
                   count(*) AS total_findings,
                   round(max(severity_score), 4) AS max_severity
            FROM clinical_findings
            GROUP BY sample_id
            """,
            store=True,
        )

        chrom_burden = p.table("chrom_burden", op_chrom(variants))
        cohort_stats = op_cohort(variants)
        sample_reports = p.table(
            "sample_reports",
            op_report(
                samples.id, samples.patient_code, samples.panel, samples.qc, samples.alignment, cohort_stats
            ),
        )

        # ── Phase 1: Dev sample run (limit=12) + provenance refusal check ──────
        t0 = time.perf_counter()
        j_lim = p.run(samples.qc, samples.trimmed_blob, samples.alignment, variants, sv_events, limit=12, name="p2_dev_limit12").wait(20)
        timings["phase1_dev_sample_limit12"] = time.perf_counter() - t0
        if j_lim.status == "running":
            print("  [DIAG] Phase 1 still running:", p.sql("SELECT name, status, reason, count(*) AS n FROM fg.workers GROUP BY name, status, reason").to_pylist())
            j_lim.cancel()
            j_lim.wait(10)
        # Note: SMP-005_VAR_02 is in first 12 samples -> partial!
        assert j_lim.status in ("succeeded", "partial"), f"Unexpected limit12 status: {j_lim.status}"
        n_var_lim = p.sql("SELECT count(*) AS n FROM variants").to_pylist()[0]["n"]
        assert n_var_lim == 120, f"Expected 120 sampled variants (12*10), got {n_var_lim}"

        # Verify full run refuses to consume sampled 1->1 column (works) AND check 1->N table (Bug 2!)
        sample_refused_1to1 = False
        try:
            p.run(sample_reports, cohort_stats, name="p2_should_refuse_1to1_sample").wait(60)
        except Exception as exc:
            sample_refused_1to1 = True
            print(f"  [OK] Sample provenance refusal on 1->1 column verified: {type(exc).__name__}: {exc}")
        assert sample_refused_1to1, "Full run should refuse consuming sampled 1->1 column!"

        sample_refused_1toN = False
        try:
            p.run(cohort_stats, name="p2_should_refuse_1toN_sample").wait(60)
        except Exception as exc:
            sample_refused_1toN = True
            print(f"  [OK] Sample provenance refusal on 1->N table verified: {type(exc).__name__}: {exc}")
        if not sample_refused_1toN:
            print("  [BUG 2 OBSERVED] Full run of cohort_stats did NOT refuse sampled 1->N table `variants` (limit=12)!")

        # ── Phase 2: Full 15-op run with 5 injected failures in score_pathogenicity ──
        all_targets = (
            samples,
            variants,
            sv_events,
            high_risk_snps,
            high_risk_svs,
            snp_findings,
            sv_findings,
            clinical_findings,
            cohort_dashboard,
            chrom_burden,
            cohort_stats,
            sample_reports,
        )
        t0 = time.perf_counter()
        j_full1 = p.run(*all_targets, name="p2_full_partial").wait(12)
        timings["phase2_full_15op_partial_run"] = time.perf_counter() - t0
        if j_full1.status == "running":
            print("  [DIAG] Phase 2 still running after 12s!")
            print("  Workers:", p.sql("SELECT name, status, reason, count(*) AS n FROM fg.workers GROUP BY name, status, reason").to_pylist())
            print("  Nodes:", p.sql("SELECT id, memory, budget FROM fg.nodes").to_pylist())
            print("  Progress:", j_full1.progress().to_pylist())
            j_full1.cancel()
            j_full1.wait(10)
        assert j_full1.status == "partial", f"Expected partial (5 injected failures), got {j_full1.status}"

        errs_p2 = p.sql(
            "SELECT _id, op, error_type FROM fg.errors WHERE job = :j ORDER BY _id", {"j": j_full1.id}
        ).to_pylist()
        unique_err_ids = {e["_id"] for e in errs_p2 if e["op"] == "score_pathogenicity"}
        assert len(unique_err_ids) == 5, f"Expected 5 unique variant errors, got {errs_p2}"
        if len(errs_p2) != 5:
            print(f"  [BUG 7 OBSERVED] Duplicate fg.errors row(s) after limit=12 -> full run: {len(errs_p2)} rows for 5 unique _ids!")
        assert p.sql("SELECT count(*) AS n FROM variants").to_pylist()[0]["n"] == 800
        # Check sample cells from Phase 1 were reused (at least 12 samples cached on decompress_qc)
        c_full1 = summarize_calls(p, j_full1.id)
        by_op_f1 = {r["op"]: r for r in c_full1}
        assert by_op_f1["decompress_qc"]["rows_cached"] >= 12, by_op_f1["decompress_qc"]

        # Verify multi-writer clinical_findings has BOTH SNP and SV rows
        find_types = p.sql(
            "SELECT finding_type, count(*) AS n FROM clinical_findings GROUP BY finding_type ORDER BY finding_type"
        ).to_pylist()
        assert {r["finding_type"] for r in find_types} == {"SNP", "SV"}, find_types

        # ── Phase 3: Function overwrite fixing score_pathogenicity ─────────────
        op_path_v2 = fg.op(PathogenicityScorerV2, name="score_pathogenicity", init={"weights": weights}, retries=2)
        p.worker(
            "bio_rows",
            ops=[op_qc, op_trim, op_align, op_af_v1, op_csq, op_path_v2, op_sv_score, op_action],
            cpu=0.25,
            memory="256MB",
            count=2,
        )
        variants["pathogenicity"] = op_path_v2(variants.id, variants.af, variants.csq, variants.map_qual)

        t0 = time.perf_counter()
        j_fix = p.run(*all_targets, name="p2_fix_overwrite").wait(300)
        timings["phase3_overwrite_fix_run"] = time.perf_counter() - t0
        assert j_fix.status == "succeeded", f"Expected succeeded after fix, got {j_fix.status}"
        n_scored = p.sql("SELECT count(*) AS n FROM variants WHERE pathogenicity IS NOT NULL").to_pylist()[0]["n"]
        assert n_scored == 800, f"Expected 800 scored variants, got {n_scored}"
        null_action_after_p3 = p.sql("SELECT count(*) AS n FROM clinical_findings WHERE action_tier IS NULL").to_pylist()[0]["n"]
        tot_cf_after_p3 = p.sql("SELECT count(*) AS n FROM clinical_findings").to_pylist()[0]["n"]
        print(f"  [DIAG Phase 3] clinical_findings total={tot_cf_after_p3}, action_tier IS NULL={null_action_after_p3}")
        c_fix = summarize_calls(p, j_fix.id)
        # Upstream ops should have 0 rows computed!
        for up_op in ("decompress_qc", "trim_adapters", "align_reads", "call_variants", "compute_allele_freq", "annotate_consequence"):
            rec = next((r for r in c_fix if r["op"] == up_op), None)
            assert rec is None or rec["rows_out"] == 0, f"Upstream {up_op} unexpectedly recomputed: {rec}"

        # ── Phase 4: Full warm rerun (no changes) ──────────────────────────────
        t0 = time.perf_counter()
        j_warm = p.run(*all_targets, name="p2_warm_rerun").wait(180)
        timings["phase4_full_warm_rerun"] = time.perf_counter() - t0
        assert j_warm.status == "succeeded", f"Expected succeeded on warm rerun, got {j_warm.status}"
        c_warm = summarize_calls(p, j_warm.id)
        recomputed_warm = [r for r in c_warm if (r["rows_out"] or 0) > 0]
        if recomputed_warm:
            print(f"  [BUG 10 OBSERVED] Warm rerun recomputed rows after Phase 3 succeeded: {recomputed_warm}")

        # ── Phase 5: Iterative edits (append 10, update 3, delete 2) ───────────
        t0 = time.perf_counter()
        samples.append([make_sample_row(i) for i in range(80, 90)])
        for upd_idx in (10, 25, 40):
            upd = make_sample_row(upd_idx, salt=99)
            samples.update(upd["id"], raw_reads_blob=upd["raw_reads_blob"], panel="neuro_150")
        samples.delete("SMP-003")
        samples.delete("SMP-004")
        timings["phase5a_edits_append10_upd3_del2"] = time.perf_counter() - t0

        t0 = time.perf_counter()
        j_inc = p.run(*all_targets, name="p2_incremental_after_edits").wait(300)
        timings["phase5b_incremental_rerun"] = time.perf_counter() - t0
        assert j_inc.status == "succeeded", f"Expected succeeded after edits, got {j_inc.status}"

        n_samp = p.sql("SELECT count(*) AS n FROM samples").to_pylist()[0]["n"]
        n_var = p.sql("SELECT count(*) AS n FROM variants").to_pylist()[0]["n"]
        assert n_samp == 88, f"Expected 88 samples, got {n_samp}"
        assert n_var == 880, f"Expected 880 variants, got {n_var}"
        del_vars = p.sql(
            "SELECT count(*) AS n FROM variants WHERE sample_id IN ('SMP-003', 'SMP-004')"
        ).to_pylist()[0]["n"]
        assert del_vars == 0, f"Deleted samples still have {del_vars} variants!"
        # Check incremental work: decompress_qc should compute only 13 rows (10 appended + 3 updated)!
        c_inc = summarize_calls(p, j_inc.id)
        by_op_inc = {r["op"]: r for r in c_inc}
        assert by_op_inc["decompress_qc"]["rows_out"] == 13, by_op_inc["decompress_qc"]
        # Check chrom_burden sum matches total variants == 880
        burden_rows = p.sql("SELECT chrom, variant_count FROM chrom_burden ORDER BY chrom").to_pylist()
        assert sum(r["variant_count"] for r in burden_rows) == 880, burden_rows

        # ── Phase 6: keep=[compute_allele_freq] + sliced refresh={annotate_consequence: view} ──
        op_af_v2 = fg.op(compute_allele_freq_v2_refactor, name="compute_allele_freq")
        p.worker(
            "bio_rows",
            ops=[op_qc, op_trim, op_align, op_af_v2, op_csq, op_path_v2, op_sv_score, op_action],
            cpu=0.25,
            memory="256MB",
            count=2,
        )
        variants["af"] = op_af_v2(variants.alt_reads, variants.ref_reads, variants.map_qual)
        variants["pathogenicity"] = op_path_v2(variants.id, variants.af, variants.csq, variants.map_qual)

        refresh_slice = p.view(
            "slice_chr17_top25",
            "SELECT _id FROM variants WHERE chrom = 'chr17' ORDER BY _pos LIMIT 25",
            store=False,
        )
        t0 = time.perf_counter()
        j_kr = p.run(
            variants.af,
            variants.csq,
            keep=[op_af_v2],
            refresh={op_csq: refresh_slice},
            name="p2_keep_and_sliced_refresh",
        ).wait(180)
        timings["phase6_keep_and_sliced_refresh"] = time.perf_counter() - t0
        assert j_kr.status == "succeeded", f"Expected succeeded for keep+refresh, got {j_kr.status}"
        c_kr = summarize_calls(p, j_kr.id)
        by_op_kr = {r["op"]: r for r in c_kr}
        # compute_allele_freq should be 100% kept (0 recomputed)!
        assert "compute_allele_freq" not in by_op_kr or by_op_kr["compute_allele_freq"]["rows_out"] == 0, by_op_kr
        # annotate_consequence should recompute ONLY the 25 sliced rows!
        assert by_op_kr["annotate_consequence"]["rows_out"] == 25, by_op_kr["annotate_consequence"]

        # ── Phase 7: Value materialization, dashboard SQL, GC ──────────────────
        t0 = time.perf_counter()
        stats_val = p.get(cohort_stats)
        assert stats_val["total_variants"] == 880, stats_val
        dash_rows = p.sql("SELECT count(*) AS n, sum(total_findings) AS f FROM cohort_dashboard").to_pylist()
        assert dash_rows[0]["n"] > 0 and dash_rows[0]["f"] > 0, dash_rows
        gc_report = p.gc()
        timings["phase7_value_sql_and_gc"] = time.perf_counter() - t0

        print("=== PIPELINE 2 (Genomic WES Calling & Annotation — 15 ops + 3 views) PASSED ===")
        for k, v in timings.items():
            print(f"  {k:38s}: {v:.3f}s")
        print("  Cohort stats Value:", stats_val)
        print("  Dashboard summary:", dash_rows)
        print("  GC report:", gc_report)
        print("  Top Phase 2 calls by worker_s:")
        for r in c_full1[:8]:
            print("   ", r)
        print("  Phase 5b incremental calls (top 8):")
        for r in c_inc[:8]:
            print("   ", r)


if __name__ == "__main__":
    main()
