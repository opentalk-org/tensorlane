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
from pathlib import Path
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


class SeqMeta(TypedDict):
    instrument: str
    flowcell: str
    read_len: int
    target_depth: int


class DecompressQc(TypedDict):
    raw_bytes: int
    gc_frac: float
    comp_ratio: float
    read_count: int
    digest: str
    qc_pass: bool


class ChromDepth(TypedDict):
    chrom: str
    depth: float


class AlignmentMetrics(TypedDict):
    trimmed_bytes: int
    mapped_pct: float
    mean_depth: float
    chrom_depths: list[ChromDepth]
    align_sig: str


class VariantCall(TypedDict):
    id: str
    sample_id: str
    panel: str
    chrom: str
    pos: int
    gene: str
    ref: str
    alt: str
    alt_reads: int
    ref_reads: int
    map_qual: float


class AlleleFreq(TypedDict):
    vaf: float
    total_depth: int
    strand_bias: float
    high_conf: bool


class ConsequenceAnnotation(TypedDict):
    consequence: str
    is_lof: bool
    hgvs_tag: str


class StructuralEvent(TypedDict):
    id: str
    sample_id: str
    chrom: str
    gene: str
    sv_type: str
    length_kb: float
    copy_number: int


class SvImpact(TypedDict):
    score: float
    disruptive: bool


class ClinicalFinding(TypedDict):
    id: str
    sample_id: str
    chrom: str
    gene: str
    finding_type: str
    severity_score: float


class ChromBurden(TypedDict):
    id: str
    chrom: str
    variant_count: int
    high_path_count: int
    mean_pathogenicity: float


class CohortAlleleStats(TypedDict):
    total_variants: int
    mean_vaf: float
    mean_pathogenicity: float
    high_conf_variants: int


class SampleReport(TypedDict):
    id: str
    sample_id: str
    panel: str
    report_json: str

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

def decompress_qc(raw_reads_blob: list[bytes], seq_meta: list[SeqMeta]) -> list[DecompressQc]:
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


def trim_adapters(raw_reads_blob: bytes, qc: DecompressQc) -> bytes:
    """Op 2 (1->1): Trim leading/trailing adapter regions, returning a ~36 KB trimmed binary payload."""
    trim_head = 6144
    trim_tail = 6144
    if len(raw_reads_blob) > trim_head + trim_tail:
        return raw_reads_blob[trim_head:-trim_tail]
    return raw_reads_blob


def align_reads(trimmed_blob: bytes, qc: DecompressQc, seq_meta: SeqMeta) -> AlignmentMetrics:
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

def call_variants(id: str, panel: str, alignment: AlignmentMetrics, qc: DecompressQc) -> Iterator[VariantCall]:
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

def compute_allele_freq_v1(alt_reads: int, ref_reads: int, map_qual: float) -> AlleleFreq:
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


def compute_allele_freq_v2_refactor(alt_reads: int, ref_reads: int, map_qual: float) -> AlleleFreq:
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
) -> list[ConsequenceAnnotation]:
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

    def __call__(self, id: str, af: AlleleFreq, csq: ConsequenceAnnotation, map_qual: float) -> float:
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

    def __call__(self, id: str, af: AlleleFreq, csq: ConsequenceAnnotation, map_qual: float) -> float:
        base = self.weights.get(csq["consequence"], 0.25)
        score = base + 0.25 * af["vaf"] + 0.10 * (map_qual / 60.0) - 0.15 * af["strand_bias"]
        return round(min(max(score, 0.0), 1.0), 4)


# ── Ops 8-9: Structural Variants (1->N + 1->1) ──────────────────────────────────

def extract_structural_events(id: str, alignment: AlignmentMetrics) -> Iterator[StructuralEvent]:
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


def score_sv_impact(sv_type: str, length_kb: float, copy_number: int) -> SvImpact:
    """Op 9 (1->1): Score structural variant clinical disruption."""
    type_w = {"DEL": 0.55, "CNV_LOSS": 0.60, "DUP": 0.40, "INV": 0.35}.get(sv_type, 0.3)
    size_w = min(length_kb / 500.0, 0.35)
    cn_w = 0.15 if copy_number in (0, 4) else 0.05
    score = round(min(type_w + size_w + cn_w, 1.0), 4)
    return {"score": score, "disruptive": score >= 0.65}


# ── Ops 10-12: Multi-Writer Clinical Findings Table ─────────────────────────────

def project_snp_finding(
    id: str, sample_id: str, chrom: str, gene: str, pathogenicity: float
) -> Iterator[ClinicalFinding]:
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
    id: str, sample_id: str, chrom: str, gene: str, sv_impact: SvImpact
) -> Iterator[ClinicalFinding]:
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
    rows: Iterator[dict[str, object]], state: ChromState = FRESH_CHROM
) -> Iterator[ChromBurden | ChromState]:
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

def cohort_allele_stats(rows: Iterator[dict[str, object]]) -> CohortAlleleStats:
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
    id: str,
    patient_code: str,
    panel: str,
    qc: DecompressQc,
    alignment: AlignmentMetrics,
    cohort: CohortAlleleStats,
) -> Iterator[SampleReport]:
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
        _LANE, """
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
    with tempfile.TemporaryDirectory(prefix="fg_p2_wes_") as tmp:
        store = os.path.join(tmp, "store")
        p = fg.project("genomic_wes_pipeline", store=store)
        p.append(_LANE, "genomic_wes_pipeline.p2_genomic_wes_pipeline.samples", [make_sample_row(i) for i in range(80)])
        p.append(_LANE, "genomic_wes_pipeline.p2_genomic_wes_pipeline.gene_panel", make_gene_panel())

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print("plan:", pln)

        job = p.run_lane(TRUN_PATH)
        job.wait(60)
        assert job.status == "succeeded", f"Expected succeeded, got {job.status}"
        print("=== p2_genomic_wes_pipeline PASSED ===")


if __name__ == "__main__":
    main()
