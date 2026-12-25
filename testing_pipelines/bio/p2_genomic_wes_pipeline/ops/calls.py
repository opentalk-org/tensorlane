"""Deterministic binary workloads and simulated calls for synthetic samples."""

import hashlib
import random
import zlib
from collections.abc import Iterator

from ops._types import (
    AlignmentMetrics,
    ChromDepth,
    GenePanelRule,
    StructuralEvent,
    VariantCall,
    WesSample,
)

CHROMS = ("chr1", "chr2", "chr7", "chr13", "chr17", "chr19")
GENES = (
    ("BRCA1", "chr17", "Tier1", "AD", 0.6),
    ("BRCA2", "chr13", "Tier1", "AD", 0.6),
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
    ("MSH2", "chr2", "Tier1", "AD", 0.6),
    ("ALK", "chr2", "Tier1", "Somatic", 0.6),
    ("RB1", "chr13", "Tier1", "AD", 0.58),
    ("STK11", "chr19", "Tier1", "AD", 0.6),
    ("MET", "chr7", "Tier2", "Somatic", 0.64),
    ("NTRK1", "chr1", "Tier2", "Somatic", 0.64),
)


def make_gene_panel() -> list[GenePanelRule]:
    return [GenePanelRule(f"GENE-{g[0]}", *g) for g in GENES]


def reads(idx: int, salt: int = 0) -> bytes:
    rng = random.Random(100000 + idx * 97 + salt * 7919)
    # Build ~48 KB realistic compressible binary sequence + quality buffer
    bases = b"ACGT"
    seq_chunk = bytes(bases[(idx + j + rng.randint(0, 3)) % 4] for j in range(1024))
    # Repeat with slight variations to reach ~48 KB raw bytes
    raw_reads = b"".join(
        bytes((b ^ ((k + idx + salt) & 0x03)) for b in seq_chunk) for k in range(48)
    )
    return raw_reads


def decompress_qc(
    raw_reads_blob: list[bytes], read_lengths: list[int]
) -> list[tuple[int, float, float, int, str, bool]]:
    """Op 1 (batched 1->1): Inspect binary FASTQ-like payloads and compute QC metrics."""
    out = []
    for blob, read_len in zip(raw_reads_blob, read_lengths, strict=True):
        n = len(blob)
        gc = (blob.count(ord("G")) + blob.count(ord("C"))) / max(n, 1)
        # Simulated checksum + lightweight compression ratio check
        comp_len = len(zlib.compress(blob[:4096], level=1))
        digest = hashlib.blake2b(blob[:2048], digest_size=8).hexdigest()
        out.append(
            (
                n,
                round(gc, 4),
                round(comp_len / 4096.0, 4),
                n // max(read_len, 1),
                digest,
                n >= 16384,
            )
        )
    return out


def trim_adapters(raw_reads_blob: bytes, qc_pass: bool) -> bytes:
    """Op 2 (1->1): Trim leading/trailing adapter regions, returning a ~36 KB trimmed binary payload."""
    if not qc_pass:
        raise ValueError("truncated read payload")
    trim_head = 6144
    trim_tail = 6144
    if len(raw_reads_blob) > trim_head + trim_tail:
        return raw_reads_blob[trim_head:-trim_tail]
    return raw_reads_blob


def align_reads(
    trimmed_blob: bytes, target_depth: int
) -> tuple[AlignmentMetrics, list[ChromDepth]]:
    """Op 3 (1->1): Simulated read alignment producing nested per-chromosome coverage metrics."""
    h = hashlib.sha256(trimmed_blob[:4096]).digest()
    mapped_pct = round(0.88 + (h[0] / 255.0) * 0.11, 4)
    mean_depth = round(target_depth * mapped_pct, 2)
    chrom_depths = [
        ChromDepth(ch, round(mean_depth * (0.85 + (h[i + 1] / 255.0) * 0.3), 1))
        for i, ch in enumerate(CHROMS)
    ]
    return AlignmentMetrics(
        len(trimmed_blob), mapped_pct, mean_depth, h[:6].hex()
    ), chrom_depths


def call_variants(id: str, panel: str, align_sig: str) -> Iterator[VariantCall]:
    """Op 4 (1->N): Expand each aligned sample into 10 candidate SNP/indel variants."""
    seed = int(align_sig, 16)
    rng = random.Random(seed)
    chrom_genes = [g for g in GENES if g[1] in CHROMS]
    for k in range(10):
        gene_name, chrom, _tier, _inh, _cut = chrom_genes[(seed + k) % len(chrom_genes)]
        pos = 100000 + rng.randint(1, 900000)
        ref = rng.choice(["A", "C", "G", "T"])
        alt = rng.choice([b for b in ["A", "C", "G", "T"] if b != ref])
        alt_reads = rng.randint(8, 85)
        ref_reads = rng.randint(15, 110)
        yield VariantCall(
            id=f"{id}_VAR_{k:02d}",
            sample_id=id,
            panel=panel,
            chrom=chrom,
            pos=pos,
            gene=gene_name,
            ref=ref,
            alt=alt,
            alt_reads=alt_reads,
            ref_reads=ref_reads,
            map_qual=round(35.0 + rng.uniform(0.0, 25.0), 2),
        )


def compute_allele_freq(
    alt_reads: int, ref_reads: int, map_qual: float
) -> tuple[float, int, float, bool]:
    """Threshold the unrounded frequency, as in the original implementation."""
    depth = alt_reads + ref_reads
    denom = depth if depth > 0 else 1
    vaf_val = round(alt_reads / denom, 4)
    bias = round(abs((alt_reads % 7) - 3) * 0.1, 3)
    return (vaf_val, depth, bias, alt_reads / denom >= 0.15 and map_qual >= 40.0)


def annotate_consequence(
    gene: list[str], pos: list[int], ref: list[str], alt: list[str]
) -> list[tuple[str, bool, str]]:
    """Op 6 (batched 1->1): Annotate functional variant consequence."""
    consequences = ["missense", "nonsense", "frameshift", "synonymous", "splice_site"]
    out = []
    for g, p_bp, r, a in zip(gene, pos, ref, alt, strict=True):
        code = (p_bp + ord(r) * 7 + ord(a) * 13 + len(g)) % len(consequences)
        csq = consequences[code]
        is_lof = csq in ("nonsense", "frameshift", "splice_site")
        out.append((csq, is_lof, f"{g}:c.{p_bp}{r}>{a}"))
    return out


class PathogenicityScorer:
    def __init__(
        self,
        nonsense: float,
        frameshift: float,
        splice_site: float,
        missense: float,
        synonymous: float,
    ) -> None:
        self.weights = {
            "nonsense": nonsense,
            "frameshift": frameshift,
            "splice_site": splice_site,
            "missense": missense,
            "synonymous": synonymous,
        }

    def __call__(
        self, vaf: float, strand_bias: float, consequence: str, map_qual: float
    ) -> float:
        base = self.weights[consequence]
        score = base + 0.25 * vaf + 0.10 * (map_qual / 60.0) - 0.15 * strand_bias
        return round(min(max(score, 0.0), 1.0), 4)


def extract_structural_events(id: str, align_sig: str) -> Iterator[StructuralEvent]:
    """Op 8 (1->N): Extract 2-3 structural variants (CNV/del/dup) per sample."""
    seed = int(align_sig, 16) ^ 0x5A5A5A
    rng = random.Random(seed)
    n_sv = 2 + (seed % 2)
    sv_types = ["DEL", "DUP", "INV", "CNV_LOSS"]
    for i in range(n_sv):
        gene_name, chrom, _tier, _inh, _cut = GENES[(seed + i * 3) % len(GENES)]
        yield StructuralEvent(
            id=f"{id}_SV_{i:02d}",
            sample_id=id,
            chrom=chrom,
            gene=gene_name,
            sv_type=sv_types[(seed + i) % len(sv_types)],
            length_kb=round(rng.uniform(2.5, 450.0), 1),
            copy_number=rng.choice([0, 1, 3, 4]),
        )


def score_sv_impact(
    sv_type: str, length_kb: float, copy_number: int
) -> tuple[float, bool]:
    """Op 9 (1->1): Score structural variant clinical disruption."""
    type_w = {"DEL": 0.55, "CNV_LOSS": 0.60, "DUP": 0.40, "INV": 0.35}.get(sv_type, 0.3)
    size_w = min(length_kb / 500.0, 0.35)
    cn_w = 0.15 if copy_number in (0, 4) else 0.05
    score = round(min(type_w + size_w + cn_w, 1.0), 4)
    return (score, score >= 0.65)


def specimens(count: int) -> Iterator[WesSample]:
    panels = ("oncology_500", "cardiac_200", "neuro_150")
    for idx in range(count):
        yield WesSample(
            id=f"SMP-{idx:03d}",
            idx=idx,
            patient_code=f"PAT-{idx:04d}",
            panel=panels[idx % len(panels)],
            instrument="NovaSeqX" if idx % 2 == 0 else "NextSeq2000",
            flowcell=f"FC{idx // 16 + 1:02d}",
            read_len=150,
            target_depth=120 + (idx % 5) * 20,
        )
