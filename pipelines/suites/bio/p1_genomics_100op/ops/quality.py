import math
from collections.abc import Iterator

from ops._types import QcVariantRow


def gc_content(flank_seq: list[str]) -> list[float]:
    """Batched GC fraction computation across flanking DNA sequence."""
    out = []
    for s in flank_seq:
        if not s:
            out.append(0.5)
        else:
            out.append(round((s.count("G") + s.count("C")) / len(s), 4))
    return out


def kmer_entropy(flank_seq: str) -> float:
    """Shannon entropy over 3-mers in flanking sequence."""
    counts: dict[str, int] = {}
    total = max(1, len(flank_seq) - 2)
    for i in range(len(flank_seq) - 2):
        k = flank_seq[i : i + 3]
        counts[k] = counts.get(k, 0) + 1
    ent = -sum((c / total) * math.log2(c / total) for c in counts.values())
    return round(ent, 4)


def allele_balance(depth: int, alt_reads: int) -> float:
    return round(alt_reads / max(1, depth), 4)


def strand_quality(qual: float, depth: int) -> float:
    return round(min(1.0, (qual / 60.0) * math.log1p(depth) / 5.0), 4)


def homopolymer_run(flank_seq: str) -> int:
    if not flank_seq:
        return 0
    best = 1
    cur = 1
    for i in range(1, len(flank_seq)):
        if flank_seq[i] == flank_seq[i - 1]:
            cur += 1
            best = max(best, cur)
        else:
            cur = 1
    return best


def variant_class(ref: str, alt: str) -> str:
    if len(ref) == 1 and len(alt) == 1:
        return "SNV"
    if len(ref) > len(alt):
        return "DEL"
    return "INS"


def seq_complexity(gc: float, entropy: float, homopol: int) -> float:
    gc_pen = abs(gc - 0.5) * 1.4
    hp_pen = max(0, homopol - 4) * 0.08
    return round(max(0.0, min(1.0, (entropy / 5.5) - gc_pen - hp_pen)), 4)


def depth_confidence(depth: int, ab: float, sq: float) -> float:
    ab_score = 1.0 - min(1.0, abs(ab - 0.5) * 1.5)
    d_score = min(1.0, depth / 40.0)
    return round(0.4 * d_score + 0.3 * ab_score + 0.3 * sq, 4)


def indel_severity(vclass: str, ref: str, alt: str) -> float:
    if vclass == "SNV":
        return 0.35
    delta = abs(len(ref) - len(alt))
    return 0.9 if (delta % 3 != 0) else 0.6


def mappability_proxy(flank_seq: str, gc: float) -> float:
    dinuc = len({flank_seq[i : i + 2] for i in range(len(flank_seq) - 1)})
    return round(min(1.0, (dinuc / 16.0) * (1.0 - abs(gc - 0.48))), 4)


def qc_score(complexity: float, dconf: float, mappability: float) -> float:
    return round(0.35 * complexity + 0.45 * dconf + 0.20 * mappability, 4)


def qc_pass(qscore: float, qual: float, depth: int) -> bool:
    return bool(qscore >= 0.32 and qual >= 20.0 and depth >= 15)


def filter_qc_variants(row: QcVariantRow, passed: bool) -> Iterator[QcVariantRow]:
    if passed:
        yield row
