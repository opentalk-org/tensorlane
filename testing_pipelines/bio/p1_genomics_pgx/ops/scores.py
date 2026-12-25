import math

from ops._types import ConsequenceScore, QcMetrics


def parse_hgvs_batch(
    chrom: list[str], pos: list[int], ref: list[str], alt: list[str]
) -> list[tuple[int, str, int, bool, str]]:
    """Parse variant coordinates and classify SNV/INS/DEL."""
    out = []
    for c, p, r, a in zip(chrom, pos, ref, alt, strict=True):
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
        out.append((c_num, vtype, delta, vtype == "SNV", f"{c}:{p}:{r}>{a}"))
    return out


def qc_metrics_batch(
    depth: list[int], alt_reads: list[int], qual: list[float], mq: list[float]
) -> list[tuple[float, float, bool]]:
    """Compute sequencing QC metrics; raises ValueError on corrupted non-positive depth."""
    out = []
    for d, ar, q, m in zip(depth, alt_reads, qual, mq, strict=True):
        if d <= 0:
            raise ValueError(f"corrupted read depth: {d}")
        vaf = ar / d
        phred_norm = min(1.0, q / 60.0)
        mq_norm = min(1.0, m / 60.0)
        depth_norm = min(1.0, math.log1p(d) / math.log1p(120.0))
        qc_score = round(0.45 * phred_norm + 0.30 * mq_norm + 0.25 * depth_norm, 4)
        qc_pass = (d >= 20) and (q >= 25.0) and (m >= 30.0) and (0.15 <= vaf <= 1.0)
        out.append((round(vaf, 4), qc_score, qc_pass))
    return out


class ConsequenceScorer:
    """Stateful class op scoring molecular consequence severity."""

    def __init__(self, splice_weight: float = 0.92, lof_weight: float = 0.98) -> None:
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

    def __call__(
        self, consequence_raw: list[str], is_snv: list[bool]
    ) -> list[tuple[float, str]]:
        out = []
        for cons, snv in zip(consequence_raw, is_snv, strict=True):
            w = self.weights.get(cons, 0.2)
            if not snv and cons in ("frameshift", "inframe_indel"):
                w = min(1.0, w + 0.02)
            out.append((round(w, 4), self.classes.get(cons, "OTHER")))
        return out


class PathogenicityScorer:
    """Composite pathogenicity scorer."""

    def __init__(self, version_bias: float = 0.0) -> None:
        self.version_bias = version_bias

    def __call__(
        self, qc: list[QcMetrics], cons: list[ConsequenceScore], rarity: list[float]
    ) -> list[tuple[float, str, bool]]:
        out = []
        for q, c, r in zip(qc, cons, rarity, strict=True):
            raw = (
                0.50 * c.impact_score + 0.35 * r + 0.15 * q.qc_score + self.version_bias
            )
            score = round(min(1.0, max(0.0, raw)), 4)
            if score >= 0.78:
                acmg = "PATHOGENIC"
            elif score >= 0.68:
                acmg = "LIKELY_PATHOGENIC"
            elif score >= 0.45:
                acmg = "VUS"
            else:
                acmg = "BENIGN"
            out.append((score, acmg, score >= 0.72 and bool(q.qc_pass)))
        return out


def af_rarity_batch(af: list[float]) -> list[float]:
    """Compute log-scaled population rarity prior in [0, 1]."""
    out = []
    for f in af:
        clamped = max(1e-6, min(1.0, f))
        rarity = min(1.0, max(0.0, -math.log10(clamped) / 5.0))
        out.append(round(rarity, 4))
    return out


def gene_baseline_batch(
    pli_score: list[float], haploinsufficient: list[bool], panel_tier: list[int]
) -> list[float]:
    """Compute gene-level clinical sensitivity weight."""
    out = []
    for pli, hi, tier in zip(pli_score, haploinsufficient, panel_tier, strict=True):
        tier_boost = {1: 0.25, 2: 0.12, 3: 0.04}.get(tier, 0.0)
        val = min(1.0, 0.65 * pli + (0.15 if hi else 0.0) + tier_boost)
        out.append(round(val, 4))
    return out


def drug_severity_batch(
    dose_factor: list[float], consequence_class: list[str]
) -> list[float]:
    """Score clinical urgency of a pharmacogenomic guideline; raises on negative dose_factor."""
    out = []
    for df, cc in zip(dose_factor, consequence_class, strict=True):
        if df <= 0:
            raise ValueError(f"invalid non-positive dose_factor: {df}")
        cc_w = 1.0 if cc == "LOF" else (0.85 if cc == "SPLICE" else 0.65)
        out.append(round(cc_w * (1.2 - 0.5 * df), 4))
    return out


def compute_composite_priority(
    path_score: list[float], rarity: list[float]
) -> list[float]:
    """Combine the model score and population rarity."""
    return [
        round(0.7 * p + 0.3 * r, 4) for p, r in zip(path_score, rarity, strict=True)
    ]
