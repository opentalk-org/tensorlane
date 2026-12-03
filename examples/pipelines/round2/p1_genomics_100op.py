"""Pipeline 1: 106-op Clinical Genomics Variant Annotation & Cohort Stratification DAG.

Topology:
  patients (200 rows) ───────────────────────────────────────────────────────┐
  variants (300 rows)                                                        │
    └─ Stage 1: QC & Sequence Features (12 ops, 3-layer fan-out/fan-in)      │
        └─ View: qc_variants (stored SQL filter)                             │
            ├─ Branch A: Population Genetics     (17 ops, 4-layer DAG) ──┐   │
            ├─ Branch B: Protein & Structure     (17 ops, 4-layer DAG) ──┼─► Stage 3: Fan-In Synthesis (8 ops)
            ├─ Branch C: Regulatory & Splice     (17 ops, 4-layer DAG) ──┤       │
            └─ Branch D: Clinical / ACMG         (17 ops, 4-layer DAG) ──┘       ▼
                                                                     Stage 4: 1->N expand_gene_findings
                                                                              + 8 therapy ops on gene_findings
                                                                                 │
                                                                                 ▼
                                                                     View: cohort_findings (JOIN patients)
                                                                       └─ Stage 5: 8 triage ops + 1 stream Value
Total: 106 ops + 2 stored SQL views = 108 DAG nodes.
"""

from __future__ import annotations

import math
import random
import tempfile
import time
from collections.abc import Iterator
from typing import Any

import fieldgraph as fg

# ── synthetic dataset generators ────────────────────────────────────────────────

GENES = [
    "BRCA1", "BRCA2", "TP53", "EGFR", "KRAS", "BRAF",
    "ALK", "PIK3CA", "MLH1", "MSH2", "LDLR", "MYH7",
]
ANCESTRIES = ["EUR", "AFR", "EAS", "SAS", "AMR"]
PHENOTYPES = ["ONC-BR", "ONC-LU", "CARD-HCM", "MET-FH", "ONC-CR", "NEURO-EP"]
BASES = "ACGT"
CODON_HYDRO = {
    "A": 1.8, "C": 2.5, "D": -3.5, "E": -3.5, "F": 2.8,
    "G": -0.4, "H": -3.2, "I": 4.5, "K": -3.9, "L": 3.8,
    "M": 1.9, "N": -3.5, "P": -1.6, "Q": -3.5, "R": -4.5,
    "S": -0.8, "T": -0.7, "V": 4.2, "W": -0.9, "Y": -1.3,
}


def make_patients(n: int = 200, seed: int = 42) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    rows = []
    for i in range(n):
        rows.append(
            {
                "id": f"P{i:04d}",
                "age": rng.randint(18, 86),
                "sex": rng.choice(["F", "M"]),
                "ancestry": rng.choice(ANCESTRIES),
                "phenotype_code": rng.choice(PHENOTYPES),
                "family_history": rng.random() < 0.35,
                "egfr": round(rng.uniform(25.0, 115.0), 1),
                "med_count": rng.randint(0, 7),
            }
        )
    return rows


def make_variants(
    n: int = 300, n_patients: int = 200, start: int = 0, seed: int = 101
) -> list[dict[str, Any]]:
    rng = random.Random(seed + start)
    rows = []
    for i in range(start, start + n):
        seq_len = rng.randint(120, 220)
        flank = "".join(rng.choices(BASES, k=seq_len))
        ref = rng.choice(["A", "C", "G", "T", "AT", "CGT"])
        alt_choices = [b for b in ["A", "C", "G", "T", "G", "AG", "T"] if b != ref]
        alt = rng.choice(alt_choices)
        depth = rng.randint(8, 180)
        alt_reads = max(1, int(depth * rng.uniform(0.18, 0.92)))
        qual = round(rng.uniform(12.0, 99.0), 2)
        # Skew AF toward rare variants with some common ones
        gnomad_af = round(10 ** rng.uniform(-6.0, -0.5), 7)
        rows.append(
            {
                "id": f"V{i:05d}",
                "patient_id": f"P{rng.randrange(n_patients):04d}",
                "chrom": f"chr{rng.randint(1, 22)}",
                "pos": rng.randint(100_000, 150_000_000),
                "ref": ref,
                "alt": alt,
                "flank_seq": flank,
                "depth": depth,
                "alt_reads": alt_reads,
                "qual": qual,
                "gnomad_af": gnomad_af,
                "cadd_raw": round(rng.uniform(-1.0, 9.5), 3),
                "gene": rng.choice(GENES),
                "transcript_pos": rng.randint(1, 4500),
                "exon_dist": rng.randint(0, 60),
                "aa_ref": rng.choice(list(CODON_HYDRO.keys())),
                "aa_alt": rng.choice(list(CODON_HYDRO.keys())),
            }
        )
    return rows


# ── Stage 1: Variant QC & Sequence Feature Extraction (12 ops) ──────────────────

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


def filter_qc_variants(
    id: str,
    patient_id: str,
    chrom: str,
    pos: int,
    ref: str,
    alt: str,
    flank_seq: str,
    depth: int,
    qual: float,
    gnomad_af: float,
    cadd_raw: float,
    gene: str,
    transcript_pos: int,
    exon_dist: int,
    aa_ref: str,
    aa_alt: str,
    gc_content: float,
    allele_balance: float,
    depth_confidence: float,
    indel_severity: float,
    qc_score: float,
    passed: bool,
) -> Iterator[dict[str, Any]]:
    """Gate passing variants into the qc_variants table (1->0/1 filter op)."""
    if passed:
        yield {
            "id": id,
            "patient_id": patient_id,
            "chrom": chrom,
            "pos": pos,
            "ref": ref,
            "alt": alt,
            "flank_seq": flank_seq,
            "depth": depth,
            "qual": qual,
            "gnomad_af": gnomad_af,
            "cadd_raw": cadd_raw,
            "gene": gene,
            "transcript_pos": transcript_pos,
            "exon_dist": exon_dist,
            "aa_ref": aa_ref,
            "aa_alt": aa_alt,
            "gc_content": gc_content,
            "allele_balance": allele_balance,
            "depth_confidence": depth_confidence,
            "indel_severity": indel_severity,
            "qc_score": qc_score,
        }


# ── Stage 2, Branch A: Population Genetics (17 ops) ─────────────────────────────

def pop_af_log(gnomad_af: float) -> float:
    return round(-math.log10(max(1e-8, gnomad_af)), 4)


def pop_rarity_bin(gnomad_af: float) -> int:
    if gnomad_af < 1e-4:
        return 4
    if gnomad_af < 1e-3:
        return 3
    if gnomad_af < 1e-2:
        return 2
    if gnomad_af < 5e-2:
        return 1
    return 0


def pop_hwe_excess(gnomad_af: float, ab: float) -> float:
    exp_het = 2.0 * gnomad_af * (1.0 - gnomad_af)
    return round(abs(ab - exp_het), 4)


def pop_ancestry_prior(chrom: str, gnomad_af: float) -> float:
    ch_num = int(chrom.replace("chr", ""))
    return round(min(1.0, (1.0 / (1.0 + gnomad_af * 500.0)) * (0.9 + 0.005 * ch_num)), 4)


def pop_bottleneck_adj(gnomad_af: float, pos: int) -> float:
    return round(gnomad_af * (1.0 + 0.05 * ((pos // 10000) % 7)), 7)


def pop_founder_flag(af_log: float, hwe: float) -> float:
    return round(1.0 if (af_log < 3.5 and hwe > 0.35) else 0.15, 4)


def pop_selection_index(af_log: float, prior: float) -> float:
    return round(min(1.0, (af_log / 6.0) * 0.65 + prior * 0.35), 4)


def pop_singleton_boost(rarity: int, depth: int) -> float:
    return round(0.25 * (rarity / 4.0) * min(1.0, depth / 50.0), 4)


def pop_constraint_ratio(gene: str, af_log: float) -> float:
    constrained = {"BRCA1", "BRCA2", "TP53", "MYH7", "MLH1", "MSH2"}
    base = 0.85 if gene in constrained else 0.45
    return round(min(1.0, base * (0.5 + af_log / 12.0)), 4)


def pop_maf_penalized(adj_af: float, rarity: int) -> float:
    return round(max(0.0, 1.0 - math.sqrt(min(1.0, adj_af * 10.0))) * (rarity / 4.0), 4)


def pop_freq_evidence(sel: float, boost: float, pen: float) -> float:
    return round(min(1.0, 0.5 * sel + 0.2 * boost + 0.3 * pen), 4)


def pop_cohort_enrichment(constraint: float, founder: float) -> float:
    return round(max(0.0, constraint - 0.25 * founder), 4)


def pop_benign_stand_alone(rarity: int, adj_af: float) -> float:
    return 1.0 if (rarity == 0 or adj_af > 0.05) else 0.0


def pop_moderate_rarity(rarity: int, constraint: float) -> float:
    return round(min(1.0, (rarity / 4.0) * 0.6 + constraint * 0.4), 4)


def pop_bayesian_lr(freq_ev: float, enrich: float, benign: float) -> float:
    if benign > 0.5:
        return 0.05
    return round(0.5 + 3.5 * freq_ev + 1.5 * enrich, 4)


def pop_confidence_band(hwe: float, prior: float, mod_r: float) -> float:
    return round(max(0.05, min(1.0, 0.5 * prior + 0.3 * mod_r - 0.2 * hwe)), 4)


def pop_score(lr: float, conf: float, mod_r: float) -> float:
    raw = math.tanh(lr / 3.0) * 0.65 + conf * 0.20 + mod_r * 0.15
    return round(max(0.0, min(1.0, raw)), 4)


# ── Stage 2, Branch B: Protein & Structural Impact (17 ops) ─────────────────────

def prot_codon_shift(transcript_pos: int, ref: str, alt: str) -> float:
    frame = transcript_pos % 3
    indel = abs(len(ref) - len(alt))
    if indel % 3 != 0:
        return 1.0
    return round(0.45 + 0.15 * frame, 4)


def prot_hydropathy_delta(aa_ref: str, aa_alt: str) -> float:
    h = {
        "A": 1.8, "C": 2.5, "D": -3.5, "E": -3.5, "F": 2.8,
        "G": -0.4, "H": -3.2, "I": 4.5, "K": -3.9, "L": 3.8,
        "M": 1.9, "N": -3.5, "P": -1.6, "Q": -3.5, "R": -4.5,
        "S": -0.8, "T": -0.7, "V": 4.2, "W": -0.9, "Y": -1.3,
    }
    return round(abs(h.get(aa_ref, 0.0) - h.get(aa_alt, 0.0)) / 9.0, 4)


def prot_charge_delta(aa_ref: str, aa_alt: str) -> float:
    pos_aa = {"K", "R", "H"}
    neg_aa = {"D", "E"}
    c1 = 1 if aa_ref in pos_aa else (-1 if aa_ref in neg_aa else 0)
    c2 = 1 if aa_alt in pos_aa else (-1 if aa_alt in neg_aa else 0)
    return round(abs(c1 - c2) / 2.0, 4)


def prot_size_delta(aa_ref: str, aa_alt: str) -> float:
    heavy = {"W", "Y", "F", "R", "K", "M", "H"}
    tiny = {"G", "A", "S", "C", "P"}
    s1 = 2 if aa_ref in heavy else (0 if aa_ref in tiny else 1)
    s2 = 2 if aa_alt in heavy else (0 if aa_alt in tiny else 1)
    return round(abs(s1 - s2) / 2.0, 4)


def prot_helix_propensity(aa_ref: str, aa_alt: str) -> float:
    breakers = {"P", "G"}
    return 0.85 if ((aa_ref in breakers) != (aa_alt in breakers)) else 0.2


def prot_sheet_propensity(hydro: float, size: float) -> float:
    return round(min(1.0, 0.55 * hydro + 0.45 * size), 4)


def prot_active_site_dist(transcript_pos: int, gene: str) -> float:
    center = (sum(ord(c) for c in gene) * 13) % 3000 + 300
    dist = abs(transcript_pos - center)
    return round(math.exp(-dist / 700.0), 4)


def prot_disulfide_risk(aa_ref: str, aa_alt: str, charge: float) -> float:
    if aa_ref == "C" or aa_alt == "C":
        return round(min(1.0, 0.75 + 0.25 * charge), 4)
    return round(0.1 * charge, 4)


def prot_proline_break(helix: float, codon: float) -> float:
    return round(min(1.0, 0.6 * helix + 0.4 * codon), 4)


def prot_folding_penalty_v1(
    hydro: list[float], charge: list[float], size: list[float], helix: list[float]
) -> list[float]:
    """Batched protein folding energy penalty (v1)."""
    return [
        round(min(1.0, 0.35 * h + 0.25 * c + 0.20 * s + 0.20 * x), 4)
        for h, c, s, x in zip(hydro, charge, size, helix, strict=True)
    ]


def prot_folding_penalty_v2(
    hydro: list[float], charge: list[float], size: list[float], helix: list[float]
) -> list[float]:
    """Batched protein folding energy penalty (v2 — heavier helix/charge weighting)."""
    return [
        round(min(1.0, 0.20 * h + 0.40 * c + 0.10 * s + 0.30 * x + 0.08), 4)
        for h, c, s, x in zip(hydro, charge, size, helix, strict=True)
    ]


def prot_domain_disruption(active_dist: float, folding: float) -> float:
    return round(min(1.0, 0.5 * active_dist + 0.5 * folding), 4)


def prot_stability_ddg(folding: float, sheet: float, disulf: float) -> float:
    return round(min(1.0, 0.5 * folding + 0.25 * sheet + 0.25 * disulf), 4)


def prot_interface_impact(active_dist: float, proline: float) -> float:
    return round(min(1.0, 0.55 * active_dist + 0.45 * proline), 4)


def prot_conservation_score(cadd_raw: float, folding: float) -> float:
    norm_cadd = max(0.0, min(1.0, (cadd_raw + 1.0) / 10.5))
    return round(0.65 * norm_cadd + 0.35 * folding, 4)


def prot_missense_damage(dom: float, ddg: float, iface: float) -> float:
    return round(0.40 * dom + 0.35 * ddg + 0.25 * iface, 4)


def prot_truncation_impact(codon: float, indel_sev: float, cons: float) -> float:
    return round(min(1.0, 0.45 * codon + 0.35 * indel_sev + 0.20 * cons), 4)


def prot_score(missense: float, trunc: float, cons: float) -> float:
    return round(min(1.0, 0.45 * missense + 0.30 * trunc + 0.25 * cons), 4)


# ── Stage 2, Branch C: Regulatory & Splice Motif (17 ops) ───────────────────────

def reg_donor_pwm(flank_seq: str) -> float:
    hits = flank_seq.count("GTAAG") + flank_seq.count("GTGAG") + 0.5 * flank_seq.count("GT")
    return round(min(1.0, hits / 12.0), 4)


def reg_acceptor_pwm(flank_seq: str) -> float:
    hits = flank_seq.count("CAG") + flank_seq.count("TAG") + 0.3 * flank_seq.count("TT")
    return round(min(1.0, hits / 18.0), 4)


def reg_branchpoint_dist(exon_dist: int) -> float:
    return round(math.exp(-abs(exon_dist - 24) / 18.0), 4)


def reg_ese_density(flank_seq: str) -> float:
    motifs = ["GAAG", "AAGA", "GAGG", "CGGA"]
    cnt = sum(flank_seq.count(m) for m in motifs)
    return round(min(1.0, cnt / 10.0), 4)


def reg_ess_density(flank_seq: str) -> float:
    motifs = ["TTAG", "TAGG", "GGTT", "TGGG"]
    cnt = sum(flank_seq.count(m) for m in motifs)
    return round(min(1.0, cnt / 10.0), 4)


def reg_cryptic_splice(donor: float, acceptor: float, exon_dist: int) -> float:
    prox = math.exp(-exon_dist / 12.0)
    return round(min(1.0, (0.5 * donor + 0.5 * acceptor) * (0.4 + 0.6 * prox)), 4)


def reg_exon_skip_risk(ese: float, ess: float, bp: float) -> float:
    return round(min(1.0, max(0.0, 0.45 * ess - 0.15 * ese + 0.55 * bp)), 4)


def reg_promoter_decay(transcript_pos: int) -> float:
    return round(math.exp(-transcript_pos / 600.0), 4)


def reg_enhancer_overlap(gc: float, pos: int) -> float:
    island = 1.0 if gc > 0.55 else 0.3
    return round(min(1.0, island * (0.5 + 0.5 * ((pos % 100) / 100.0))), 4)


def reg_ctcf_disruption(flank_seq: str, gc: float) -> float:
    core = flank_seq.count("CCGC") + flank_seq.count("GCGG")
    return round(min(1.0, (core / 4.0) * 0.7 + gc * 0.3), 4)


def reg_tfbs_delta(prom: float, enh: float, ctcf: float) -> float:
    return round(0.4 * prom + 0.35 * enh + 0.25 * ctcf, 4)


def reg_chromatin_open(enh: float, prom: float) -> float:
    return round(min(1.0, 0.55 * enh + 0.45 * prom), 4)


def reg_utr_stability(transcript_pos: int, gc: float) -> float:
    tail = 1.0 if transcript_pos > 3600 else 0.25
    return round(tail * (1.0 - abs(gc - 0.5)), 4)


def reg_mirna_seed_hit(flank_seq: str, utr: float) -> float:
    seeds = flank_seq.count("TGCT") + flank_seq.count("AGCA")
    return round(min(1.0, utr * 0.6 + (seeds / 6.0) * 0.4), 4)


def reg_splice_composite(cryptic: float, skip: float, bp: float) -> float:
    return round(0.45 * cryptic + 0.35 * skip + 0.20 * bp, 4)


def reg_cis_regulatory(tfbs: float, chrom_open: float, mirna: float) -> float:
    return round(0.45 * tfbs + 0.35 * chrom_open + 0.20 * mirna, 4)


def reg_score(splice_c: float, cis_r: float) -> float:
    return round(0.55 * splice_c + 0.45 * cis_r, 4)


# ── Stage 2, Branch D: Clinical Evidence & ACMG (17 ops) ────────────────────────

def clin_pvs1_weight(indel_sev: float, exon_dist: int) -> float:
    return 8.0 if (indel_sev >= 0.85 or exon_dist <= 2) else 0.0


def clin_ps1_weight(gene: str, cadd_raw: float) -> float:
    tier1 = {"BRCA1", "BRCA2", "TP53", "EGFR", "KRAS", "BRAF"}
    return 4.0 if (gene in tier1 and cadd_raw > 5.0) else 0.5


def clin_pm2_weight(gnomad_af: float) -> float:
    return 2.0 if gnomad_af < 5e-4 else 0.0


def clin_pp3_weight(cadd_raw: float) -> float:
    return 1.5 if cadd_raw > 4.0 else (0.5 if cadd_raw > 2.0 else 0.0)


def clin_ba1_weight(gnomad_af: float) -> float:
    return -8.0 if gnomad_af > 0.05 else 0.0


def clin_bs1_weight(gnomad_af: float, gene: str) -> float:
    thresh = 0.005 if gene in {"MYH7", "TP53"} else 0.015
    return -4.0 if gnomad_af > thresh else 0.0


def clin_bp4_weight(cadd_raw: float, indel_sev: float) -> float:
    return -1.5 if (cadd_raw < 1.0 and indel_sev < 0.4) else 0.0


def clin_penetrance_est(gene: str, gnomad_af: float) -> float:
    high = {"BRCA1", "BRCA2", "TP53", "MLH1", "MSH2"}
    base = 0.78 if gene in high else 0.42
    return round(base * (1.0 - min(0.8, gnomad_af * 15.0)), 4)


def clin_inheritance_fit(gene: str, ab: float) -> float:
    dom = {"BRCA1", "BRCA2", "TP53", "LDLR", "MYH7"}
    if gene in dom:
        return round(1.0 - abs(ab - 0.5), 4)
    return round(min(1.0, ab), 4)


def clin_lit_citation_score(gene: str, cadd_raw: float) -> float:
    well_studied = {"BRCA1", "BRCA2", "TP53", "EGFR", "KRAS", "BRAF", "ALK"}
    base = 0.85 if gene in well_studied else 0.45
    return round(min(1.0, base * (0.5 + max(0.0, cadd_raw) / 14.0)), 4)


def clin_pathogenic_sum(pvs1: float, ps1: float, pm2: float, pp3: float) -> float:
    return round(pvs1 + ps1 + pm2 + pp3, 4)


def clin_benign_sum(ba1: float, bs1: float, bp4: float) -> float:
    return round(ba1 + bs1 + bp4, 4)


def clin_conflict_index(path_s: float, ben_s: float) -> float:
    if path_s > 0 and ben_s < 0:
        return round(min(1.0, min(path_s, -ben_s) / 6.0), 4)
    return 0.0


def clin_curation_age_factor(lit: float, inh: float) -> float:
    return round(0.6 * lit + 0.4 * inh, 4)


def clin_acmg_points(path_s: float, ben_s: float, pen: float) -> float:
    return round(path_s + ben_s + 2.0 * pen, 4)


def clin_acmg_class(pts: float) -> str:
    if pts >= 10.0:
        return "PATHOGENIC"
    if pts >= 6.0:
        return "LIKELY_PATHOGENIC"
    if pts >= 0.0:
        return "VUS"
    if pts >= -5.0:
        return "LIKELY_BENIGN"
    return "BENIGN"


def clin_score(pts: float, cur_age: float, conflict: float) -> float:
    sig = 1.0 / (1.0 + math.exp(-pts / 4.0))
    return round(max(0.0, min(1.0, sig * (0.85 + 0.15 * cur_age) - 0.15 * conflict)), 4)


# ── Stage 3: Fan-In Synthesis (8 ops on qc_variants) ────────────────────────────

def synth_bio_impact(pscore: float, rscore: float) -> float:
    return round(0.60 * pscore + 0.40 * rscore, 4)


def synth_pop_clin(pop_s: float, clin_s: float) -> float:
    return round(0.45 * pop_s + 0.55 * clin_s, 4)


def synth_integrated_risk(
    bio: list[float], pc: list[float], qscore: list[float]
) -> list[float]:
    """Batched 4-branch fan-in integrated pathogenicity risk score."""
    return [
        round(min(1.0, (0.45 * b + 0.55 * p) * (0.75 + 0.25 * q)), 4)
        for b, p, q in zip(bio, pc, qscore, strict=True)
    ]


def synth_uncertainty(pop_conf: float, conflict: float, dconf: float) -> float:
    return round(max(0.05, min(1.0, 0.5 * (1.0 - pop_conf) + 0.3 * conflict + 0.2 * (1.0 - dconf))), 4)


def synth_cal_prob(risk: float, uncert: float) -> float:
    shrunk = risk * (1.0 - 0.35 * uncert) + 0.5 * (0.35 * uncert)
    return round(max(0.0, min(1.0, shrunk)), 4)


def synth_actionability(cal_p: float, acmg_cls: str, gene: str) -> float:
    bonus = 0.18 if gene in {"BRCA1", "BRCA2", "EGFR", "BRAF", "ALK", "LDLR"} else 0.0
    cls_w = {
        "PATHOGENIC": 1.0,
        "LIKELY_PATHOGENIC": 0.85,
        "VUS": 0.45,
        "LIKELY_BENIGN": 0.15,
        "BENIGN": 0.05,
    }.get(acmg_cls, 0.3)
    return round(min(1.0, 0.6 * cal_p + 0.4 * cls_w + bonus), 4)


def synth_priority_rank(act: float, risk: float) -> int:
    score = 0.65 * act + 0.35 * risk
    if score >= 0.72:
        return 1
    if score >= 0.55:
        return 2
    if score >= 0.40:
        return 3
    return 4


def synth_qualifies_report(prio: int, cal_p: float) -> bool:
    return bool(prio <= 3 and cal_p >= 0.38)


# ── Stage 4: 1->N Expansion & Therapy Annotation (1 + 8 = 9 ops) ───────────────

def expand_gene_findings(
    id: str,
    patient_id: str,
    gene: str,
    acmg_cls: str,
    cal_prob: float,
    actionability: float,
    qualifies: bool,
) -> Iterator[dict[str, Any]]:
    """1->N expansion producing 1-3 candidate therapy/pathway findings for qualifying variants."""
    if not qualifies:
        return
    therapy_map = {
        "BRCA1": ["PARP_inhibitor", "Platinum_chemo", "Surveillance_MRI"],
        "BRCA2": ["PARP_inhibitor", "Platinum_chemo"],
        "TP53": ["Targeted_trial", "Enhanced_screening"],
        "EGFR": ["Osimertinib", "Erlotinib", "Combo_TKI"],
        "KRAS": ["Sotorasib", "MEK_combo"],
        "BRAF": ["Dabrafenib_Trametinib", "Encorafenib"],
        "ALK": ["Alectinib", "Lorlatinib"],
        "PIK3CA": ["Alpelisib", "PI3K_trial"],
        "MLH1": ["Pembrolizumab", "Colon_surveillance"],
        "MSH2": ["Pembrolizumab", "Lynch_protocol"],
        "LDLR": ["PCSK9_inhibitor", "High_intensity_statin"],
        "MYH7": ["Mavacamten", "ICD_evaluation"],
    }
    therapies = therapy_map.get(gene, ["Standard_monitoring"])
    limit = 3 if actionability >= 0.70 else (2 if actionability >= 0.52 else 1)
    for idx, therapy in enumerate(therapies[:limit]):
        yield {
            "id": f"{id}_F{idx}",
            "variant_id": id,
            "patient_id": patient_id,
            "gene": gene,
            "acmg_cls": acmg_cls,
            "cal_prob": cal_prob,
            "actionability": actionability,
            "therapy": therapy,
            "rank_in_variant": idx + 1,
        }


def gf_drug_match(therapy: str, actionability: float) -> float:
    targeted = {"PARP_inhibitor", "Osimertinib", "Sotorasib", "Dabrafenib_Trametinib", "Alectinib", "Mavacamten"}
    base = 0.90 if therapy in targeted else 0.65
    return round(min(1.0, base * (0.55 + 0.45 * actionability)), 4)


def gf_dose_factor(therapy: str, rank_in_variant: int) -> float:
    return round(max(0.5, 1.0 - 0.12 * (rank_in_variant - 1) - (0.05 if "combo" in therapy.lower() else 0.0)), 4)


def gf_efficacy_score(match: float, cal_prob: float) -> float:
    return round(0.6 * match + 0.4 * cal_prob, 4)


def gf_toxicity_risk(therapy: str, dose: float) -> float:
    high_tox = {"Platinum_chemo", "Combo_TKI", "MEK_combo", "Alpelisib"}
    base = 0.45 if therapy in high_tox else 0.18
    return round(min(1.0, base * dose), 4)


def gf_trial_eligible(acmg_cls: str, cal_prob: float) -> bool:
    return bool(acmg_cls in {"PATHOGENIC", "LIKELY_PATHOGENIC"} or cal_prob >= 0.62)


def gf_evidence_tier(acmg_cls: str, match: float) -> str:
    if acmg_cls == "PATHOGENIC" and match >= 0.75:
        return "TIER_1A"
    if match >= 0.65:
        return "TIER_1B"
    if match >= 0.48:
        return "TIER_2C"
    return "TIER_3"


def gf_net_benefit(eff: float, tox: float, dose: float) -> float:
    return round(max(0.0, eff * dose - 0.45 * tox), 4)


def gf_summary_tag(gene: str, therapy: str, tier: str) -> str:
    return f"{gene}:{therapy}[{tier}]"


# ── Stage 5: Patient Triage & Cohort Rollup (8 per-row + 1 stream Value = 9 ops)

def cf_renal_adjust(egfr: float, therapy: str) -> float:
    if egfr < 45.0 and therapy in {"Platinum_chemo", "Alpelisib", "PARP_inhibitor"}:
        return 0.65
    if egfr < 60.0:
        return 0.85
    return 1.0


def cf_age_risk(age: int, tier: str) -> float:
    base = 0.15 if age < 50 else (0.35 if age < 70 else 0.55)
    return round(min(1.0, base + (0.2 if tier == "TIER_1A" else 0.0)), 4)


def cf_family_boost(family_history: bool, tier: str) -> float:
    if family_history and tier in {"TIER_1A", "TIER_1B"}:
        return 0.15
    return 0.05 if family_history else 0.0


def cf_contraindication(egfr: float, age: int, therapy: str) -> bool:
    return bool((egfr < 32.0 and therapy == "Platinum_chemo") or (age > 82 and "combo" in therapy.lower()))


def cf_adjusted_benefit(
    net_benefit: float, renal: float, fam_boost: float, contra: bool
) -> float:
    if contra:
        return 0.0
    return round(min(1.0, net_benefit * renal + fam_boost), 4)


def cf_urgency_tier(adj_ben: float, age_r: float, trial_el: bool) -> str:
    if adj_ben >= 0.62 or (adj_ben >= 0.50 and age_r >= 0.45):
        return "URGENT"
    if adj_ben >= 0.35 or trial_el:
        return "PRIORITY"
    return "ROUTINE"


def cf_billing_code(urgency: str, phenotype_code: str) -> str:
    prefix = {"URGENT": "CPT-81479", "PRIORITY": "CPT-81445", "ROUTINE": "CPT-81408"}[urgency]
    return f"{prefix}:{phenotype_code}"


def cf_clinician_note(
    gene: str, therapy: str, urgency: str, adj_ben: float, contra: bool
) -> str:
    flag = "CONTRAINDICATED" if contra else f"benefit={adj_ben:.3f}"
    return f"[{urgency}] {gene}/{therapy} ({flag})"


def cohort_summary(rows: Iterator[dict[str, Any]]) -> dict[str, Any]:
    """Stream-to-Value rollup across the gene findings table."""
    total = 0
    tier1 = 0
    trial_ok = 0
    benefit_sum = 0.0
    gene_counts: dict[str, int] = {}
    for r in rows:
        total += 1
        if r["gf_evidence_tier"] in {"TIER_1A", "TIER_1B"}:
            tier1 += 1
        if r["gf_trial_eligible"]:
            trial_ok += 1
        benefit_sum += float(r["gf_net_benefit"])
        g = r["gene"]
        gene_counts[g] = gene_counts.get(g, 0) + 1
    top_genes = sorted(gene_counts.items(), key=lambda kv: (-kv[1], kv[0]))[:3]
    return {
        "total_findings": total,
        "tier1_count": tier1,
        "trial_eligible_count": trial_ok,
        "mean_net_benefit": round(benefit_sum / max(1, total), 5),
        "top_genes": [g for g, _ in top_genes],
    }


# ── Wiring helper ───────────────────────────────────────────────────────────────

def wire_pipeline(
    p: fg.Project,
    patients: fg.Table,
    variants: fg.Table,
    *,
    folding_fn=prot_folding_penalty_v1,
):
    """Wire all 106 ops and 2 stored SQL views. Returns (targets, op_count)."""
    op_names: set[str] = set()

    def mk(fn, *, name: str | None = None, **kw) -> fg.Op:
        nm = name or fn.__name__
        op_names.add(nm)
        return fg.op(fn, name=nm, **kw)

    # Stage 1 (12 ops)
    variants["gc_content"] = mk(gc_content, batch=fg.Batch(max_items=32))(variants.flank_seq)
    variants["kmer_entropy"] = mk(kmer_entropy)(variants.flank_seq)
    variants["allele_balance"] = mk(allele_balance)(variants.depth, variants.alt_reads)
    variants["strand_quality"] = mk(strand_quality)(variants.qual, variants.depth)
    variants["homopolymer_run"] = mk(homopolymer_run)(variants.flank_seq)
    variants["variant_class"] = mk(variant_class)(variants.ref, variants.alt)
    variants["seq_complexity"] = mk(seq_complexity)(
        variants.gc_content, variants.kmer_entropy, variants.homopolymer_run
    )
    variants["depth_confidence"] = mk(depth_confidence)(
        variants.depth, variants.allele_balance, variants.strand_quality
    )
    variants["indel_severity"] = mk(indel_severity)(
        variants.variant_class, variants.ref, variants.alt
    )
    variants["mappability_proxy"] = mk(mappability_proxy)(
        variants.flank_seq, variants.gc_content
    )
    variants["qc_score"] = mk(qc_score)(
        variants.seq_complexity, variants.depth_confidence, variants.mappability_proxy
    )
    variants["qc_pass"] = mk(qc_pass)(variants.qc_score, variants.qual, variants.depth)

    # Intermediate filtered table via 1->0/1 filter op (avoids Bug #1: view+computed col->1->N)
    qc_variants = p.table(
        "qc_variants",
        mk(filter_qc_variants)(
            variants.id,
            variants.patient_id,
            variants.chrom,
            variants.pos,
            variants.ref,
            variants.alt,
            variants.flank_seq,
            variants.depth,
            variants.qual,
            variants.gnomad_af,
            variants.cadd_raw,
            variants.gene,
            variants.transcript_pos,
            variants.exon_dist,
            variants.aa_ref,
            variants.aa_alt,
            variants.gc_content,
            variants.allele_balance,
            variants.depth_confidence,
            variants.indel_severity,
            variants.qc_score,
            variants.qc_pass,
        ),
    )

    # Branch A: Population Genetics (17 ops)
    qc_variants["pop_af_log"] = mk(pop_af_log)(qc_variants.gnomad_af)
    qc_variants["pop_rarity_bin"] = mk(pop_rarity_bin)(qc_variants.gnomad_af)
    qc_variants["pop_hwe_excess"] = mk(pop_hwe_excess)(
        qc_variants.gnomad_af, qc_variants.allele_balance
    )
    qc_variants["pop_ancestry_prior"] = mk(pop_ancestry_prior)(
        qc_variants.chrom, qc_variants.gnomad_af
    )
    qc_variants["pop_bottleneck_adj"] = mk(pop_bottleneck_adj)(
        qc_variants.gnomad_af, qc_variants.pos
    )
    qc_variants["pop_founder_flag"] = mk(pop_founder_flag)(
        qc_variants.pop_af_log, qc_variants.pop_hwe_excess
    )
    qc_variants["pop_selection_index"] = mk(pop_selection_index)(
        qc_variants.pop_af_log, qc_variants.pop_ancestry_prior
    )
    qc_variants["pop_singleton_boost"] = mk(pop_singleton_boost)(
        qc_variants.pop_rarity_bin, qc_variants.depth
    )
    qc_variants["pop_constraint_ratio"] = mk(pop_constraint_ratio)(
        qc_variants.gene, qc_variants.pop_af_log
    )
    qc_variants["pop_maf_penalized"] = mk(pop_maf_penalized)(
        qc_variants.pop_bottleneck_adj, qc_variants.pop_rarity_bin
    )
    qc_variants["pop_freq_evidence"] = mk(pop_freq_evidence)(
        qc_variants.pop_selection_index,
        qc_variants.pop_singleton_boost,
        qc_variants.pop_maf_penalized,
    )
    qc_variants["pop_cohort_enrichment"] = mk(pop_cohort_enrichment)(
        qc_variants.pop_constraint_ratio, qc_variants.pop_founder_flag
    )
    qc_variants["pop_benign_stand_alone"] = mk(pop_benign_stand_alone)(
        qc_variants.pop_rarity_bin, qc_variants.pop_bottleneck_adj
    )
    qc_variants["pop_moderate_rarity"] = mk(pop_moderate_rarity)(
        qc_variants.pop_rarity_bin, qc_variants.pop_constraint_ratio
    )
    qc_variants["pop_bayesian_lr"] = mk(pop_bayesian_lr)(
        qc_variants.pop_freq_evidence,
        qc_variants.pop_cohort_enrichment,
        qc_variants.pop_benign_stand_alone,
    )
    qc_variants["pop_confidence_band"] = mk(pop_confidence_band)(
        qc_variants.pop_hwe_excess,
        qc_variants.pop_ancestry_prior,
        qc_variants.pop_moderate_rarity,
    )
    qc_variants["pop_score"] = mk(pop_score)(
        qc_variants.pop_bayesian_lr,
        qc_variants.pop_confidence_band,
        qc_variants.pop_moderate_rarity,
    )

    # Branch B: Protein & Structural Impact (17 ops)
    qc_variants["prot_codon_shift"] = mk(prot_codon_shift)(
        qc_variants.transcript_pos, qc_variants.ref, qc_variants.alt
    )
    qc_variants["prot_hydropathy_delta"] = mk(prot_hydropathy_delta)(
        qc_variants.aa_ref, qc_variants.aa_alt
    )
    qc_variants["prot_charge_delta"] = mk(prot_charge_delta)(
        qc_variants.aa_ref, qc_variants.aa_alt
    )
    qc_variants["prot_size_delta"] = mk(prot_size_delta)(
        qc_variants.aa_ref, qc_variants.aa_alt
    )
    qc_variants["prot_helix_propensity"] = mk(prot_helix_propensity)(
        qc_variants.aa_ref, qc_variants.aa_alt
    )
    qc_variants["prot_sheet_propensity"] = mk(prot_sheet_propensity)(
        qc_variants.prot_hydropathy_delta, qc_variants.prot_size_delta
    )
    qc_variants["prot_active_site_dist"] = mk(prot_active_site_dist)(
        qc_variants.transcript_pos, qc_variants.gene
    )
    qc_variants["prot_disulfide_risk"] = mk(prot_disulfide_risk)(
        qc_variants.aa_ref, qc_variants.aa_alt, qc_variants.prot_charge_delta
    )
    qc_variants["prot_proline_break"] = mk(prot_proline_break)(
        qc_variants.prot_helix_propensity, qc_variants.prot_codon_shift
    )
    qc_variants["prot_folding_penalty"] = mk(
        folding_fn, name="prot_folding_penalty", batch=fg.Batch(max_items=32)
    )(
        qc_variants.prot_hydropathy_delta,
        qc_variants.prot_charge_delta,
        qc_variants.prot_size_delta,
        qc_variants.prot_helix_propensity,
    )
    qc_variants["prot_domain_disruption"] = mk(prot_domain_disruption)(
        qc_variants.prot_active_site_dist, qc_variants.prot_folding_penalty
    )
    qc_variants["prot_stability_ddg"] = mk(prot_stability_ddg)(
        qc_variants.prot_folding_penalty,
        qc_variants.prot_sheet_propensity,
        qc_variants.prot_disulfide_risk,
    )
    qc_variants["prot_interface_impact"] = mk(prot_interface_impact)(
        qc_variants.prot_active_site_dist, qc_variants.prot_proline_break
    )
    qc_variants["prot_conservation_score"] = mk(prot_conservation_score)(
        qc_variants.cadd_raw, qc_variants.prot_folding_penalty
    )
    qc_variants["prot_missense_damage"] = mk(prot_missense_damage)(
        qc_variants.prot_domain_disruption,
        qc_variants.prot_stability_ddg,
        qc_variants.prot_interface_impact,
    )
    qc_variants["prot_truncation_impact"] = mk(prot_truncation_impact)(
        qc_variants.prot_codon_shift,
        qc_variants.indel_severity,
        qc_variants.prot_conservation_score,
    )
    qc_variants["prot_score"] = mk(prot_score)(
        qc_variants.prot_missense_damage,
        qc_variants.prot_truncation_impact,
        qc_variants.prot_conservation_score,
    )

    # Branch C: Regulatory & Splice Motif (17 ops)
    qc_variants["reg_donor_pwm"] = mk(reg_donor_pwm)(qc_variants.flank_seq)
    qc_variants["reg_acceptor_pwm"] = mk(reg_acceptor_pwm)(qc_variants.flank_seq)
    qc_variants["reg_branchpoint_dist"] = mk(reg_branchpoint_dist)(qc_variants.exon_dist)
    qc_variants["reg_ese_density"] = mk(reg_ese_density)(qc_variants.flank_seq)
    qc_variants["reg_ess_density"] = mk(reg_ess_density)(qc_variants.flank_seq)
    qc_variants["reg_cryptic_splice"] = mk(reg_cryptic_splice)(
        qc_variants.reg_donor_pwm, qc_variants.reg_acceptor_pwm, qc_variants.exon_dist
    )
    qc_variants["reg_exon_skip_risk"] = mk(reg_exon_skip_risk)(
        qc_variants.reg_ese_density,
        qc_variants.reg_ess_density,
        qc_variants.reg_branchpoint_dist,
    )
    qc_variants["reg_promoter_decay"] = mk(reg_promoter_decay)(qc_variants.transcript_pos)
    qc_variants["reg_enhancer_overlap"] = mk(reg_enhancer_overlap)(
        qc_variants.gc_content, qc_variants.pos
    )
    qc_variants["reg_ctcf_disruption"] = mk(reg_ctcf_disruption)(
        qc_variants.flank_seq, qc_variants.gc_content
    )
    qc_variants["reg_tfbs_delta"] = mk(reg_tfbs_delta)(
        qc_variants.reg_promoter_decay,
        qc_variants.reg_enhancer_overlap,
        qc_variants.reg_ctcf_disruption,
    )
    qc_variants["reg_chromatin_open"] = mk(reg_chromatin_open)(
        qc_variants.reg_enhancer_overlap, qc_variants.reg_promoter_decay
    )
    qc_variants["reg_utr_stability"] = mk(reg_utr_stability)(
        qc_variants.transcript_pos, qc_variants.gc_content
    )
    qc_variants["reg_mirna_seed_hit"] = mk(reg_mirna_seed_hit)(
        qc_variants.flank_seq, qc_variants.reg_utr_stability
    )
    qc_variants["reg_splice_composite"] = mk(reg_splice_composite)(
        qc_variants.reg_cryptic_splice,
        qc_variants.reg_exon_skip_risk,
        qc_variants.reg_branchpoint_dist,
    )
    qc_variants["reg_cis_regulatory"] = mk(reg_cis_regulatory)(
        qc_variants.reg_tfbs_delta,
        qc_variants.reg_chromatin_open,
        qc_variants.reg_mirna_seed_hit,
    )
    qc_variants["reg_score"] = mk(reg_score)(
        qc_variants.reg_splice_composite, qc_variants.reg_cis_regulatory
    )

    # Branch D: Clinical Evidence & ACMG (17 ops)
    qc_variants["clin_pvs1_weight"] = mk(clin_pvs1_weight)(
        qc_variants.indel_severity, qc_variants.exon_dist
    )
    qc_variants["clin_ps1_weight"] = mk(clin_ps1_weight)(
        qc_variants.gene, qc_variants.cadd_raw
    )
    qc_variants["clin_pm2_weight"] = mk(clin_pm2_weight)(qc_variants.gnomad_af)
    qc_variants["clin_pp3_weight"] = mk(clin_pp3_weight)(qc_variants.cadd_raw)
    qc_variants["clin_ba1_weight"] = mk(clin_ba1_weight)(qc_variants.gnomad_af)
    qc_variants["clin_bs1_weight"] = mk(clin_bs1_weight)(
        qc_variants.gnomad_af, qc_variants.gene
    )
    qc_variants["clin_bp4_weight"] = mk(clin_bp4_weight)(
        qc_variants.cadd_raw, qc_variants.indel_severity
    )
    qc_variants["clin_penetrance_est"] = mk(clin_penetrance_est)(
        qc_variants.gene, qc_variants.gnomad_af
    )
    qc_variants["clin_inheritance_fit"] = mk(clin_inheritance_fit)(
        qc_variants.gene, qc_variants.allele_balance
    )
    qc_variants["clin_lit_citation_score"] = mk(clin_lit_citation_score)(
        qc_variants.gene, qc_variants.cadd_raw
    )
    qc_variants["clin_pathogenic_sum"] = mk(clin_pathogenic_sum)(
        qc_variants.clin_pvs1_weight,
        qc_variants.clin_ps1_weight,
        qc_variants.clin_pm2_weight,
        qc_variants.clin_pp3_weight,
    )
    qc_variants["clin_benign_sum"] = mk(clin_benign_sum)(
        qc_variants.clin_ba1_weight,
        qc_variants.clin_bs1_weight,
        qc_variants.clin_bp4_weight,
    )
    qc_variants["clin_conflict_index"] = mk(clin_conflict_index)(
        qc_variants.clin_pathogenic_sum, qc_variants.clin_benign_sum
    )
    qc_variants["clin_curation_age_factor"] = mk(clin_curation_age_factor)(
        qc_variants.clin_lit_citation_score, qc_variants.clin_inheritance_fit
    )
    qc_variants["clin_acmg_points"] = mk(clin_acmg_points)(
        qc_variants.clin_pathogenic_sum,
        qc_variants.clin_benign_sum,
        qc_variants.clin_penetrance_est,
    )
    qc_variants["clin_acmg_class"] = mk(clin_acmg_class)(qc_variants.clin_acmg_points)
    qc_variants["clin_score"] = mk(clin_score)(
        qc_variants.clin_acmg_points,
        qc_variants.clin_curation_age_factor,
        qc_variants.clin_conflict_index,
    )

    # Stage 3: Fan-In Synthesis (8 ops)
    qc_variants["synth_bio_impact"] = mk(synth_bio_impact)(
        qc_variants.prot_score, qc_variants.reg_score
    )
    qc_variants["synth_pop_clin"] = mk(synth_pop_clin)(
        qc_variants.pop_score, qc_variants.clin_score
    )
    qc_variants["synth_integrated_risk"] = mk(
        synth_integrated_risk, batch=fg.Batch(max_items=32)
    )(
        qc_variants.synth_bio_impact,
        qc_variants.synth_pop_clin,
        qc_variants.qc_score,
    )
    qc_variants["synth_uncertainty"] = mk(synth_uncertainty)(
        qc_variants.pop_confidence_band,
        qc_variants.clin_conflict_index,
        qc_variants.depth_confidence,
    )
    qc_variants["synth_cal_prob"] = mk(synth_cal_prob)(
        qc_variants.synth_integrated_risk, qc_variants.synth_uncertainty
    )
    qc_variants["synth_actionability"] = mk(synth_actionability)(
        qc_variants.synth_cal_prob, qc_variants.clin_acmg_class, qc_variants.gene
    )
    qc_variants["synth_priority_rank"] = mk(synth_priority_rank)(
        qc_variants.synth_actionability, qc_variants.synth_integrated_risk
    )
    qc_variants["synth_qualifies_report"] = mk(synth_qualifies_report)(
        qc_variants.synth_priority_rank, qc_variants.synth_cal_prob
    )

    # Stage 4: 1->N Expansion + 8 Therapy ops
    gene_findings = p.table(
        "gene_findings",
        mk(expand_gene_findings)(
            qc_variants.id,
            qc_variants.patient_id,
            qc_variants.gene,
            qc_variants.clin_acmg_class,
            qc_variants.synth_cal_prob,
            qc_variants.synth_actionability,
            qc_variants.synth_qualifies_report,
        ),
    )
    gene_findings["gf_drug_match"] = mk(gf_drug_match)(
        gene_findings.therapy, gene_findings.actionability
    )
    gene_findings["gf_dose_factor"] = mk(gf_dose_factor)(
        gene_findings.therapy, gene_findings.rank_in_variant
    )
    gene_findings["gf_efficacy_score"] = mk(gf_efficacy_score)(
        gene_findings.gf_drug_match, gene_findings.cal_prob
    )
    gene_findings["gf_toxicity_risk"] = mk(gf_toxicity_risk)(
        gene_findings.therapy, gene_findings.gf_dose_factor
    )
    gene_findings["gf_trial_eligible"] = mk(gf_trial_eligible)(
        gene_findings.acmg_cls, gene_findings.cal_prob
    )
    gene_findings["gf_evidence_tier"] = mk(gf_evidence_tier)(
        gene_findings.acmg_cls, gene_findings.gf_drug_match
    )
    gene_findings["gf_net_benefit"] = mk(gf_net_benefit)(
        gene_findings.gf_efficacy_score,
        gene_findings.gf_toxicity_risk,
        gene_findings.gf_dose_factor,
    )
    gene_findings["gf_summary_tag"] = mk(gf_summary_tag)(
        gene_findings.gene, gene_findings.therapy, gene_findings.gf_evidence_tier
    )

    # Stage 5: Join view with patients + 8 triage ops + 1 stream Value
    cohort_findings = p.view(
        "cohort_findings",
        "SELECT gf._id, gf.variant_id, gf.gene, gf.therapy, "
        "gf.gf_net_benefit, gf.gf_evidence_tier, gf.gf_trial_eligible, "
        "p.age, p.sex, p.ancestry, p.phenotype_code, p.egfr, p.family_history "
        "FROM gene_findings gf JOIN patients p ON gf.patient_id = p._id",
    )
    cohort_findings["cf_renal_adjust"] = mk(cf_renal_adjust)(
        cohort_findings.egfr, cohort_findings.therapy
    )
    cohort_findings["cf_age_risk"] = mk(cf_age_risk)(
        cohort_findings.age, cohort_findings.gf_evidence_tier
    )
    cohort_findings["cf_family_boost"] = mk(cf_family_boost)(
        cohort_findings.family_history, cohort_findings.gf_evidence_tier
    )
    cohort_findings["cf_contraindication"] = mk(cf_contraindication)(
        cohort_findings.egfr, cohort_findings.age, cohort_findings.therapy
    )
    cohort_findings["cf_adjusted_benefit"] = mk(cf_adjusted_benefit)(
        cohort_findings.gf_net_benefit,
        cohort_findings.cf_renal_adjust,
        cohort_findings.cf_family_boost,
        cohort_findings.cf_contraindication,
    )
    cohort_findings["cf_urgency_tier"] = mk(cf_urgency_tier)(
        cohort_findings.cf_adjusted_benefit,
        cohort_findings.cf_age_risk,
        cohort_findings.gf_trial_eligible,
    )
    cohort_findings["cf_billing_code"] = mk(cf_billing_code)(
        cohort_findings.cf_urgency_tier, cohort_findings.phenotype_code
    )
    cohort_findings["cf_clinician_note"] = mk(cf_clinician_note)(
        cohort_findings.gene,
        cohort_findings.therapy,
        cohort_findings.cf_urgency_tier,
        cohort_findings.cf_adjusted_benefit,
        cohort_findings.cf_contraindication,
    )

    # Stream-to-Value rollup on gene_findings (avoids Bug #2: JOIN view -> stream _pos order on warm rerun)
    summary = mk(cohort_summary)(gene_findings)
    return (variants, qc_variants, gene_findings, cohort_findings, summary), len(op_names)


def job_call_stats(p: fg.Project, job_id: str) -> dict[str, Any]:
    rows = p.sql(
        "SELECT op, status, rows_in, rows_out, rows_cached, wait_s, worker_s, transfer_s "
        "FROM fg.calls WHERE job = :j",
        {"j": job_id},
    ).to_pylist()
    ops_executed = {r["op"] for r in rows if (r["rows_out"] or 0) > 0}
    ops_fully_cached = {
        r["op"]
        for r in rows
        if (r["rows_cached"] or 0) > 0 and (r["rows_out"] or 0) == 0
    }
    return {
        "total_calls": len(rows),
        "ops_seen": len({r["op"] for r in rows}),
        "ops_executed": ops_executed,
        "ops_fully_cached": ops_fully_cached,
        "rows_in": sum(r["rows_in"] or 0 for r in rows),
        "rows_out": sum(r["rows_out"] or 0 for r in rows),
        "rows_cached": sum(r["rows_cached"] or 0 for r in rows),
        "wait_s": round(sum(r["wait_s"] or 0.0 for r in rows), 3),
        "worker_s": round(sum(r["worker_s"] or 0.0 for r in rows), 3),
        "transfer_s": round(sum(r["transfer_s"] or 0.0 for r in rows), 3),
    }


def main() -> None:
    print("=== Pipeline 1: 106-Op Clinical Genomics Variant Annotation DAG ===")
    timings: dict[str, float] = {}

    with tempfile.TemporaryDirectory(prefix="fg_p1_genomics_") as tmpdir:
        # Phase 1: Project setup, data load, graph wiring, diagram
        t0 = time.perf_counter()
        p = fg.project("genomics_cohort", store=tmpdir)
        patients = p.table("patients", make_patients(200))
        variants = p.table("variants", make_variants(300, n_patients=200))
        targets, n_ops = wire_pipeline(p, patients, variants, folding_fn=prot_folding_penalty_v1)
        variants_t, qc_variants_t, gene_findings_t, cohort_findings_t, summary_v = targets
        assert n_ops == 107, f"Expected 107 ops, got {n_ops}"
        diag = p.diagram(variants_t, qc_variants_t, gene_findings_t, cohort_findings_t, summary_v)
        timings["phase1_define_and_diagram"] = time.perf_counter() - t0
        print(
            f"[Phase 1] Defined {n_ops} ops + 1 join view + diagram "
            f"(boxes={len(diag.get('boxes', []))}, edges={len(diag.get('edges', []))}) "
            f"in {timings['phase1_define_and_diagram']:.3f}s"
        )

        # Phase 2: Cold full run
        t0 = time.perf_counter()
        j1 = p.run(
            variants_t, qc_variants_t, gene_findings_t, cohort_findings_t, summary_v,
            name="cold_full_106op",
        ).wait(180)
        timings["phase2_cold_run"] = time.perf_counter() - t0
        assert j1.status == "succeeded", f"Cold run failed: {j1.status}"

        s1 = job_call_stats(p, j1.id)
        qc_cnt = p.sql("SELECT count(*) AS n FROM qc_variants").to_pylist()[0]["n"]
        gf_cnt = p.sql("SELECT count(*) AS n FROM gene_findings").to_pylist()[0]["n"]
        cf_cnt = p.sql("SELECT count(*) AS n FROM cohort_findings").to_pylist()[0]["n"]
        sum_v1 = p.get(summary_v)
        assert 150 <= qc_cnt <= 300, f"Unexpected qc_variants count: {qc_cnt}"
        assert gf_cnt > 0 and gf_cnt == cf_cnt, f"Join mismatch: gf={gf_cnt}, cf={cf_cnt}"
        assert sum_v1["total_findings"] == cf_cnt, f"Summary mismatch: {sum_v1} vs {cf_cnt}"
        print(
            f"[Phase 2] Cold run succeeded in {timings['phase2_cold_run']:.3f}s | "
            f"variants=300 -> qc={qc_cnt} -> findings={gf_cnt} | "
            f"calls={s1['total_calls']} rows_out={s1['rows_out']} "
            f"wait_s={s1['wait_s']} worker_s={s1['worker_s']} transfer_s={s1['transfer_s']}"
        )
        print(f"          v1 summary={sum_v1}")

        # Phase 3: Warm rerun (0 recompute expected)
        t0 = time.perf_counter()
        j2 = p.run(
            variants_t, qc_variants_t, gene_findings_t, cohort_findings_t, summary_v,
            name="warm_rerun_106op",
        ).wait(120)
        timings["phase3_warm_rerun"] = time.perf_counter() - t0
        assert j2.status == "succeeded", f"Warm rerun failed: {j2.status}"
        s2 = job_call_stats(p, j2.id)
        sum_v1_warm = p.get(summary_v)
        assert sum_v1_warm == sum_v1, f"Warm summary drifted: {sum_v1_warm} vs {sum_v1}"
        assert s2["rows_out"] == 0, f"Expected 0 computed rows on warm rerun, got {s2}"
        print(
            f"[Phase 3] Warm rerun succeeded in {timings['phase3_warm_rerun']:.3f}s | "
            f"calls={s2['total_calls']} rows_out={s2['rows_out']} rows_cached={s2['rows_cached']}"
        )

        # Phase 4: Single-use ad-hoc SQL inspection
        t0 = time.perf_counter()
        top_genes_sql = p.sql(
            "SELECT gene, count(*) AS findings, round(avg(cf_adjusted_benefit), 4) AS avg_ben "
            "FROM cohort_findings GROUP BY gene ORDER BY findings DESC, gene ASC LIMIT 5"
        ).to_pylist()
        ancestry_sql = p.sql(
            "SELECT ancestry, cf_urgency_tier, count(*) AS n "
            "FROM cohort_findings GROUP BY ancestry, cf_urgency_tier ORDER BY ancestry, cf_urgency_tier"
        ).to_pylist()
        slowest_ops = p.sql(
            "SELECT op, sum(worker_s) AS ws, sum(wait_s) AS wait, sum(transfer_s) AS xfer, count(*) AS calls "
            "FROM fg.calls WHERE job = :j GROUP BY op ORDER BY ws DESC LIMIT 5",
            {"j": j1.id},
        ).to_pylist()
        timings["phase4_adhoc_sql"] = time.perf_counter() - t0
        assert len(top_genes_sql) == 5 and len(ancestry_sql) > 0
        print(f"[Phase 4] Ad-hoc SQL (3 queries) in {timings['phase4_adhoc_sql']:.3f}s")
        print(f"          Top genes: {top_genes_sql[:3]}")
        print(f"          Slowest ops (cold): {[(r['op'], round(r['ws'] or 0, 4), round(r['wait'] or 0, 4)) for r in slowest_ops]}")

        # Phase 5: Mid-DAG overwrite (prot_folding_penalty v1 -> v2)
        t0 = time.perf_counter()
        targets_v2, _ = wire_pipeline(p, patients, variants, folding_fn=prot_folding_penalty_v2)
        v_t2, qc_t2, gf_t2, cf_t2, sum_v2_ref = targets_v2
        j3 = p.run(
            v_t2, qc_t2, gf_t2, cf_t2, sum_v2_ref,
            name="mid_dag_overwrite_v2",
        ).wait(180)
        timings["phase5_mid_dag_overwrite"] = time.perf_counter() - t0
        assert j3.status == "succeeded", f"Mid-DAG overwrite run failed: {j3.status}"
        s3 = job_call_stats(p, j3.id)
        sum_v2 = p.get(sum_v2_ref)
        # Verify upstream & unaffected branches stayed cached
        unaffected_samples = [
            "gc_content", "qc_pass", "pop_score", "reg_score", "clin_score",
            "prot_hydropathy_delta", "prot_sheet_propensity", "prot_active_site_dist",
        ]
        for op_name in unaffected_samples:
            assert op_name not in s3["ops_executed"], (
                f"Unaffected op {op_name} unexpectedly recomputed on mid-DAG overwrite!"
            )
        # Verify overwritten op and downstream cone DID recompute
        for op_name in ["prot_folding_penalty", "prot_score", "synth_bio_impact", "synth_integrated_risk"]:
            assert op_name in s3["ops_executed"], (
                f"Expected downstream op {op_name} to recompute after overwrite!"
            )
        assert sum_v2 != sum_v1, f"Expected cohort summary to change after v2 overwrite: {sum_v2} == {sum_v1}"
        print(
            f"[Phase 5] Mid-DAG overwrite succeeded in {timings['phase5_mid_dag_overwrite']:.3f}s | "
            f"ops_recomputed={len(s3['ops_executed'])}/106, rows_out={s3['rows_out']} "
            f"(vs cold {s1['rows_out']}) | v2 summary={sum_v2}"
        )

        # Phase 6: Incremental append (+30 new variants) & rerun
        t0 = time.perf_counter()
        variants.append(make_variants(30, n_patients=200, start=300, seed=999))
        j4 = p.run(
            v_t2, qc_t2, gf_t2, cf_t2, sum_v2_ref,
            name="incremental_append_30",
        ).wait(180)
        timings["phase6_incremental_append"] = time.perf_counter() - t0
        assert j4.status == "succeeded", f"Incremental append failed: {j4.status}"
        s4 = job_call_stats(p, j4.id)
        total_vars = p.sql("SELECT count(*) AS n FROM variants").to_pylist()[0]["n"]
        qc_cnt_after = p.sql("SELECT count(*) AS n FROM qc_variants").to_pylist()[0]["n"]
        sum_after = p.get(sum_v2_ref)
        assert total_vars == 330
        assert qc_cnt_after > qc_cnt
        assert sum_after["total_findings"] >= sum_v2["total_findings"]
        # Check Stage 1 ops only computed 30 rows (the new ones!)
        gc_calls = p.sql(
            "SELECT sum(rows_out) AS out, sum(rows_cached) AS cached FROM fg.calls "
            "WHERE job = :j AND op = 'gc_content'",
            {"j": j4.id},
        ).to_pylist()[0]
        assert (gc_calls["out"] or 0) == 30, f"Expected 30 new rows for gc_content, got {gc_calls}"
        print(
            f"[Phase 6] Incremental append (+30 variants) succeeded in {timings['phase6_incremental_append']:.3f}s | "
            f"variants=330 qc={qc_cnt_after} findings={sum_after['total_findings']} | "
            f"gc_content out={gc_calls['out']} cached={gc_calls['cached']} | total rows_out={s4['rows_out']}"
        )

    print("\n--- Pipeline 1 Timings Summary ---")
    for k, v in timings.items():
        print(f"  {k}: {v:.3f}s")


if __name__ == "__main__":
    main()
