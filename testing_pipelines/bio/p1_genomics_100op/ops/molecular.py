import math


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
    return round(
        min(1.0, (1.0 / (1.0 + gnomad_af * 500.0)) * (0.9 + 0.005 * ch_num)), 4
    )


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


def prot_codon_shift(transcript_pos: int, ref: str, alt: str) -> float:
    frame = transcript_pos % 3
    indel = abs(len(ref) - len(alt))
    if indel % 3 != 0:
        return 1.0
    return round(0.45 + 0.15 * frame, 4)


def prot_hydropathy_delta(aa_ref: str, aa_alt: str) -> float:
    h = {
        "A": 1.8,
        "C": 2.5,
        "D": -3.5,
        "E": -3.5,
        "F": 2.8,
        "G": -0.4,
        "H": -3.2,
        "I": 4.5,
        "K": -3.9,
        "L": 3.8,
        "M": 1.9,
        "N": -3.5,
        "P": -1.6,
        "Q": -3.5,
        "R": -4.5,
        "S": -0.8,
        "T": -0.7,
        "V": 4.2,
        "W": -0.9,
        "Y": -1.3,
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


def prot_folding_penalty(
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
