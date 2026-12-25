import math


def reg_donor_pwm(flank_seq: str) -> float:
    hits = (
        flank_seq.count("GTAAG")
        + flank_seq.count("GTGAG")
        + 0.5 * flank_seq.count("GT")
    )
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
    return round(
        max(
            0.05,
            min(1.0, 0.5 * (1.0 - pop_conf) + 0.3 * conflict + 0.2 * (1.0 - dconf)),
        ),
        4,
    )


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
