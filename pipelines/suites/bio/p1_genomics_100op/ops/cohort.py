"""Seeded synthetic cohorts shared by the independent annotation branches."""

import random
from collections.abc import Iterator

from ops._types import Patient, VariantInput

GENES = (
    "BRCA1",
    "BRCA2",
    "TP53",
    "EGFR",
    "KRAS",
    "BRAF",
    "ALK",
    "PIK3CA",
    "MLH1",
    "MSH2",
    "LDLR",
    "MYH7",
)
ANCESTRIES = ("EUR", "AFR", "EAS", "SAS", "AMR")
PHENOTYPES = ("ONC-BR", "ONC-LU", "CARD-HCM", "MET-FH", "ONC-CR", "NEURO-EP")
BASES = "ACGT"
AMINO_ACIDS = "ACDEFGHIKLMNPQRSTVWY"


def make_patients(n: int = 200, seed: int = 42) -> Iterator[Patient]:
    rng = random.Random(seed)
    for i in range(n):
        yield Patient(
            id=f"P{i:04d}",
            age=rng.randint(18, 86),
            sex=rng.choice(["F", "M"]),
            ancestry=rng.choice(ANCESTRIES),
            phenotype_code=rng.choice(PHENOTYPES),
            family_history=rng.random() < 0.35,
            egfr=round(rng.uniform(25.0, 115.0), 1),
            med_count=rng.randint(0, 7),
        )


def make_variants(
    n: int = 300, n_patients: int = 200, start: int = 0, seed: int = 101
) -> Iterator[VariantInput]:
    rng = random.Random(seed + start)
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
        yield VariantInput(
            id=f"V{i:05d}",
            patient_id=f"P{rng.randrange(n_patients):04d}",
            chrom=f"chr{rng.randint(1, 22)}",
            pos=rng.randint(100000, 150000000),
            ref=ref,
            alt=alt,
            flank_seq=flank,
            depth=depth,
            alt_reads=alt_reads,
            qual=qual,
            gnomad_af=gnomad_af,
            cadd_raw=round(rng.uniform(-1.0, 9.5), 3),
            gene=rng.choice(GENES),
            transcript_pos=rng.randint(1, 4500),
            exon_dist=rng.randint(0, 60),
            aa_ref=rng.choice(AMINO_ACIDS),
            aa_alt=rng.choice(AMINO_ACIDS),
        )
