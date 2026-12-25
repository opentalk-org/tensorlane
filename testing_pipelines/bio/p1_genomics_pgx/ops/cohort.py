import random
from collections.abc import Iterator

from ops._types import DrugRule, GenePanelEntry, VariantCall

GENES = tuple(f"GENE_{i:03d}" for i in range(250))
PATHWAYS = (
    "CYP450_METABOLISM",
    "DNA_REPAIR",
    "ION_CHANNEL",
    "ONCOGENE_SIGNALING",
    "IMMUNE_CHECKPOINT",
    "LIPID_TRANSPORT",
    "CARDIAC_SARCOMERE",
    "NEUROTRANSMITTER",
)
CONSEQUENCES = (
    "synonymous",
    "intronic",
    "missense",
    "inframe_indel",
    "splice_site",
    "frameshift",
    "nonsense",
)
BASES = ("A", "C", "G", "T")
DRUGS = (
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
)


def make_gene_panel() -> Iterator[GenePanelEntry]:
    rng = random.Random(101)
    for i, gene in enumerate(GENES):
        yield GenePanelEntry(
            id=gene,
            gene=gene,
            pathway=PATHWAYS[i % len(PATHWAYS)],
            pli_score=round(rng.uniform(0.05, 0.999), 4),
            haploinsufficient=i % 5 == 0,
            panel_tier=1 if i < 60 else 2 if i < 160 else 3,
        )


def make_drug_rules() -> Iterator[DrugRule]:
    for i in range(60):
        gene = GENES[i]
        c_class = ["LOF", "MODERATE", "SPLICE"][i % 3]
        df = round(0.25 + 0.25 * (i % 3), 2)
        yield DrugRule(
            id=f"rule_{i:03d}",
            gene=gene,
            consequence_class=c_class,
            drug_name=DRUGS[i % len(DRUGS)],
            dose_factor=df,
            clinical_note=f"Adjust {DRUGS[i % len(DRUGS)]} dosing for {gene} ({c_class})",
        )


def make_variants(start_idx: int, count: int, seed: int) -> Iterator[VariantCall]:
    rng = random.Random(seed)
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
        af = (
            round(rng.uniform(1e-5, 0.002), 6)
            if r < 0.12
            else round(rng.uniform(0.005, 0.45), 5)
        )
        cons_idx = min(
            len(CONSEQUENCES) - 1, int((rng.random() ** 1.8) * len(CONSEQUENCES))
        )
        cons = CONSEQUENCES[cons_idx]

        yield VariantCall(
            id=f"var_{idx:06d}",
            chrom=chrom,
            pos=pos,
            ref=ref,
            alt=alt,
            gene=gene,
            depth=depth,
            alt_reads=alt_reads,
            qual=qual,
            mq=mq,
            af=af,
            consequence_raw=cons,
            cohort_id=f"COHORT_{idx % 8}",
        )
