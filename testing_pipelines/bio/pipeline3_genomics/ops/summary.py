from collections.abc import Iterator

from ops._types import CohortReleaseRow, GeneBurdenRow


def gene_burden_stream(genes: Iterator[str], scores: Iterator[float]) -> GeneBurdenRow:
    count = high = 0
    peak = 0.0
    for gene, score in zip(genes, scores, strict=True):
        count += 1
        high += score >= 22.0
        peak = max(peak, score)
    if not count:
        raise ValueError("empty gene group")
    return GeneBurdenRow(f"burden:{gene}", count, high, round(peak, 3))


def cohort_release_stream(rows: Iterator[str]) -> Iterator[CohortReleaseRow]:
    tiers: dict[str, int] = {}
    total = 0
    for tier in rows:
        total += 1
        tiers[tier] = tiers.get(tier, 0) + 1
    for tier, count in sorted(tiers.items()):
        yield CohortReleaseRow(f"tier:{tier}", tier, count, round(count / total, 4))
