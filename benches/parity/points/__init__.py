"""Point registry and tier selection. Importing this package registers every family."""

from . import a, b, c, d, e, f, i, j, p, r  # noqa: F401
from dataclasses import replace

from .base import REGISTRY, Point

# Families P, B and E also run in the hosted-sqlite-r2 deployment under the same case ID plus
# "h" (DESIGN.md "Deployments"); fewer pairs keep the standard tier near its time budget.
HOSTED_FAMILIES = ("P", "B", "E")
for _p in [p for p in REGISTRY.values() if p.family in HOSTED_FAMILIES and not p.unsupported]:
    REGISTRY[_p.id + "h"] = replace(_p, id=_p.id + "h", deployment="hosted", min_pairs=min(_p.min_pairs, 4),
                                    max_pairs=min(_p.max_pairs, 6), rtt_pair=_p.rtt_pair + "h" if _p.rtt_pair else "")

# The smoke tier (DESIGN.md "Tiers"): P plus one short point each of A/B/C/D/E, three pairs each;
# its gate is request counts, the ratios are indicative only.
SMOKE = ["P1", "P2", "P5", "P6", "A1", "B10", "C1", "D2", "E6"]
SMOKE_PAIRS = 3


def select(tier: str, ids: list[str]) -> list[Point]:
    if ids:
        missing = [i for i in ids if i not in REGISTRY]
        if missing:
            raise SystemExit(f"unknown points: {', '.join(missing)}")
        return [REGISTRY[i] for i in ids]
    if tier == "smoke":
        chosen = [REGISTRY[i] for i in SMOKE]
        for p in chosen:
            p.min_pairs = p.max_pairs = SMOKE_PAIRS
        return chosen
    return list(REGISTRY.values())
