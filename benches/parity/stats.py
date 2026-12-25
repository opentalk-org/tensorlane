"""Paired-trial statistics (docs/requirements.md "Python parity", item 3).

Trials run in ABBA blocks (tl, py, py, tl), which cancels linear drift within a block. Trial i of
each contender forms pair i. The estimate is the ratio of matching quantiles T_tl / T_py; its
95% interval comes from bootstrap resampling of pair indices. Parity needs the upper bound <= 1
at p50, and at p95 too when at least `P95_MIN` pairs exist (fewer pairs make p95 the maximum).
A lower bound above 1 is "slower"; an interval containing 1 is "inconclusive"."""

import random

P95_MIN = 20
RESAMPLES = 4000
SEED = 20261219  # fixed so a report is reproducible from its trials


def quantile(xs: list[float], q: float) -> float:
    s = sorted(xs)
    if not s:
        raise ValueError("no samples")
    pos = (len(s) - 1) * q
    lo, hi = int(pos), min(int(pos) + 1, len(s) - 1)
    return s[lo] + (s[hi] - s[lo]) * (pos - lo)


def ratio_ci(tl: list[float], py: list[float], q: float) -> tuple[float, float, float]:
    """Point estimate and 95% bootstrap interval of quantile(tl, q) / quantile(py, q)."""
    if len(tl) != len(py) or not tl:
        raise ValueError("paired samples required")
    rng = random.Random(SEED)
    n = len(tl)
    ratios = []
    for _ in range(RESAMPLES):
        idx = [rng.randrange(n) for _ in range(n)]
        denominator = quantile([py[i] for i in idx], q)
        ratios.append(quantile([tl[i] for i in idx], q) / denominator if denominator > 0 else float("inf"))
    ratios.sort()
    return quantile(tl, q) / quantile(py, q), ratios[int(0.025 * RESAMPLES)], ratios[int(0.975 * RESAMPLES) - 1]


def order(blocks: int) -> list[str]:
    """Contender sequence for `blocks` ABBA blocks."""
    return ["tl", "py", "py", "tl"] * blocks


def summary(tl: list[float], py: list[float]) -> dict:
    out = {"pairs": len(tl)}
    for name, q in (("p50", 0.5), ("p95", 0.95)):
        estimate, lo, hi = ratio_ci(tl, py, q)
        out[name] = {"tl_s": quantile(tl, q), "py_s": quantile(py, q), "ratio": estimate, "ci": [lo, hi],
                     "claimed": name == "p50" or len(tl) >= P95_MIN}
    return out


def verdict(s: dict) -> str:
    claimed = [s[k] for k in ("p50", "p95") if s[k]["claimed"]]
    if all(c["ci"][1] <= 1 for c in claimed):
        return "passed"
    if any(c["ci"][0] > 1 for c in claimed):
        return "slower"
    return "inconclusive"


def settled(tl: list[float], py: list[float], minimum: int) -> bool:
    """Sequential stopping: enough pairs and the p50 interval excludes 1."""
    if len(tl) < minimum:
        return False
    _, lo, hi = ratio_ci(tl, py, 0.5)
    return hi <= 1 or lo > 1


def drift(reference: float, current: float) -> float:
    return abs(current - reference) / reference
