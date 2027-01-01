"""Path simulation and portfolio risk metrics for synthetic books."""

import asyncio
import hashlib
import math
import random
from collections.abc import Iterator

import numpy as np

from ops._types import McScenario, Portfolio, PortfolioBookSummary, ReturnPath

STRATEGIES = ("EquityLS", "MacroCTA", "StatArb", "CreditRV", "VolArb", "MultiStrat")


def make_portfolios(n: int, seed: int) -> Iterator[Portfolio]:
    rng = random.Random(seed)
    for i in range(n):
        if i % 10 == 0:
            n_scen = rng.randint(180, 300)
        elif i % 3 == 0:
            n_scen = rng.randint(60, 140)
        else:
            n_scen = rng.randint(10, 50)
        horizon = rng.choice([500, 750, 1000, 1500, 2000])
        # Exercise the documented zero-divisor policy on pf_007 and pf_042.
        divisor = 0.0 if i in (7, 42) else round(rng.uniform(1.5, 8.0), 3)
        yield Portfolio(
            id=f"pf_{i:03d}",
            name=f"Book_{i:03d}",
            strategy=STRATEGIES[i % len(STRATEGIES)],
            notional=round(rng.uniform(5e6, 2.5e8), 2),
            n_scenarios=n_scen,
            horizon_len=horizon,
            leverage=round(rng.uniform(1.0, 4.5), 2),
            divisor=divisor,
        )


def validate_portfolio(notional: float, leverage: float) -> float:
    if notional <= 0 or leverage <= 0:
        raise ValueError("notional and leverage must be positive")
    return round(notional * leverage, 2)


async def fetch_pricing_curve(pf_id: str, strategy: str) -> float:
    """Simulate the fixture's pricing service with 5 to 30 ms of latency."""
    await asyncio.sleep(0.005 + (sum(map(ord, pf_id)) % 26) * 0.001)
    index = int(pf_id.removeprefix("pf_"))
    base = {
        "EquityLS": 18.5,
        "MacroCTA": 12.0,
        "StatArb": 9.5,
        "CreditRV": 28.0,
        "VolArb": 35.0,
        "MultiStrat": 21.0,
    }
    return base[strategy] + (index % 7) * 1.25


def compute_risk_budget(
    gross_exposure: float, curve_bps: float, divisor: float
) -> float:
    # The v2 policy leaves exposure undivided on the two zero-divisor books.
    if divisor < 0:
        raise ValueError("negative risk divisor")
    return gross_exposure * (1.0 + curve_bps / 10_000) / (divisor or 1.0)


def batch_regime_calibration(
    exposures: list[float], curves: list[float]
) -> list[float]:
    return [
        round(0.008 + 0.00012 * bps + 0.0005 * math.log1p(exp / 1e7), 6)
        for exp, bps in zip(exposures, curves, strict=True)
    ]


def expand_mc_scenarios(
    pf_id: str,
    n_scenarios: int,
    horizon_len: int,
    vol_scale: float,
    risk_budget: float,
) -> Iterator[McScenario]:
    if horizon_len < 1 or n_scenarios < 1:
        raise ValueError(f"{pf_id} requires a positive horizon and scenario count")
    regimes = ("normal", "vol_spike", "crash_tail")
    for index in range(n_scenarios):
        yield McScenario(
            pf_id,
            index,
            regimes[index % len(regimes)],
            risk_budget,
            horizon_len,
            vol_scale,
        )


def simulate_path(
    pf_id: str, index: int, regime: str, vol_scale: float, horizon_len: int, seed: int
) -> ReturnPath:
    # A longer horizon or a different delivery order cannot shift other paths.
    book_seed = int.from_bytes(
        hashlib.blake2b(pf_id.encode(), digest_size=8).digest(), "big"
    )
    rng = np.random.default_rng([seed, book_seed, index])
    multiplier = {"normal": 1.0, "vol_spike": 1.45, "crash_tail": 1.95}[regime]
    drift = -0.0004 if regime == "crash_tail" else 0.0001
    returns = rng.normal(drift, vol_scale * multiplier, size=horizon_len)
    if regime != "normal":
        returns += rng.binomial(1, 0.015, size=horizon_len) * rng.normal(
            -0.04, 0.02, size=horizon_len
        )
    return ReturnPath(returns.tolist())


def calc_var_cvar(
    returns: list[float], risk_budget: float
) -> tuple[float, float, float]:
    """Use empirical quantiles and average the worst 1% of the path."""
    sorted_returns = np.sort(np.asarray(returns, dtype=np.float64))
    n = len(sorted_returns)
    if n == 0:
        raise ValueError("expected at least one return")
    scale = math.log1p(max(risk_budget, 0.0) / 1e6)
    i95, i99 = math.ceil(0.05 * n), math.ceil(0.01 * n)
    return (
        round(float(-sorted_returns[i95 - 1]) * scale, 6),
        round(float(-sorted_returns[i99 - 1]) * scale, 6),
        round(float(-np.mean(sorted_returns[:i99])) * scale, 6),
    )


def calc_drawdown_profile(returns: list[float]) -> float:
    wealth = np.cumprod(1.0 + np.clip(returns, -0.95, 2.0))
    # Include the starting wealth so a loss on day one counts.
    peaks = np.maximum(1.0, np.maximum.accumulate(wealth))
    return round(float(np.max((peaks - wealth) / peaks)), 6)


def calc_tail_kurtosis(returns: list[float]) -> float:
    """Jarque-Bera statistic from skewness and excess kurtosis."""
    values = np.asarray(returns, dtype=np.float64)
    diff = values - np.mean(values)
    m2 = np.mean(diff * diff)
    if m2 < 1e-18:
        return 0.0
    skew = np.mean(diff**3) / (m2**1.5)
    kurt = np.mean(diff**4) / (m2 * m2) - 3.0
    jb = (len(values) / 6.0) * (skew * skew + 0.25 * kurt * kurt)
    return round(float(min(jb, 1e6)), 4)


def calc_spectral_risk(returns: list[float]) -> float:
    losses = np.sort(-np.asarray(returns, dtype=np.float64))[::-1]
    weights = np.exp(-6.0 * np.linspace(0.0, 1.0, len(losses)))
    weights /= np.sum(weights)
    return round(float(np.dot(weights, losses)), 6)


def stress_loss_severity(
    cvar99: float, max_drawdown: float, tail_jb: float, spectral_risk: float
) -> float:
    return round(
        cvar99 * 4.0
        + max_drawdown * 2.5
        + spectral_risk * 10.0
        + 0.02 * math.log1p(tail_jb),
        6,
    )


def batch_tail_bucket(severities: list[float], drawdowns: list[float]) -> list[str]:
    out = []
    for sev, dd in zip(severities, drawdowns, strict=True):
        if sev > 3.0 or dd > 0.75:
            out.append("EXTREME")
        elif sev > 2.0 or dd > 0.50:
            out.append("SEVERE")
        elif sev > 1.2 or dd > 0.30:
            out.append("ELEVATED")
        else:
            out.append("LOW")
    return out


def portfolio_book_summary(severities: Iterator[float | None]) -> PortfolioBookSummary:
    # Only one statistic per portfolio is needed for the exact percentile.
    values = np.fromiter((x for x in severities if x is not None), dtype=np.float64)
    if not values.size:
        return PortfolioBookSummary(0, 0.0, 0.0, 0.0)
    return PortfolioBookSummary(
        len(values),
        round(float(np.mean(values)), 4),
        round(float(np.max(values)), 4),
        round(float(np.percentile(values, 90)), 4),
    )
