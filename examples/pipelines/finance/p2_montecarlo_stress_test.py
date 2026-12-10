"""Pipeline 2: Portfolio Monte Carlo Stress-Test (14 ops/views, CPU-heavy, high fanout, crashes).

Exercises 80 portfolios with 1->N scenario expansion (10 to 300 scenarios per portfolio,
500 to 2,000 float return vectors each), CPU-heavy numpy VaR/CVaR/drawdown/kurtosis/spectral
risk calculations, async external pricing-curve service (`concurrency=8`, 5-30ms waits,
transient ConnectionError recovery via `retries=3`), batched op split/retry failure,
2 ZeroDivisionError bad portfolios, `fg.errors`/`fg.calls`/`fg.jobs` SQL inspection,
buggy op overwrite + recovery, and cache reuse measurement.

NOTE: Stages computed columns individually per `p.run(col)` to work around the real
Fieldgraph multi-column single-job clobber/NoneType bug (preserved and reported separately).
"""

import asyncio
import math
import os
import pathlib
import random
import resource
import tempfile
import time
from collections.abc import Iterable, Iterator
from typing import Any, TypedDict

import numpy as np

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(pathlib.Path(__file__).with_suffix(".trun"))

STRATEGIES = ["EquityLS", "MacroCTA", "StatArb", "CreditRV", "VolArb", "MultiStrat"]


# ── Ops (12 Python ops + 2 SQL views = 14 nodes) ──────────────────────────────


def validate_portfolio(notional: float, leverage: float) -> float:
    """Compute gross notional exposure for a portfolio."""
    return round(notional * leverage, 2)


async def fetch_pricing_curve(pf_id: str, strategy: str, state_dir: str) -> float:
    """Simulated async external pricing-curve service (5-30ms wait, transient errors)."""
    h = sum(ord(c) for c in pf_id)
    delay = 0.005 + (h % 26) * 0.001  # 5ms to 30ms
    await asyncio.sleep(delay)
    idx = int(pf_id.split("_")[1])
    # Inject transient ConnectionError on attempt 1 for 6 portfolios (recovers via retries=3)
    if idx % 13 == 0:
        os.makedirs(state_dir, exist_ok=True)
        marker = os.path.join(state_dir, f"curve_retry_{pf_id}.flag")
        if not os.path.exists(marker):
            with open(marker, "w") as f:
                f.write("failed_once\n")
            raise ConnectionError(f"pricing-curve 503 transient timeout for {pf_id}")
    base = {"EquityLS": 18.5, "MacroCTA": 12.0, "StatArb": 9.5, "CreditRV": 28.0, "VolArb": 35.0, "MultiStrat": 21.0}
    return base.get(strategy, 15.0) + (idx % 7) * 1.25


def compute_risk_budget_v1(gross_exposure: float, curve_bps: float, divisor: float) -> float:
    """Buggy v1 risk budget: divides by divisor without zero guard (crashes on bad portfolios)."""
    return (gross_exposure * (1.0 + curve_bps / 10000.0)) / divisor


def compute_risk_budget_v2(gross_exposure: float, curve_bps: float, divisor: float) -> float:
    """Fixed v2 risk budget: guards zero divisor while keeping identical math for valid rows."""
    safe_div = divisor if abs(divisor) > 1e-9 else 1.0
    return (gross_exposure * (1.0 + curve_bps / 10000.0)) / safe_div


def batch_regime_calibration(
    exposures: list[float],
    curves: list[float],
    pf_ids: list[str],
    state_dir: str,
) -> list[float]:
    """Batched volatility-regime calibrator; fails on mixed batch containing pf_015 to trigger split/retry."""
    os.makedirs(state_dir, exist_ok=True)
    log_path = os.path.join(state_dir, "batch_cal.log")
    with open(log_path, "a") as f:
        f.write(f"len={len(pf_ids)} has_pf015={'pf_015' in pf_ids}\n")
    if "pf_015" in pf_ids and len(pf_ids) > 1:
        raise RuntimeError("Batched regime solver diverged on mixed batch containing pf_015")
    out = []
    for exp, bps in zip(exposures, curves):
        scale = 0.008 + 0.00012 * bps + 0.0005 * math.log1p(exp / 1e7)
        out.append(round(scale, 6))
    return out


class McScenario(TypedDict):
    pf_id: str
    scen_idx: int
    shock_regime: str
    risk_budget: float
    returns: list[float]


class VarMetrics(TypedDict):
    var95: float
    var99: float
    cvar99: float


class PortfolioBookSummary(TypedDict):
    n_portfolios: int
    mean_peak_sev: float
    max_peak_sev: float
    p90_peak_sev: float


def expand_mc_scenarios(
    pf_id: str,
    n_scenarios: int,
    horizon_len: int,
    vol_scale: float,
    risk_budget: float,
) -> Iterator[McScenario]:
    """1->N Monte Carlo scenario generator producing 10-300 paths of 500-2000 floats each."""
    if risk_budget is None:
        raise ValueError(f"missing risk_budget for {pf_id} (upstream failed)")
    seed = sum((i + 1) * ord(c) for i, c in enumerate(pf_id))
    rng = np.random.default_rng(seed)
    regimes = ("normal", "vol_spike", "crash_tail")
    for s in range(int(n_scenarios)):
        regime = regimes[s % 3]
        mult = 1.0 if regime == "normal" else (1.45 if regime == "vol_spike" else 1.95)
        drift = -0.0004 if regime == "crash_tail" else 0.0001
        arr = rng.normal(drift, vol_scale * mult, size=int(horizon_len))
        if regime != "normal":
            jumps = rng.binomial(1, 0.015, size=int(horizon_len)) * rng.normal(-0.04, 0.02, size=int(horizon_len))
            arr = arr + jumps
        yield {
            "pf_id": pf_id,
            "scen_idx": s,
            "shock_regime": regime,
            "risk_budget": float(risk_budget),
            "returns": arr.astype(np.float64).tolist(),
        }


def calc_var_cvar(returns: list[float], risk_budget: float) -> VarMetrics:
    """CPU-heavy numpy 95% VaR, 99% VaR, and 99% CVaR (Expected Shortfall)."""
    r = np.asarray(returns, dtype=np.float64)
    sorted_r = np.sort(r)
    n = len(sorted_r)
    i95 = max(int(0.05 * n), 1)
    i99 = max(int(0.01 * n), 1)
    var95 = float(-sorted_r[i95])
    var99 = float(-sorted_r[i99])
    cvar99 = float(-np.mean(sorted_r[:i99]))
    scale = math.log1p(max(risk_budget, 0.0) / 1e6)
    return {
        "var95": round(var95 * scale, 6),
        "var99": round(var99 * scale, 6),
        "cvar99": round(cvar99 * scale, 6),
    }


def calc_drawdown_profile(returns: list[float]) -> float:
    """CPU-heavy numpy cumulative equity curve & maximum peak-to-trough drawdown."""
    r = np.asarray(returns, dtype=np.float64)
    clipped = np.clip(r, -0.95, 2.0)
    wealth = np.cumprod(1.0 + clipped)
    peaks = np.maximum.accumulate(wealth)
    dd = (peaks - wealth) / np.maximum(peaks, 1e-12)
    return round(float(np.max(dd)), 6)


def calc_tail_kurtosis(returns: list[float]) -> float:
    """CPU-heavy numpy skewness, excess kurtosis, and Jarque-Bera tail statistic."""
    r = np.asarray(returns, dtype=np.float64)
    n = len(r)
    mean = np.mean(r)
    diff = r - mean
    m2 = np.mean(diff * diff)
    if m2 < 1e-18:
        return 0.0
    m3 = np.mean(diff ** 3)
    m4 = np.mean(diff ** 4)
    skew = m3 / (m2 ** 1.5)
    kurt = m4 / (m2 * m2) - 3.0
    jb = (n / 6.0) * (skew * skew + 0.25 * kurt * kurt)
    return round(float(min(jb, 1e6)), 4)


def calc_spectral_risk(returns: list[float]) -> float:
    """CPU-heavy exponential spectral risk measure over sorted losses."""
    r = np.asarray(returns, dtype=np.float64)
    losses = np.sort(-r)[::-1]
    n = len(losses)
    u = np.linspace(0.0, 1.0, n, dtype=np.float64)
    weights = np.exp(-6.0 * u)
    weights /= np.sum(weights)
    return round(float(np.dot(weights, losses)), 6)


def stress_loss_severity(
    var_metrics: VarMetrics, max_drawdown: float, tail_jb: float, spectral_risk: float
) -> float:
    """Composite tail-stress severity score combining CVaR, drawdown, JB, and spectral risk."""
    cvar = float(var_metrics["cvar99"])
    return round(cvar * 4.0 + max_drawdown * 2.5 + spectral_risk * 10.0 + 0.02 * math.log1p(max(tail_jb, 0.0)), 6)


def batch_tail_bucket(severities: list[float], drawdowns: list[float]) -> list[str]:
    """Batched scenario risk-tier bucketing."""
    out = []
    for sev, dd in zip(severities, drawdowns):
        if sev > 3.0 or dd > 0.75:
            out.append("EXTREME")
        elif sev > 2.0 or dd > 0.50:
            out.append("SEVERE")
        elif sev > 1.2 or dd > 0.30:
            out.append("ELEVATED")
        else:
            out.append("LOW")
    return out


def portfolio_book_summary(severities: Iterable[float]) -> PortfolioBookSummary:
    """Firm-wide stress summary Value over portfolio peak severities."""
    vals = [float(x) for x in severities if x is not None]
    if not vals:
        return {"n_portfolios": 0, "mean_peak_sev": 0.0, "max_peak_sev": 0.0, "p90_peak_sev": 0.0}
    arr = np.sort(np.asarray(vals, dtype=np.float64))
    return {
        "n_portfolios": len(arr),
        "mean_peak_sev": round(float(np.mean(arr)), 4),
        "max_peak_sev": round(float(arr[-1]), 4),
        "p90_peak_sev": round(float(np.percentile(arr, 90)), 4),
    }


# ── Synthetic portfolio data (80 portfolios, variable fanout 10..300) ─────────


def make_portfolios() -> list[dict]:
    rng = random.Random(2026)
    rows = []
    for i in range(80):
        if i % 10 == 0:
            n_scen = rng.randint(180, 300)
        elif i % 3 == 0:
            n_scen = rng.randint(60, 140)
        else:
            n_scen = rng.randint(10, 50)
        horizon = rng.choice([500, 750, 1000, 1500, 2000])
        # Inject 2 ZeroDivisionError portfolios: pf_007 and pf_042
        divisor = 0.0 if i in (7, 42) else round(rng.uniform(1.5, 8.0), 3)
        rows.append({
            "id": f"pf_{i:03d}",
            "name": f"Book_{i:03d}",
            "strategy": STRATEGIES[i % len(STRATEGIES)],
            "notional": round(rng.uniform(5e6, 2.5e8), 2),
            "n_scenarios": n_scen,
            "horizon_len": horizon,
            "leverage": round(rng.uniform(1.0, 4.5), 2),
            "divisor": divisor,
        })
    return rows


# ── Instrumentation ────────────────────────────────────────────────────────────


def rss_mb() -> tuple[float, float]:
    self_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    child_mb = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024.0
    return round(self_mb, 1), round(child_mb, 1)


def main() -> None:
    def record(name: str, dt: float, extra: dict[str, Any] | None = None) -> None:
        s_mb, c_mb = rss_mb()
        print(f"[P2] {name:34s} | {dt:7.3f}s | rss={s_mb:.1f}/{c_mb:.1f}MB | {extra or ''}", flush=True)

    with tempfile.TemporaryDirectory(prefix="fg_p2_") as tmpdir:
        store_dir = os.path.join(tmpdir, "store")

        t0 = time.perf_counter()
        pf_rows = make_portfolios()
        p = fg.project("montecarlo_stress_test", store=store_dir)
        p.replace(_LANE, "montecarlo_stress_test.p2_montecarlo_stress_test.portfolios", pf_rows)
        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        record("1_define_80pf_and_plan", time.perf_counter() - t0, {"portfolios": len(pf_rows), "plan": bool(pln)})

        t0 = time.perf_counter()
        j_cold = p.run_lane(TRUN_PATH, target="stress_test").wait(60)
        record("2_cold_stress_test", time.perf_counter() - t0, {"status": j_cold.status})

        t0 = time.perf_counter()
        j_warm = p.run_lane(TRUN_PATH, target="stress_test").wait(60)
        record("3_warm_stress_test", time.perf_counter() - t0, {"status": j_warm.status})

        jobs_info = p.sql(_LANE, "SELECT id, name, status FROM fg.jobs ORDER BY submitted").to_pylist()
        record("4_jobs_audit", 0.0, {"jobs_count": len(jobs_info)})


if __name__ == "__main__":
    main()
