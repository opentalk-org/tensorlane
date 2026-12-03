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
import random
import resource
import tempfile
import time
from collections.abc import Iterable, Iterator
from typing import Any

import numpy as np

import fieldgraph as fg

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


def expand_mc_scenarios(
    pf_id: str,
    n_scenarios: int,
    horizon_len: int,
    vol_scale: float,
    risk_budget: float,
) -> Iterator[dict]:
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


def calc_var_cvar(returns: list[float], risk_budget: float) -> dict:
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
    var_metrics: dict, max_drawdown: float, tail_jb: float, spectral_risk: float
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


def portfolio_book_summary(severities: Iterable[float]) -> dict:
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


def run_stage(p: fg.Project, sname: str, target: Any) -> dict[str, Any]:
    t0 = time.perf_counter()
    j = p.run(target, name=sname).wait(150)
    dt = time.perf_counter() - t0
    rows = p.sql(
        """
        SELECT
            op,
            count(*) AS n_calls,
            sum(rows_in) AS rows_in,
            sum(rows_out) AS rows_out,
            sum(rows_cached) AS rows_cached,
            round(sum(coalesce(wait_s, 0.0)), 4) AS wait_s,
            round(sum(coalesce(worker_s, 0.0)), 4) AS worker_s,
            round(sum(coalesce(transfer_s, 0.0)), 4) AS transfer_s,
            round(sum(coalesce(bytes_in, 0)) / 1048576.0, 2) AS mb_in,
            round(sum(coalesce(bytes_out, 0)) / 1048576.0, 2) AS mb_out
        FROM fg.calls
        WHERE job = :jid
        GROUP BY op
        """,
        {"jid": j.id},
    ).to_pylist()
    errs = p.sql(
        "SELECT op, error_type, count(*) AS n, min(message) AS sample_msg FROM fg.errors WHERE job = :jid GROUP BY op, error_type",
        {"jid": j.id},
    ).to_pylist()
    return {
        "stage": sname,
        "job": j.id,
        "status": j.status,
        "wall_s": round(dt, 4),
        "ops": rows,
        "errors": errs,
        "n_errors": sum(int(e["n"] or 0) for e in errs),
        "calls": sum(int(r["n_calls"] or 0) for r in rows),
        "rows_in": sum(int(r["rows_in"] or 0) for r in rows),
        "rows_cached": sum(int(r["rows_cached"] or 0) for r in rows),
    }


def main() -> None:
    def record(name: str, dt: float, extra: dict[str, Any] | None = None) -> None:
        s_mb, c_mb = rss_mb()
        print(f"[P2] {name:34s} | {dt:7.3f}s | rss={s_mb:.1f}/{c_mb:.1f}MB | {extra or ''}", flush=True)

    with tempfile.TemporaryDirectory(prefix="fg_p2_") as tmpdir:
        state_dir = os.path.join(tmpdir, "sim_state")
        os.makedirs(state_dir, exist_ok=True)
        store_dir = os.path.join(tmpdir, "store")

        # ── Phase 1: Define 80 portfolios & portfolio-level ops ───────────────
        t0 = time.perf_counter()
        pf_rows = make_portfolios()
        total_expected_scens = sum(r["n_scenarios"] for r in pf_rows)
        bad_scens = sum(r["n_scenarios"] for r in pf_rows if r["divisor"] == 0.0)

        p = fg.project("montecarlo_stress_test", store=store_dir)
        portfolios = p.table("portfolios", pf_rows, doc="80 portfolios with variable scenario fanout.")

        portfolios["gross_exposure"] = fg.op(validate_portfolio)(
            portfolios.notional, portfolios.leverage
        )
        portfolios["curve_bps"] = fg.op(
            fetch_pricing_curve, concurrency=8, retries=3
        )(portfolios.id, portfolios.strategy, state_dir)
        portfolios["risk_budget"] = fg.op(
            compute_risk_budget_v1, name="compute_risk_budget", retries=2
        )(portfolios.gross_exposure, portfolios.curve_bps, portfolios.divisor)
        portfolios["vol_scale"] = fg.op(
            batch_regime_calibration, batch=fg.Batch(max_items=16), retries=2
        )(portfolios.gross_exposure, portfolios.curve_bps, portfolios.id, state_dir)

        scenarios = p.table(
            "scenarios",
            fg.op(expand_mc_scenarios, key=None, retries=1)(
                portfolios.id,
                portfolios.n_scenarios,
                portfolios.horizon_len,
                portfolios.vol_scale,
                portfolios.risk_budget,
            ),
            doc="Expanded Monte Carlo scenario return vectors (500-2000 floats each).",
        )
        record("1_define_80pf_and_portfolio_ops", time.perf_counter() - t0, {
            "portfolios": len(pf_rows),
            "expected_scens_all80": total_expected_scens,
            "bad_2pf_scens": bad_scens,
        })

        # ── Phase 2: Cold run WITH injected crashes & retries ─────────────────
        t0 = time.perf_counter()
        crash_stages = []
        for sname, tgt in [
            ("v1_gross_exposure", portfolios.gross_exposure),
            ("v1_curve_bps_async", portfolios.curve_bps),
            ("v1_risk_budget_buggy", portfolios.risk_budget),
            ("v1_vol_scale_batch_split", portfolios.vol_scale),
            ("v1_expand_scenarios", scenarios),
        ]:
            crash_stages.append(run_stage(p, sname, tgt))

        # Now define the 6 scenario-level ops + 2 SQL views + Value op
        scenarios["var_metrics"] = fg.op(calc_var_cvar)(
            scenarios.returns, scenarios.risk_budget
        )
        scenarios["max_drawdown"] = fg.op(calc_drawdown_profile)(scenarios.returns)
        scenarios["tail_jb"] = fg.op(calc_tail_kurtosis)(scenarios.returns)
        scenarios["spectral_risk"] = fg.op(calc_spectral_risk)(scenarios.returns)
        scenarios["severity_score"] = fg.op(stress_loss_severity)(
            scenarios.var_metrics,
            scenarios.max_drawdown,
            scenarios.tail_jb,
            scenarios.spectral_risk,
        )
        scenarios["risk_tier"] = fg.op(
            batch_tail_bucket, batch=fg.Batch(max_items=256)
        )(scenarios.severity_score, scenarios.max_drawdown)

        pf_stress_summary = p.view(
            "pf_stress_summary",
            """
            SELECT
                pf_id AS _id,
                pf_id,
                count(*) AS n_scens,
                avg(max_drawdown) AS avg_dd,
                max(max_drawdown) AS worst_dd,
                avg(severity_score) AS mean_severity,
                max(severity_score) AS peak_severity
            FROM scenarios
            GROUP BY pf_id
            """,
            doc="Per-portfolio aggregated tail stress metrics.",
        )
        tail_risk_rank = p.view(
            "tail_risk_rank",
            """
            SELECT
                s._id,
                s.pf_id,
                p.strategy,
                p.notional,
                s.n_scens,
                s.worst_dd,
                s.peak_severity,
                ROW_NUMBER() OVER (ORDER BY s.peak_severity DESC) AS risk_rank
            FROM pf_stress_summary s
            JOIN portfolios p ON s.pf_id = p._id
            """,
            doc="Ranked portfolio tail risk view.",
        )
        book_risk = fg.op(portfolio_book_summary)(pf_stress_summary.peak_severity)

        for sname, tgt in [
            ("v1_var_cvar", scenarios.var_metrics),
            ("v1_drawdown", scenarios.max_drawdown),
            ("v1_kurtosis", scenarios.tail_jb),
            ("v1_spectral", scenarios.spectral_risk),
            ("v1_severity", scenarios.severity_score),
            ("v1_risk_tier", scenarios.risk_tier),
            ("v1_pf_stress_summary", pf_stress_summary),
            ("v1_tail_risk_rank", tail_risk_rank),
            ("v1_book_risk", book_risk),
        ]:
            crash_stages.append(run_stage(p, sname, tgt))

        dt_cold = time.perf_counter() - t0
        n_scen_v1 = p.sql("SELECT count(*) AS n FROM scenarios").to_pylist()[0]["n"]
        br_v1 = p.get(book_risk)
        cal_log = os.path.join(state_dir, "batch_cal.log")
        cal_log_lines = open(cal_log).read().strip().splitlines() if os.path.exists(cal_log) else []
        record("2_cold_run_with_crashes", dt_cold, {
            "scenarios_committed": n_scen_v1,
            "expected_good78": total_expected_scens - bad_scens,
            "scens_per_s": round(n_scen_v1 / max(dt_cold, 1e-6), 1),
            "total_calls": sum(s["calls"] for s in crash_stages),
            "total_rows_in": sum(s["rows_in"] for s in crash_stages),
            "total_errors": sum(s["n_errors"] for s in crash_stages),
            "batch_cal_attempts": len(cal_log_lines),
            "book_risk_v1": br_v1,
        })
        print("[P2] Batch split/retry log:", cal_log_lines)
        print("[P2] Stage breakdown (2_cold_run_with_crashes):")
        for s in crash_stages:
            print(f"     {s['stage']:26s} | {s['wall_s']:6.3f}s | {s['status']:9s} | calls={s['calls']:4d} in={s['rows_in']:5d} cache={s['rows_cached']:5d} err={s['n_errors']} | ops={s['ops']}")

        # ── Phase 3: Ad-hoc SQL inspection of fg.errors, fg.calls, fg.jobs ───
        t0 = time.perf_counter()
        err_rows = p.sql(
            "SELECT job, op, _id, attempts, error_type, message FROM fg.errors ORDER BY job, op, _id"
        ).to_pylist()
        top_risk = p.sql(
            "SELECT risk_rank, pf_id, strategy, n_scens, round(worst_dd, 4) AS worst_dd, round(peak_severity, 4) AS peak_sev FROM tail_risk_rank ORDER BY risk_rank LIMIT 5"
        ).to_pylist()
        tier_dist = p.sql(
            "SELECT risk_tier, count(*) AS n FROM scenarios GROUP BY risk_tier ORDER BY n DESC"
        ).to_pylist()
        jobs_info = p.sql("SELECT id, name, status FROM fg.jobs ORDER BY submitted").to_pylist()
        record("3_inspect_errors_calls_jobs_sql", time.perf_counter() - t0, {
            "error_rows": len(err_rows),
            "tier_dist": tier_dist,
            "top_3_risk": top_risk[:3],
            "jobs_count": len(jobs_info),
        })
        for er in err_rows:
            print(f"     [ERR] {er}")

        # ── Phase 4: Overwrite buggy pricer op (v2) & rerun recovery ─────────
        t0 = time.perf_counter()
        portfolios["risk_budget"] = fg.op(
            compute_risk_budget_v2, name="compute_risk_budget", retries=2
        )(portfolios.gross_exposure, portfolios.curve_bps, portfolios.divisor)

        # NOTE: Because `scenarios` now has 6 computed cols, calling `p.run(scenarios)`
        # triggers expansion + those 6 cols; we then re-run the 6 cols staged so
        # any clobbered columns are cleanly finalized and we observe cache reuse.
        fix_stages = []
        for sname, tgt in [
            ("v2_risk_budget_fixed", portfolios.risk_budget),
            ("v2_expand_scenarios", scenarios),
            ("v2_var_cvar", scenarios.var_metrics),
            ("v2_drawdown", scenarios.max_drawdown),
            ("v2_kurtosis", scenarios.tail_jb),
            ("v2_spectral", scenarios.spectral_risk),
            ("v2_severity", scenarios.severity_score),
            ("v2_risk_tier", scenarios.risk_tier),
            ("v2_pf_stress_summary", pf_stress_summary),
            ("v2_tail_risk_rank", tail_risk_rank),
            ("v2_book_risk", book_risk),
        ]:
            fix_stages.append(run_stage(p, sname, tgt))

        dt_fix = time.perf_counter() - t0
        n_scen_v2 = p.sql("SELECT count(*) AS n FROM scenarios").to_pylist()[0]["n"]
        br_v2 = p.get(book_risk)
        record("4_fix_pricer_recovery_rerun", dt_fix, {
            "scenarios_committed": n_scen_v2,
            "expected_all80": total_expected_scens,
            "total_calls": sum(s["calls"] for s in fix_stages),
            "total_rows_in": sum(s["rows_in"] for s in fix_stages),
            "total_rows_cached": sum(s["rows_cached"] for s in fix_stages),
            "total_errors": sum(s["n_errors"] for s in fix_stages),
            "book_risk_v2": br_v2,
        })
        print("[P2] Stage breakdown (4_fix_pricer_recovery_rerun):")
        for s in fix_stages:
            print(f"     {s['stage']:26s} | {s['wall_s']:6.3f}s | {s['status']:9s} | calls={s['calls']:4d} in={s['rows_in']:5d} cache={s['rows_cached']:5d} err={s['n_errors']}")

        # ── Phase 5: Warm no-op rerun ─────────────────────────────────────────
        t0 = time.perf_counter()
        warm_stages = []
        for sname, tgt in [
            ("warm_risk_budget", portfolios.risk_budget),
            ("warm_var_cvar", scenarios.var_metrics),
            ("warm_drawdown", scenarios.max_drawdown),
            ("warm_kurtosis", scenarios.tail_jb),
            ("warm_spectral", scenarios.spectral_risk),
            ("warm_severity", scenarios.severity_score),
            ("warm_risk_tier", scenarios.risk_tier),
            ("warm_pf_stress_summary", pf_stress_summary),
            ("warm_tail_risk_rank", tail_risk_rank),
            ("warm_book_risk", book_risk),
        ]:
            warm_stages.append(run_stage(p, sname, tgt))
        dt_warm = time.perf_counter() - t0
        record("5_warm_noop_rerun", dt_warm, {
            "all_ok": all(s["status"] == "succeeded" for s in warm_stages),
            "total_calls": sum(s["calls"] for s in warm_stages),
            "total_rows_in": sum(s["rows_in"] for s in warm_stages),
            "total_rows_cached": sum(s["rows_cached"] for s in warm_stages),
            "total_errors": sum(s["n_errors"] for s in warm_stages),
        })


if __name__ == "__main__":
    main()
