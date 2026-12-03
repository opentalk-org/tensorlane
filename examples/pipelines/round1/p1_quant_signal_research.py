"""Pipeline 1: Quant Signal Research (14 ops/views, Multi-Horizon Signal & Streaming).

Multi-horizon market tick & alpha research pipeline over 10,000 bars across 20 tickers
plus reference metadata, exercising stateful `by="ticker"` streaming with `resume="state"`,
batched cross-sectional z-scores (`fg.Batch(max_items=128)`), simulated async macro-data
overlay (`concurrency=12`), 1->N trade signal generation (`yield`), SQL join view with
ticker metadata, SQL portfolio P&L set-view, Sharpe ratio `Value` op, `limit=500` WIP
iteration, ad-hoc `p.sql(...)`, single-use exploratory diagnostic op, full 10,000-bar run,
alpha op overwrite + incremental rerun, 500-bar append + incremental rerun, and `fg.calls`
cache reuse inspection.

NOTE: Stages computed columns individually per `p.run(col)` to work around the real
Fieldgraph multi-column single-job clobber/NoneType bug (preserved and reported separately).
"""

import asyncio
import dataclasses
import math
import random
import resource
import tempfile
import time
from collections.abc import Iterable, Iterator
from typing import Any

import fieldgraph as fg

TICKERS = [
    "AAPL", "MSFT", "NVDA", "GOOG", "AMZN",
    "META", "TSLA", "JPM", "BAC", "GS",
    "XOM", "CVX", "JNJ", "UNH", "PFE",
    "HD", "WMT", "COST", "NFLX", "AMD",
]
SECTORS = {
    "AAPL": "Tech", "MSFT": "Tech", "NVDA": "Tech", "GOOG": "Tech", "AMZN": "Tech",
    "META": "Tech", "TSLA": "Auto", "JPM": "Fin", "BAC": "Fin", "GS": "Fin",
    "XOM": "Energy", "CVX": "Energy", "JNJ": "Health", "UNH": "Health", "PFE": "Health",
    "HD": "Retail", "WMT": "Retail", "COST": "Retail", "NFLX": "Media", "AMD": "Tech",
}


@dataclasses.dataclass
class EmaState:
    fast: dict[str, float]
    slow: dict[str, float]
    var: dict[str, float]


FRESH_EMA = EmaState(fast={}, slow={}, var={})


# ── Ops (12 Python ops + 2 SQL views = 14 nodes) ──────────────────────────────


def calc_return(open_px: float, close_px: float) -> float:
    """Simple bar return."""
    return (close_px - open_px) / max(open_px, 1e-6)


def calc_log_vol(high_px: float, low_px: float, volume: float) -> float:
    """Range volatility weighted by log volume."""
    hl_ratio = max(high_px / max(low_px, 1e-6), 1.0 + 1e-9)
    return math.log(hl_ratio) * math.log1p(max(volume, 0.0))


def calc_spread_cost(bid_ask_bps: float, volume: float) -> float:
    """Liquidity-adjusted execution spread cost in bps."""
    return bid_ask_bps / max(math.sqrt(volume / 1000.0), 0.25)


def ema_vol_stream(
    rows: Iterator[dict], state: EmaState = FRESH_EMA
) -> Iterator[dict | EmaState]:
    """Stateful per-ticker fast/slow EMA and EWMA volatility stream."""
    fast = dict(state.fast)
    slow = dict(state.slow)
    var = dict(state.var)
    alpha_f = 2.0 / (8.0 + 1.0)
    alpha_s = 2.0 / (24.0 + 1.0)
    alpha_v = 0.1
    n_seen = 0
    for r in rows:
        tkr = r["ticker"]
        px = float(r["close_px"])
        ret = float(r["ret"])
        log_vol = float(r["log_vol"])
        spread_cost = float(r["spread_cost"])
        prev_f = fast.get(tkr, px)
        prev_s = slow.get(tkr, px)
        prev_v = var.get(tkr, ret * ret + 1e-6)
        cur_f = alpha_f * px + (1.0 - alpha_f) * prev_f
        cur_s = alpha_s * px + (1.0 - alpha_s) * prev_s
        cur_v = alpha_v * (ret * ret) + (1.0 - alpha_v) * prev_v
        fast[tkr] = cur_f
        slow[tkr] = cur_s
        var[tkr] = cur_v
        ewma_vol = math.sqrt(max(cur_v, 1e-10))
        momentum = (cur_f - cur_s) / max(cur_s, 1e-6)
        yield {
            "id": f"ema_{r['id']}",
            "bar_id": r["id"],
            "ticker": tkr,
            "bar_idx": int(r["bar_idx"]),
            "close_px": px,
            "ret": ret,
            "log_vol": log_vol,
            "spread_cost": spread_cost,
            "momentum": momentum,
            "ewma_vol": ewma_vol,
        }
        n_seen += 1
        if n_seen % 50 == 0:
            yield EmaState(fast=dict(fast), slow=dict(slow), var=dict(var))
    yield EmaState(fast=dict(fast), slow=dict(slow), var=dict(var))


def cross_sectional_zscore(
    momentums: list[float], vols: list[float]
) -> list[float]:
    """Batched cross-sectional z-score normalization of volatility-scaled momentum."""
    n = len(momentums)
    if n == 0:
        return []
    raw = [m / max(v, 1e-4) for m, v in zip(momentums, vols)]
    mean = sum(raw) / n
    var = sum((x - mean) ** 2 for x in raw) / max(n, 1)
    std = math.sqrt(var) if var > 1e-12 else 1.0
    return [(x - mean) / std for x in raw]


async def macro_regime_overlay(ticker: str, bar_idx: int) -> float:
    """Simulated async macro-data regime multiplier (IO-bound lookup)."""
    # Small deterministic jitter (0.5ms - 1.5ms) so 10,000 rows @ concurrency=12 runs fast
    delay = 0.0005 + ((hash((ticker, bar_idx)) & 0xFF) / 255.0) * 0.0010
    await asyncio.sleep(delay)
    cycle = math.sin(bar_idx / 40.0)
    return 1.0 + 0.25 * cycle


def alpha_score_v1(
    z_score: float, macro_mult: float, spread_cost: float
) -> float:
    """Alpha score v1: macro-scaled z-score penalized by spread cost."""
    penalty = min(spread_cost * 0.02, 0.5)
    return z_score * macro_mult - (penalty if z_score > 0 else -penalty)


def alpha_score_v2(
    z_score: float, macro_mult: float, spread_cost: float
) -> float:
    """Alpha score v2: tanh-damped z-score with nonlinear liquidity penalty."""
    damped = math.tanh(z_score * 0.75) * 2.0
    penalty = min(spread_cost * 0.035, 0.65)
    return damped * (0.85 + 0.15 * macro_mult) - (penalty if damped > 0 else -penalty)


def risk_adjusted_size(alpha: float, ewma_vol: float) -> float:
    """Volatility-targeted position sizing."""
    target_vol = 0.015
    raw_qty = (alpha * target_vol) / max(ewma_vol, 0.002)
    return max(min(raw_qty * 100.0, 500.0), -500.0)


def generate_trade_signals(
    ticker: str,
    bar_idx: int,
    alpha: float,
    target_pos: float,
    close_px: float,
    ret: float,
) -> Iterator[dict]:
    """1->N trade signal generator emitting entry and optional convex hedge legs."""
    abs_a = abs(alpha)
    if abs_a < 0.85:
        return
    side = "BUY" if alpha > 0 else "SELL"
    yield {
        "ticker": ticker,
        "bar_idx": int(bar_idx),
        "leg": "primary",
        "side": side,
        "qty": round(abs(target_pos), 2),
        "ref_px": close_px,
        "bar_ret": ret,
        "alpha": alpha,
    }
    if abs_a > 1.65:
        hedge_side = "SELL" if side == "BUY" else "BUY"
        yield {
            "ticker": ticker,
            "bar_idx": int(bar_idx),
            "leg": "hedge",
            "side": hedge_side,
            "qty": round(abs(target_pos) * 0.35, 2),
            "ref_px": close_px,
            "bar_ret": ret,
            "alpha": alpha,
        }


def exec_slippage_model(
    side: str, qty: float, ref_px: float, bar_ret: float, alpha: float
) -> float:
    """Estimate gross trade P&L after market impact slippage."""
    direction = 1.0 if side == "BUY" else -1.0
    expected_move = direction * (bar_ret * 0.6 + alpha * 0.0012)
    impact = 0.00015 * math.sqrt(max(qty, 0.0))
    return qty * ref_px * (expected_move - impact)


def compute_sharpe(pnls: Iterable[float]) -> dict:
    """Compute annualized Sharpe ratio, win rate, and max drawdown over trade P&Ls."""
    vals = [float(x) for x in pnls if x is not None]
    n = len(vals)
    if n < 2:
        return {"n_trades": n, "sharpe": 0.0, "win_rate": 0.0, "total_pnl": sum(vals), "max_dd": 0.0}
    mean = sum(vals) / n
    var = sum((x - mean) ** 2 for x in vals) / (n - 1)
    std = math.sqrt(var) if var > 1e-12 else 1.0
    sharpe = (mean / std) * math.sqrt(252.0)
    wins = sum(1 for x in vals if x > 0)
    cum = 0.0
    peak = 0.0
    max_dd = 0.0
    for x in vals:
        cum += x
        peak = max(peak, cum)
        dd = peak - cum
        max_dd = max(max_dd, dd)
    return {
        "n_trades": n,
        "sharpe": round(sharpe, 4),
        "win_rate": round(wins / n, 4),
        "total_pnl": round(cum, 2),
        "max_dd": round(max_dd, 2),
    }


def diag_tail_flag(alpha: float, z_score: float) -> str:
    """Single-use exploratory diagnostic classifying extreme signal tails."""
    if abs(alpha) > 1.8 and abs(z_score) > 2.0:
        return "EXTREME_TAIL"
    if abs(alpha) > 0.85:
        return "ACTIVE"
    return "NEUTRAL"


# ── Synthetic data generators ──────────────────────────────────────────────────


def make_meta_rows() -> list[dict]:
    rng = random.Random(42)
    rows = []
    for tkr in TICKERS:
        rows.append({
            "id": tkr,
            "ticker": tkr,
            "sector": SECTORS[tkr],
            "beta": round(rng.uniform(0.65, 1.65), 3),
            "adv_usd": round(rng.uniform(5e7, 8e8), 2),
            "fee_bps": round(rng.uniform(0.5, 2.5), 2),
        })
    return rows


def make_bar_rows(n_bars: int, start_idx: int = 0) -> list[dict]:
    rng = random.Random(1000 + start_idx)
    prices = {t: 50.0 + (i * 11.5) for i, t in enumerate(TICKERS)}
    rows = []
    for k in range(start_idx, start_idx + n_bars):
        tkr = TICKERS[k % len(TICKERS)]
        bar_idx = k // len(TICKERS)
        open_px = prices[tkr]
        ret = rng.gauss(0.0002, 0.012)
        close_px = max(open_px * (1.0 + ret), 1.0)
        high_px = max(open_px, close_px) * (1.0 + abs(rng.gauss(0.0, 0.004)))
        low_px = min(open_px, close_px) * (1.0 - abs(rng.gauss(0.0, 0.004)))
        volume = float(int(rng.lognormvariate(9.5, 0.6)))
        bid_ask_bps = round(rng.uniform(0.8, 6.0), 2)
        prices[tkr] = close_px
        rows.append({
            "id": f"b{k:05d}",
            "ticker": tkr,
            "bar_idx": bar_idx,
            "open_px": round(open_px, 4),
            "high_px": round(high_px, 4),
            "low_px": round(low_px, 4),
            "close_px": round(close_px, 4),
            "volume": volume,
            "bid_ask_bps": bid_ask_bps,
        })
    return rows


# ── Instrumentation ────────────────────────────────────────────────────────────


def rss_mb() -> tuple[float, float]:
    self_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    child_mb = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024.0
    return round(self_mb, 1), round(child_mb, 1)


def run_stage(p: fg.Project, sname: str, target: Any, *, limit: int | None = None) -> dict[str, Any]:
    t0 = time.perf_counter()
    kw = {"name": sname}
    if limit is not None:
        kw["limit"] = limit
    try:
        j = p.run(target, **kw).wait(150)
    except Exception as e:
        dt = time.perf_counter() - t0
        return {
            "stage": sname,
            "job": None,
            "status": f"ERR:{type(e).__name__}",
            "error_msg": str(e),
            "wall_s": round(dt, 4),
            "ops": [],
            "calls": 0,
            "rows_in": 0,
            "rows_out": 0,
            "rows_cached": 0,
            "errors": 1,
        }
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
            round(sum(coalesce(transfer_s, 0.0)), 4) AS transfer_s
        FROM fg.calls
        WHERE job = :jid
        GROUP BY op
        """,
        {"jid": j.id},
    ).to_pylist()
    errs = int(p.sql("SELECT count(*) AS n FROM fg.errors WHERE job = :jid", {"jid": j.id}).to_pylist()[0]["n"])
    return {
        "stage": sname,
        "job": j.id,
        "status": j.status,
        "wall_s": round(dt, 4),
        "ops": rows,
        "calls": sum(int(r["n_calls"] or 0) for r in rows),
        "rows_in": sum(int(r["rows_in"] or 0) for r in rows),
        "rows_out": sum(int(r["rows_out"] or 0) for r in rows),
        "rows_cached": sum(int(r["rows_cached"] or 0) for r in rows),
        "errors": errs,
    }


def main() -> None:
    def record(name: str, dt: float, extra: dict[str, Any] | None = None) -> None:
        s_mb, c_mb = rss_mb()
        print(f"[P1] {name:32s} | {dt:7.3f}s | rss={s_mb:.1f}/{c_mb:.1f}MB | {extra or ''}", flush=True)

    with tempfile.TemporaryDirectory(prefix="fg_p1_") as tmpdir:
        # ── Phase 1: Define tables & bar-level ops ────────────────────────────
        t0 = time.perf_counter()
        p = fg.project("quant_signal_research", store=tmpdir)
        meta = p.table("meta", make_meta_rows(), doc="Reference ticker metadata.")
        bars = p.table("bars", make_bar_rows(10_000, start_idx=0), doc="10,000 market bars across 20 tickers.")

        bars["ret"] = fg.op(calc_return)(bars.open_px, bars.close_px)
        bars["log_vol"] = fg.op(calc_log_vol)(bars.high_px, bars.low_px, bars.volume)
        bars["spread_cost"] = fg.op(calc_spread_cost)(bars.bid_ask_bps, bars.volume)

        ema_bars = p.table(
            "ema_bars",
            fg.op(ema_vol_stream, by="ticker", resume="state")(bars),
            doc="Per-ticker stateful EMA and EWMA volatility stream.",
        )
        record("1_define_10k_bars_and_ops", time.perf_counter() - t0, {"bars": 10000, "meta": len(TICKERS)})

        # ── Phase 2: WIP exploratory run with limit=500 ───────────────────────
        t0 = time.perf_counter()
        lim_stages = []
        for sname, tgt in [
            ("lim_ret", bars.ret),
            ("lim_log_vol", bars.log_vol),
            ("lim_spread", bars.spread_cost),
            ("lim_ema_stream", ema_bars),
        ]:
            lim_stages.append(run_stage(p, sname, tgt, limit=500))

        # Attach downstream ops on ema_bars, signals, views, and Sharpe Value
        ema_bars["z_score"] = fg.op(
            cross_sectional_zscore, batch=fg.Batch(max_items=128)
        )(ema_bars.momentum, ema_bars.ewma_vol)
        ema_bars["macro_mult"] = fg.op(
            macro_regime_overlay, concurrency=12
        )(ema_bars.ticker, ema_bars.bar_idx)
        ema_bars["alpha"] = fg.op(alpha_score_v1, name="alpha_score")(
            ema_bars.z_score, ema_bars.macro_mult, ema_bars.spread_cost
        )
        ema_bars["target_pos"] = fg.op(risk_adjusted_size)(
            ema_bars.alpha, ema_bars.ewma_vol
        )

        signals = p.table(
            "signals",
            fg.op(generate_trade_signals, key=None)(
                ema_bars.ticker,
                ema_bars.bar_idx,
                ema_bars.alpha,
                ema_bars.target_pos,
                ema_bars.close_px,
                ema_bars.ret,
            ),
            doc="1->N generated trade signals with primary and hedge legs.",
        )
        signals["est_pnl"] = fg.op(exec_slippage_model)(
            signals.side, signals.qty, signals.ref_px, signals.bar_ret, signals.alpha
        )

        signals_enriched = p.view(
            "signals_enriched",
            """
            SELECT
                s._id,
                s.ticker,
                s.bar_idx,
                s.leg,
                s.side,
                s.qty,
                s.est_pnl,
                m.sector,
                m.beta,
                m.fee_bps,
                (s.est_pnl - abs(s.qty) * m.fee_bps * 0.0001) AS net_pnl
            FROM signals s
            JOIN meta m ON s.ticker = m.ticker
            """,
            doc="Trade signals joined with ticker metadata and fee-adjusted net P&L.",
        )
        sector_pnl = p.view(
            "sector_pnl",
            """
            SELECT
                sector AS _id,
                sector,
                count(*) AS n_trades,
                sum(net_pnl) AS total_pnl,
                avg(net_pnl) AS avg_pnl
            FROM signals_enriched
            GROUP BY sector
            """,
            doc="Sector-level portfolio P&L aggregation.",
        )
        sharpe_val = fg.op(compute_sharpe)(signals_enriched.net_pnl)

        for sname, tgt in [
            ("lim_z_score", ema_bars.z_score),
            ("lim_macro_mult", ema_bars.macro_mult),
            ("lim_alpha", ema_bars.alpha),
            ("lim_target_pos", ema_bars.target_pos),
            ("lim_signals", signals),
            ("lim_signals_enriched", signals_enriched),
            ("lim_sector_pnl", sector_pnl),
            ("lim_sharpe", sharpe_val),
        ]:
            lim_stages.append(run_stage(p, sname, tgt, limit=500))

        dt_lim = time.perf_counter() - t0
        try:
            sh_lim = p.get(sharpe_val)
        except Exception as e:
            sh_lim = f"ERR:{type(e).__name__}:{e}"
        record("2_wip_run_limit_500", dt_lim, {
            "all_ok": all(s["status"] == "succeeded" for s in lim_stages),
            "calls": sum(s["calls"] for s in lim_stages),
            "rows_in": sum(s["rows_in"] for s in lim_stages),
            "rows_cached": sum(s["rows_cached"] for s in lim_stages),
            "errors": sum(s["errors"] for s in lim_stages),
            "sharpe_sample": sh_lim,
        })
        print("[P1] Stage breakdown (2_wip_run_limit_500):")
        for s in lim_stages:
            print(f"     {s['stage']:22s} | {s['wall_s']:6.3f}s | {s['status']:20s} | calls={s['calls']:4d} in={s['rows_in']:6d} cache={s['rows_cached']:6d} err={s['errors']} {s.get('error_msg', '')}")

        # ── Phase 3: Single-use ad-hoc p.sql(...) inspection ──────────────────
        t0 = time.perf_counter()
        try:
            sec_sample = p.sql("SELECT sector, n_trades, round(total_pnl, 2) AS pnl FROM sector_pnl ORDER BY total_pnl DESC").to_pylist()
        except Exception as e:
            sec_sample = [{"err": str(e)}]
        cnt_sample = p.sql("SELECT (SELECT count(*) FROM ema_bars) AS n_ema, (SELECT count(*) FROM signals) AS n_sig").to_pylist()[0]
        record("3_adhoc_sql_on_sample", time.perf_counter() - t0, {
            "ema_rows": cnt_sample["n_ema"],
            "signal_rows": cnt_sample["n_sig"],
            "sectors": len(sec_sample),
        })

        # ── Phase 4: Add single-use exploratory diagnostic op ─────────────────
        t0 = time.perf_counter()
        ema_bars["diag_flag"] = fg.op(diag_tail_flag)(ema_bars.alpha, ema_bars.z_score)
        st_diag = run_stage(p, "lim_diag_flag", ema_bars.diag_flag, limit=500)
        dt = time.perf_counter() - t0
        try:
            diag_counts = p.sql(
                "SELECT diag_flag, count(*) AS n FROM ema_bars GROUP BY diag_flag ORDER BY n DESC"
            ).to_pylist()
        except Exception as e:
            diag_counts = [{"err": str(e)}]
        record("4_diag_op_on_limit_500", dt, {
            "status": st_diag["status"],
            "error_msg": st_diag.get("error_msg"),
            "rows_in": st_diag["rows_in"],
            "rows_cached": st_diag["rows_cached"],
            "diag_counts": diag_counts,
        })

        # ── Phase 5: Full 10,000-bar promoted run ─────────────────────────────
        t0 = time.perf_counter()
        full_stages = []
        for sname, tgt in [
            ("full_ret", bars.ret),
            ("full_log_vol", bars.log_vol),
            ("full_spread", bars.spread_cost),
            ("full_ema_stream", ema_bars),
            ("full_z_score", ema_bars.z_score),
            ("full_macro_mult", ema_bars.macro_mult),
            ("full_alpha", ema_bars.alpha),
            ("full_target_pos", ema_bars.target_pos),
            ("full_diag_flag", ema_bars.diag_flag),
            ("full_signals", signals),
            ("full_signals_enriched", signals_enriched),
            ("full_sector_pnl", sector_pnl),
            ("full_sharpe", sharpe_val),
        ]:
            full_stages.append(run_stage(p, sname, tgt))
        dt_full = time.perf_counter() - t0
        try:
            sh_full = p.get(sharpe_val)
        except Exception as e:
            sh_full = f"ERR:{type(e).__name__}:{e}"
        cnt_full = p.sql("SELECT (SELECT count(*) FROM ema_bars) AS n_ema, (SELECT count(*) FROM signals) AS n_sig").to_pylist()[0]
        record("5_full_10k_run_v1", dt_full, {
            "ema_rows": cnt_full["n_ema"],
            "signal_rows": cnt_full["n_sig"],
            "rows_per_s": round(10000.0 / max(dt_full, 1e-6), 1),
            "calls": sum(s["calls"] for s in full_stages),
            "rows_in": sum(s["rows_in"] for s in full_stages),
            "rows_cached": sum(s["rows_cached"] for s in full_stages),
            "errors": sum(s["errors"] for s in full_stages),
            "sharpe": sh_full,
        })
        print("[P1] Stage breakdown (5_full_10k_run_v1):")
        for s in full_stages:
            print(f"     {s['stage']:22s} | {s['wall_s']:6.3f}s | {s['status']:20s} | calls={s['calls']:4d} in={s['rows_in']:6d} cache={s['rows_cached']:6d} err={s['errors']} {s.get('error_msg', '')}")

        # ── Phase 6: Warm no-op rerun ─────────────────────────────────────────
        t0 = time.perf_counter()
        warm_stages = []
        for sname, tgt in [
            ("warm_ret", bars.ret),
            ("warm_log_vol", bars.log_vol),
            ("warm_spread", bars.spread_cost),
            ("warm_z_score", ema_bars.z_score),
            ("warm_macro_mult", ema_bars.macro_mult),
            ("warm_alpha", ema_bars.alpha),
            ("warm_target_pos", ema_bars.target_pos),
            ("warm_diag_flag", ema_bars.diag_flag),
            ("warm_signals", signals),
            ("warm_signals_enriched", signals_enriched),
            ("warm_sector_pnl", sector_pnl),
            ("warm_sharpe", sharpe_val),
        ]:
            warm_stages.append(run_stage(p, sname, tgt))
        dt_warm = time.perf_counter() - t0
        record("6_warm_noop_rerun", dt_warm, {
            "all_ok": all(s["status"] == "succeeded" for s in warm_stages),
            "calls": sum(s["calls"] for s in warm_stages),
            "rows_in": sum(s["rows_in"] for s in warm_stages),
            "rows_cached": sum(s["rows_cached"] for s in warm_stages),
            "errors": sum(s["errors"] for s in warm_stages),
        })

        # ── Phase 7: Overwrite alpha_score op (v2) + incremental rerun ────────
        t0 = time.perf_counter()
        ema_bars["alpha"] = fg.op(alpha_score_v2, name="alpha_score")(
            ema_bars.z_score, ema_bars.macro_mult, ema_bars.spread_cost
        )
        ovw_stages = []
        for sname, tgt in [
            ("ovw_alpha_v2", ema_bars.alpha),
            ("ovw_target_pos", ema_bars.target_pos),
            ("ovw_diag_flag", ema_bars.diag_flag),
            ("ovw_signals", signals),
            ("ovw_signals_enriched", signals_enriched),
            ("ovw_sector_pnl", sector_pnl),
            ("ovw_sharpe", sharpe_val),
        ]:
            ovw_stages.append(run_stage(p, sname, tgt))
        dt_ovw = time.perf_counter() - t0
        try:
            sh_v2 = p.get(sharpe_val)
        except Exception as e:
            sh_v2 = f"ERR:{type(e).__name__}:{e}"
        record("7_overwrite_alpha_v2_rerun", dt_ovw, {
            "all_ok": all(s["status"] == "succeeded" for s in ovw_stages),
            "calls": sum(s["calls"] for s in ovw_stages),
            "rows_in": sum(s["rows_in"] for s in ovw_stages),
            "rows_cached": sum(s["rows_cached"] for s in ovw_stages),
            "errors": sum(s["errors"] for s in ovw_stages),
            "sharpe_v2": sh_v2,
        })
        print("[P1] Stage breakdown (7_overwrite_alpha_v2_rerun):")
        for s in ovw_stages:
            print(f"     {s['stage']:22s} | {s['wall_s']:6.3f}s | {s['status']:20s} | calls={s['calls']:4d} in={s['rows_in']:6d} cache={s['rows_cached']:6d} err={s['errors']} {s.get('error_msg', '')}")

        # ── Phase 8: Append 500 new bars + incremental rerun ──────────────────
        t0 = time.perf_counter()
        bars.append(make_bar_rows(500, start_idx=10_000))
        record("8a_append_500_bars", time.perf_counter() - t0, {"new_bars": 500})

        t0 = time.perf_counter()
        inc_stages = []
        for sname, tgt in [
            ("inc_ret", bars.ret),
            ("inc_log_vol", bars.log_vol),
            ("inc_spread", bars.spread_cost),
            ("inc_ema_stream", ema_bars),
            ("inc_z_score", ema_bars.z_score),
            ("inc_macro_mult", ema_bars.macro_mult),
            ("inc_alpha", ema_bars.alpha),
            ("inc_target_pos", ema_bars.target_pos),
            ("inc_diag_flag", ema_bars.diag_flag),
            ("inc_signals", signals),
            ("inc_signals_enriched", signals_enriched),
            ("inc_sector_pnl", sector_pnl),
            ("inc_sharpe", sharpe_val),
        ]:
            inc_stages.append(run_stage(p, sname, tgt))
        dt_inc = time.perf_counter() - t0
        try:
            sh_inc = p.get(sharpe_val)
        except Exception as e:
            sh_inc = f"ERR:{type(e).__name__}:{e}"
        cnt_inc = p.sql("SELECT (SELECT count(*) FROM bars) AS n_b, (SELECT count(*) FROM ema_bars) AS n_ema, (SELECT count(*) FROM signals) AS n_sig").to_pylist()[0]
        record("8b_incremental_rerun_500", dt_inc, {
            "bars": cnt_inc["n_b"],
            "ema_rows": cnt_inc["n_ema"],
            "signal_rows": cnt_inc["n_sig"],
            "calls": sum(s["calls"] for s in inc_stages),
            "rows_in": sum(s["rows_in"] for s in inc_stages),
            "rows_cached": sum(s["rows_cached"] for s in inc_stages),
            "errors": sum(s["errors"] for s in inc_stages),
            "sharpe_inc": sh_inc,
        })
        print("[P1] Stage breakdown (8b_incremental_rerun_500):")
        for s in inc_stages:
            print(f"     {s['stage']:22s} | {s['wall_s']:6.3f}s | {s['status']:20s} | calls={s['calls']:4d} in={s['rows_in']:6d} cache={s['rows_cached']:6d} err={s['errors']} {s.get('error_msg', '')}")

        # ── Phase 9: Final SQL & cache-reuse audit ────────────────────────────
        t0 = time.perf_counter()
        jobs_tbl = p.sql("SELECT id, name, status FROM fg.jobs ORDER BY submitted").to_pylist()
        try:
            final_sectors = p.sql("SELECT sector, n_trades, round(total_pnl, 2) AS total_pnl FROM sector_pnl ORDER BY total_pnl DESC").to_pylist()
        except Exception as e:
            final_sectors = [{"err": str(e)}]
        record("9_final_sql_audit", time.perf_counter() - t0, {
            "jobs_count": len(jobs_tbl),
            "sectors": final_sectors,
        })


if __name__ == "__main__":
    main()
