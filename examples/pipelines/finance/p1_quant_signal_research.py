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
import pathlib
import random
import resource
import tempfile
import time
from collections.abc import Iterable, Iterator
from typing import Any, TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(pathlib.Path(__file__).with_suffix(".trun"))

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


class EmaBar(TypedDict):
    id: str
    bar_id: str
    ticker: str
    bar_idx: int
    close_px: float
    ret: float
    log_vol: float
    spread_cost: float
    momentum: float
    ewma_vol: float


class TradeSignal(TypedDict):
    ticker: str
    bar_idx: int
    leg: str
    side: str
    qty: float
    ref_px: float
    bar_ret: float
    alpha: float


class SharpeSummary(TypedDict):
    n_trades: int
    sharpe: float
    win_rate: float
    total_pnl: float
    max_dd: float


class BarStreamRow(TypedDict):
    id: str
    ticker: str
    bar_idx: int
    close_px: float
    ret: float
    log_vol: float
    spread_cost: float


def ema_vol_stream(
    rows: Iterator[BarStreamRow], state: EmaState = FRESH_EMA
) -> Iterator[EmaBar | EmaState]:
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
) -> Iterator[TradeSignal]:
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


def compute_sharpe(pnls: Iterable[float]) -> SharpeSummary:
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


def main() -> None:
    def record(name: str, dt: float, extra: dict[str, Any] | None = None) -> None:
        s_mb, c_mb = rss_mb()
        print(f"[P1] {name:32s} | {dt:7.3f}s | rss={s_mb:.1f}/{c_mb:.1f}MB | {extra or ''}", flush=True)

    with tempfile.TemporaryDirectory(prefix="fg_p1_") as tmpdir:
        t0 = time.perf_counter()
        p = fg.project("quant_signal_research", store=tmpdir)
        p.replace(_LANE, "quant_signal_research.p1_quant_signal_research.meta", make_meta_rows())
        p.replace(_LANE, "quant_signal_research.p1_quant_signal_research.bars", make_bar_rows(10_000, start_idx=0))
        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        record("1_define_10k_bars_and_plan", time.perf_counter() - t0, {"bars": 10000, "meta": len(TICKERS), "plan": bool(pln)})

        t0 = time.perf_counter()
        j_wip = p.run_lane(TRUN_PATH, target="wip_sample").wait(60)
        record("2_wip_run_limit_500", time.perf_counter() - t0, {"status": j_wip.status})

        t0 = time.perf_counter()
        j_full = p.run_lane(TRUN_PATH, target="full_10k").wait(60)
        record("3_full_10k_run", time.perf_counter() - t0, {"status": j_full.status})

        t0 = time.perf_counter()
        p.append(_LANE, "quant_signal_research.p1_quant_signal_research.bars", make_bar_rows(500, start_idx=10_000))
        j_inc = p.run_lane(TRUN_PATH, target="full_10k").wait(60)
        record("4_append_500_and_rerun", time.perf_counter() - t0, {"status": j_inc.status})

        jobs_tbl = p.sql(_LANE, "SELECT id, name, status FROM fg.jobs ORDER BY submitted").to_pylist()
        record("5_final_sql_audit", 0.0, {"jobs_count": len(jobs_tbl)})


if __name__ == "__main__":
    main()
