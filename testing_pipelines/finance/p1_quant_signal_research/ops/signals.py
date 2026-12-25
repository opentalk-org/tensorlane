"""Per-symbol moving averages, cross-sectional features and signal evaluation."""

import asyncio
import math
from collections.abc import Iterator

from ops._types import BarStreamRow, EmaBar, SharpeSummary, TradeSignal, ZScore


def calc_return(open_px: float, close_px: float) -> float:
    return (close_px - open_px) / max(open_px, 1e-6)


def calc_log_vol(high_px: float, low_px: float, volume: float) -> float:
    hl_ratio = max(high_px / max(low_px, 1e-6), 1.0 + 1e-9)
    return math.log(hl_ratio) * math.log1p(max(volume, 0.0))


def calc_spread_cost(bid_ask_bps: float, volume: float) -> float:
    return bid_ask_bps / max(math.sqrt(volume / 1000.0), 0.25)


def ema_vol_stream(rows: Iterator[BarStreamRow]) -> Iterator[EmaBar]:
    """Each invocation consumes one ticker's chronological bars."""
    fast = slow = variance = 0.0
    last_index = None
    for row in rows:
        px = row.close_px
        if last_index is None:
            fast = slow = px
            variance = row.ret**2 + 1e-6
        elif row.bar_idx <= last_index:
            raise ValueError(f"out-of-order market bar {row.id}")
        last_index = row.bar_idx
        fast += 2.0 / 9.0 * (px - fast)
        slow += 2.0 / 25.0 * (px - slow)
        variance = 0.1 * row.ret**2 + 0.9 * variance
        yield EmaBar(
            f"ema_{row.id}",
            row.id,
            row.bar_idx,
            px,
            row.ret,
            row.log_vol,
            row.spread_cost,
            (fast - slow) / max(slow, 1e-6),
            math.sqrt(max(variance, 1e-10)),
        )


def cross_sectional_zscore(
    tickers: list[str], momentums: list[float], vols: list[float]
) -> list[ZScore]:
    if not tickers:
        return []
    raw = [m / max(v, 1e-4) for m, v in zip(momentums, vols, strict=True)]
    mean = math.fsum(raw) / len(raw)
    variance = math.fsum((x - mean) ** 2 for x in raw) / len(raw)
    std = math.sqrt(variance) if variance > 1e-12 else 1.0
    return [
        ZScore(ticker, (x - mean) / std) for ticker, x in zip(tickers, raw, strict=True)
    ]


async def macro_regime_overlay(ticker: str, bar_idx: int) -> float:
    """Simulate a repeatable 0.5 to 1.5 ms lookup."""
    jitter = (sum(map(ord, ticker)) + bar_idx) % 256
    await asyncio.sleep(0.0005 + jitter / 255_000)
    return 1.0 + 0.25 * math.sin(bar_idx / 40.0)


def alpha_score(
    z_score: float, macro_mult: float, spread_cost: float, version: int
) -> float:
    if version == 1:
        signal = z_score * macro_mult
        penalty = min(spread_cost * 0.02, 0.5)
    elif version == 2:
        signal = math.tanh(z_score * 0.75) * 2.0 * (0.85 + 0.15 * macro_mult)
        penalty = min(spread_cost * 0.035, 0.65)
    else:
        raise ValueError(f"unknown alpha model {version}")
    # Trading costs can erase a signal but cannot reverse its sign.
    return math.copysign(max(abs(signal) - penalty, 0.0), signal)


def risk_adjusted_size(alpha: float, ewma_vol: float) -> float:
    raw_qty = alpha * 0.015 / max(ewma_vol, 0.002)
    return max(min(raw_qty * 100.0, 500.0), -500.0)


def generate_trade_signals(
    ticker: str,
    bar_idx: int,
    alpha: float,
    target_pos: float,
    close_px: float,
    ret: float,
) -> Iterator[TradeSignal]:
    if abs(alpha) < 0.85:
        return
    side = "BUY" if alpha > 0 else "SELL"
    qty = abs(target_pos)
    yield TradeSignal(
        ticker, bar_idx, "primary", side, round(qty, 2), close_px, ret, alpha
    )
    if abs(alpha) > 1.65:
        hedge_side = "SELL" if side == "BUY" else "BUY"
        yield TradeSignal(
            ticker,
            bar_idx,
            "hedge",
            hedge_side,
            round(qty * 0.35, 2),
            close_px,
            ret,
            alpha,
        )


def exec_slippage_model(
    side: str, qty: float, ref_px: float, bar_ret: float, alpha: float
) -> float:
    direction = 1.0 if side == "BUY" else -1.0
    expected_move = direction * (bar_ret * 0.6 + alpha * 0.0012)
    impact = 0.00015 * math.sqrt(max(qty, 0.0))
    return qty * ref_px * (expected_move - impact)


def compute_sharpe(pnls: Iterator[float | None]) -> SharpeSummary:
    """Online sample variance and path-dependent drawdown in chronological order."""
    count = wins = 0
    total = peak = max_dd = mean = sum_squares = 0.0
    for pnl in pnls:
        if pnl is None:
            raise ValueError("trade is missing its net P&L")
        count += 1
        wins += pnl > 0
        total += pnl
        peak = max(peak, total)
        max_dd = max(max_dd, peak - total)
        delta = pnl - mean
        mean += delta / count
        sum_squares += delta * (pnl - mean)
    std = math.sqrt(sum_squares / (count - 1)) if count > 1 else 0.0
    sharpe = (mean / std) * math.sqrt(252.0) if std > 0 else 0.0
    return SharpeSummary(
        count,
        round(sharpe, 4),
        round(wins / max(count, 1), 4),
        round(total, 2),
        round(max_dd, 2),
    )


def diag_tail_flag(alpha: float, z_score: float) -> str:
    if abs(alpha) > 1.8 and abs(z_score) > 2.0:
        return "EXTREME_TAIL"
    if abs(alpha) > 0.85:
        return "ACTIVE"
    return "NEUTRAL"
