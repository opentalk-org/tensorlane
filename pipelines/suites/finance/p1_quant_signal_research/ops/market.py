"""Deterministic synthetic input streams."""

import random
from collections.abc import Iterator

from ops._types import MarketBar, TickerMeta

UNIVERSE = (
    ("AAPL", "Tech"),
    ("MSFT", "Tech"),
    ("NVDA", "Tech"),
    ("GOOG", "Tech"),
    ("AMZN", "Tech"),
    ("META", "Tech"),
    ("TSLA", "Auto"),
    ("JPM", "Fin"),
    ("BAC", "Fin"),
    ("GS", "Fin"),
    ("XOM", "Energy"),
    ("CVX", "Energy"),
    ("JNJ", "Health"),
    ("UNH", "Health"),
    ("PFE", "Health"),
    ("HD", "Retail"),
    ("WMT", "Retail"),
    ("COST", "Retail"),
    ("NFLX", "Media"),
    ("AMD", "Tech"),
)


def make_meta_rows(seed: int) -> Iterator[TickerMeta]:
    rng = random.Random(seed)
    for tkr, sector in UNIVERSE:
        yield TickerMeta(
            id=tkr,
            ticker=tkr,
            sector=sector,
            beta=round(rng.uniform(0.65, 1.65), 3),
            adv_usd=round(rng.uniform(5e7, 8e8), 2),
            fee_bps=round(rng.uniform(0.5, 2.5), 2),
        )


def make_bar_rows(n_bars: int, seed: int) -> Iterator[MarketBar]:
    rng = random.Random(seed)
    prices = {t: 50.0 + (i * 11.5) for i, (t, _) in enumerate(UNIVERSE)}
    for k in range(n_bars):
        bar_idx, symbol = divmod(k, len(UNIVERSE))
        tkr, _ = UNIVERSE[symbol]
        open_px = prices[tkr]
        ret = rng.gauss(0.0002, 0.012)
        close_px = max(open_px * (1.0 + ret), 1.0)
        high_px = max(open_px, close_px) * (1.0 + abs(rng.gauss(0.0, 0.004)))
        low_px = min(open_px, close_px) * (1.0 - abs(rng.gauss(0.0, 0.004)))
        volume = float(int(rng.lognormvariate(9.5, 0.6)))
        bid_ask_bps = round(rng.uniform(0.8, 6.0), 2)
        prices[tkr] = close_px
        yield MarketBar(
            id=f"b{k:05d}",
            ticker=tkr,
            bar_idx=bar_idx,
            open_px=round(open_px, 4),
            high_px=round(high_px, 4),
            low_px=round(low_px, 4),
            close_px=round(close_px, 4),
            volume=volume,
            bid_ask_bps=bid_ask_bps,
        )
