"""Failures stay failures: a row that raises is retried, recorded in tl.errors and left out
of the cache while the others commit; a fix recomputes only the rows it selects."""

from pathlib import Path


HERE = Path(__file__).resolve().parent


def half(x: int) -> float:
    """Half of x; x = 3 is bad input."""
    if x == 3:
        raise ValueError(f"bad x: {x}")
    return x / 2


def half_fixed(x: int) -> float:
    """Half of x."""
    return x / 2
