from __future__ import annotations

import asyncio
import random
from collections.abc import Iterator

from ops._types import CustomsInfo, OrderValidation, ShipmentLeg, SkewedPackResult


def compute_dynamic_cost(weight_kg: float, priority: int) -> float:
    return round(weight_kg * (1.0 + 0.5 * priority), 4)


def pack_skewed_raw(ids: list[str], weight_cost: list[float]) -> list[SkewedPackResult]:
    return [
        SkewedPackResult(rid, cost, round(cost * 1.25 + 1.0, 4))
        for rid, cost in zip(ids, weight_cost, strict=True)
    ]


def pack_computed_cost(computed_cost: list[float]) -> list[float]:
    return [round(c * 2.0, 4) for c in computed_cost]


def callable_cost_fn(weight_kg: float, fragile: bool) -> float:
    return weight_kg * (2.5 if fragile else 1.0)


def pack_callable_cost(
    ids: list[str], weight_kg: list[float], fragile: list[bool], cost: list[float]
) -> list[str]:
    return [
        f"{rid}:{'F' if fr else 'S'}:{w:.2f}:{price:.2f}"
        for rid, w, fr, price in zip(ids, weight_kg, fragile, cost, strict=True)
    ]


def oom_scorer(ids: list[str], kind: list[str], weight_cost: list[float]) -> list[str]:
    if "toxic_oom" in kind:
        raise MemoryError("single parcel exceeds the memory budget")
    if len(ids) > 1 and "heavy_pair" in kind:
        raise MemoryError("heavy parcel requires a singleton batch")
    return [f"ok:{rid}:{k}:{cost:.1f}" for rid, k, cost in zip(ids, kind, weight_cost, strict=True)]


def downstream_consumer(oom_res: str) -> str:
    return f"downstream({oom_res})"


class FlakyBatch:
    """Fail about half of the attempts at a tagged parcel. A retry runs in a
    fresh process, so no attempt can count the failures before it."""

    def __call__(self, ids: list[str], tags: list[str]) -> list[str]:
        for rid, tag in zip(ids, tags, strict=True):
            if tag == "crash_sometimes" and random.random() < 0.5:
                raise RuntimeError(f"transient processing failure for {rid}")
        return [f"survived:{rid}:{tag}" for rid, tag in zip(ids, tags, strict=True)]


def perm_crash_batch(ids: list[str], tags: list[str]) -> list[str]:
    if "crash_always" in tags:
        raise RuntimeError("permanent parcel processing failure")
    return [f"safe:{rid}:{tag}" for rid, tag in zip(ids, tags, strict=True)]


class SlowBatch:
    def __init__(self) -> None:
        self.attempted: set[str] = set()

    async def __call__(self, ids: list[str], modes: list[str]) -> list[str]:
        for rid, mode in zip(ids, modes, strict=True):
            if mode == "slow_always" or (mode == "slow_once" and rid not in self.attempted):
                self.attempted.add(rid)
                await asyncio.sleep(3)
        return [f"timely:{rid}:{mode}" for rid, mode in zip(ids, modes, strict=True)]


def stage1_validate(sku: str, qty: int) -> OrderValidation:
    return OrderValidation(sku=sku, qty=qty, valid=qty > 0)


def stage2a_air(val: OrderValidation) -> float:
    if not val.valid:
        raise ValueError(f"Invalid quantity for {val.sku}")
    return round(val.qty * 4.5, 2)


def stage2b_sea(val: OrderValidation) -> float:
    if not val.valid:
        raise ValueError(f"Invalid quantity for {val.sku}")
    return round(val.qty * 1.2, 2)


def stage3_customs(air: float, sea: float, sku: str) -> CustomsInfo:
    cheaper = "sea" if sea <= air else "air"
    return CustomsInfo(sku=sku, mode=cheaper, cost=min(air, sea), savings=round(abs(air - sea), 2))


def stage4_expand(customs: CustomsInfo) -> Iterator[ShipmentLeg]:
    for leg in ("origin_port", "dest_port"):
        yield ShipmentLeg(sku=customs.sku, leg=leg, mode=customs.mode, cost=customs.cost)
