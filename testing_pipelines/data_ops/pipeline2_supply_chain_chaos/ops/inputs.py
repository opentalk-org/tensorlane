from __future__ import annotations

from ops._types import Parcel, SupplyOrder


def make_parcels() -> list[Parcel]:
    return [
        Parcel(id="z0", weight_cost=0.0, weight_kg=0.0, priority=0, fragile=False),
        Parcel(id="z1", weight_cost=0.0, weight_kg=0.0, priority=1, fragile=True),
        Parcel(id="tiny", weight_cost=0.001, weight_kg=0.001, priority=0, fragile=False),
        Parcel(id="oversized1", weight_cost=250.0, weight_kg=150.0, priority=2, fragile=True),
        Parcel(id="oversized2", weight_cost=999.5, weight_kg=200.0, priority=1, fragile=False),
    ] + [
        Parcel(
            id=f"n{i}",
            weight_cost=float(i * 17 % 95 + 1),
            weight_kg=float(i * 7 % 30 + 1),
            priority=i % 3,
            fragile=i % 4 == 0,
        )
        for i in range(25)
    ]


def make_orders() -> list[SupplyOrder]:
    return [SupplyOrder(id=f"ord{i}", sku=f"SKU_{i % 3}", qty=10 + i * 5) for i in range(12)]
