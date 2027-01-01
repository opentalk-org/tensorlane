from __future__ import annotations

import random
from collections.abc import Iterator

from ops._types import AisBeacon, Vessel

PORTS = ("ROTTERDAM", "SINGAPORE", "SHANGHAI", "BUSAN", "ANTWERP", "HAMBURG", "LOS_ANGELES", "SAVANNAH")
LANES = ("ASIA_EUR", "TRANS_PAC", "TRANS_ATL", "INTRA_ASIA")


def make_vessel_row(idx: int, salt: int = 0) -> Vessel:
    rng = random.Random(300000 + idx * 53 + salt * 4099)
    return Vessel(
        id=f"VSL-{idx:04d}",
        imo=f"IMO{9000000 + idx}",
        lane=LANES[idx % len(LANES)],
        dest_port=PORTS[idx % len(PORTS)],
        teu_capacity=rng.choice([4000, 8000, 12000, 18000]),
        distance_nm=round(rng.uniform(450.0, 9200.0), 1),
        cruise_knots=round(rng.uniform(14.0, 22.5), 2),
        flag_state=rng.choice(["PA", "LR", "MH", "SG", "HK", "NO", "DK"]),
    )


def make_beacon_rows(n: int = 10) -> list[AisBeacon]:
    return [
        AisBeacon(
            id=f"BCN-{i:03d}",
            vessel_id=f"VSL-{i:04d}",
            speed_kt=15.0 + i % 6,
            heading_deg=90.0 + i % 5 * 3.0,
            corridor_deg=90.0,
        )
        for i in range(n)
    ]


def make_vessels(count: int, salt: int) -> Iterator[Vessel]:
    for idx in range(count):
        yield make_vessel_row(idx, salt)
