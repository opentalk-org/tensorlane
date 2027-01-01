from __future__ import annotations

import random

from ops._types import FlightEvent

AIRPORTS = ("KJFK", "KLAX", "KORD", "KDEN")
AIRLINES = ("DAL", "UAL", "AAL", "SWA")
PHASES = ("DEPARTURE", "CLIMB", "CRUISE", "HOLDING", "APPROACH", "LANDED")


def make_flight_events(n: int = 180, seed: int = 303) -> list[FlightEvent]:
    rng = random.Random(seed)
    rows = []
    for i in range(n):
        ap = AIRPORTS[i % len(AIRPORTS)]
        al = AIRLINES[i // 2 % len(AIRLINES)]
        flt = f"{al}{100 + i % 12}"
        rows.append(
            FlightEvent(
                id=f"FE{i:04d}",
                flight_id=flt,
                airport=ap,
                airline=al,
                seq=i,
                phase=PHASES[i % len(PHASES)],
                altitude_ft=rng.choice([0, 3500, 12000, 28000, 35000, 38000]),
                speed_kt=rng.randint(140, 510),
                fuel_lbs=rng.randint(4500, 38000),
                delay_min=rng.choice([0, 0, 5, 12, 25, 45, 70]),
                turbulence_idx=round(rng.uniform(0.0, 1.0), 3),
            )
        )
    return rows
