from __future__ import annotations

from collections.abc import Iterator

from ops._types import (
    AirportInput,
    CrewAssignment,
    DelayAlert,
    FlightTelemetry,
    FlowCommand,
    SectorBeacon,
    SectorMetric,
)


def fuel_burn_rate(altitude_ft: int, speed_kt: int, phase: str) -> float:
    base = 110.0 if phase in {"DEPARTURE", "CLIMB"} else (85.0 if phase == "HOLDING" else 65.0)
    alt_factor = max(0.65, 1.0 - (altitude_ft / 120_000.0))
    return round(base * alt_factor * (speed_kt / 350.0), 2)


def wind_adjusted_eta(delay_min: int, speed_kt: int, phase: str) -> float:
    rem = 12.0 if phase in {"APPROACH", "LANDED"} else (45.0 if phase == "HOLDING" else 90.0)
    return round(rem * (400.0 / max(120, speed_kt)) + delay_min, 2)


def turbulence_severity(turbulence_idx: float, altitude_ft: int) -> str:
    adj = turbulence_idx + (0.12 if 10000 <= altitude_ft <= 30000 else 0.0)
    if adj >= 0.78:
        return "SEVERE"
    if adj >= 0.45:
        return "MODERATE"
    return "LIGHT"


def hold_pattern_flag(phase: str, delay_min: int, fuel_lbs: int) -> bool:
    return bool(phase == "HOLDING" or (delay_min >= 40 and fuel_lbs < 12000))


def runway_slot_cost(airport: str, delay_min: int, hold: bool) -> float:
    hub_mult = {"KJFK": 1.6, "KLAX": 1.4, "KORD": 1.35, "KDEN": 1.15}[airport]
    return round((delay_min * 42.0 + (650.0 if hold else 0.0)) * hub_mult, 2)


def event_priority(delay_min: int, turb: str, hold: bool) -> int:
    score = delay_min + (35 if turb == "SEVERE" else (15 if turb == "MODERATE" else 0)) + (40 if hold else 0)
    return 1 if score >= 80 else (2 if score >= 45 else 3)


def track_airport_ops(rows: Iterator[AirportInput]) -> Iterator[DelayAlert]:
    cumulative = 0
    for row in rows:
        cumulative += row.delay_min
        if row.delay_min >= 25 or row.hold_pattern_flag:
            severity = "RED" if cumulative >= 400 or row.delay_min >= 60 else "AMBER"
            yield DelayAlert(f"AL_{row.airport}_{row.id}", row.flight_id, cumulative, severity, row.seq)


def alert_gate_impact(cum_delay: int, severity_level: str) -> int:
    base = 3 if severity_level == "RED" else 1
    return base + min(6, cum_delay // 250)


def alert_passenger_exposure(gate_impact: int, airport: str) -> int:
    avg_pax = {"KJFK": 185, "KLAX": 175, "KORD": 160, "KDEN": 145}[airport]
    return gate_impact * avg_pax


def alert_dispatch_code(airport: str, flight_id: str, severity_level: str, gate_impact: int) -> str:
    return f"{airport}:{severity_level}:{flight_id}:G{gate_impact}"


class CrewDispatchActor:
    def __init__(self, max_duty_hours: float) -> None:
        self.limit = max_duty_hours
        self.duty_hours = {"CREW_A": 2.0, "CREW_B": 4.5, "CREW_C": 9.5}
        self.assignments: dict[str, CrewAssignment] = {}

    def __call__(self, flight_id: str, crew_id: str, flight_hours: float) -> CrewAssignment:
        if flight_id in self.assignments:
            raise ValueError(f"{flight_id} already has an assigned crew")
        duty = self.duty_hours.get(crew_id, 0.0) + flight_hours
        if flight_hours <= 0 or duty > self.limit:
            raise ValueError(f"Invalid duty hours for {crew_id}")
        assignment = CrewAssignment(flight_id, crew_id, round(duty, 2))
        self.duty_hours[crew_id] = assignment.new_duty_hours
        self.assignments[flight_id] = assignment
        return assignment


def parse_adsb(alt_ft: int, speed_kt: int) -> float:
    return round((speed_kt / 500.0) * 0.6 + (1.0 - min(1.0, alt_ft / 40000.0)) * 0.4, 4)


def separation_risk(kinematic: float, prox_nm: float) -> float:
    prox_factor = max(0.0, min(1.0, (10.0 - prox_nm) / 10.0))
    return round(min(1.0, 0.45 * kinematic + 0.55 * prox_factor), 4)


def sector_monitor(rows: Iterator[SectorBeacon]) -> Iterator[SectorMetric]:
    high = 0
    for i, row in enumerate(rows, 1):
        high += row.prox_nm <= 3.5
        yield SectorMetric(f"SM_{row.id}", row.flight_id, i, high)


def dispatch_controller(history: Iterator[FlightTelemetry]) -> FlowCommand:
    current = max(history, key=lambda row: row.round_num)
    spacing = current.spacing_sec + (15 if current.congestion > 0.4 else -5)
    turn = current.round_num + 1
    return FlowCommand(f"cmd_{turn}", turn, spacing)


def flight_simulator(cmd: FlowCommand) -> FlightTelemetry:
    congestion = round(max(0.1, 1.0 - cmd.spacing_sec / 180), 3)
    return FlightTelemetry(f"tel_{cmd.round_num}", cmd.round_num, congestion, cmd.spacing_sec)
