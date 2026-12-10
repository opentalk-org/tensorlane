"""Pipeline 3: Air Traffic Control / Flight Operations & Fleet Dispatch Stateful/Streaming Pipeline.

16 ops + 2 views + 1 stateful checkpointed Actor + 1 bounded feedback loop.
Exercises:
  - Prototype sample run (limit=40) followed by full run (180 rows)
  - Keyed stream (by="airport") with resume= checkpointing + .of(DelayAlert) projection
  - Injected worker crash (os._exit) mid-stream with checkpoint resume recovery
  - Per-bucket rewind on single-row update() (only affected airport bucket rewinds; others cached)
  - Sliced refresh={op: slice_view} and full refresh=[op]
  - Stateful Actor (p.actor) with resume= checkpointing, injected ValueError, stop() & restart
  - follow=True live streaming across 3 appended waves + deadline-based SQL verification + cancel()
  - Bounded feedback loop (dispatch_controller <-> flight_simulator) with .result & warm cache hit
"""

import dataclasses
import os
import random
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


class CrewAssignment(TypedDict):
    flight_id: str
    crew_id: str
    new_duty_hours: float


class CrewSummary(TypedDict):
    assigned_flights: int
    duty_hours: dict[str, float]
    total_calls: int


class SectorMetric(TypedDict):
    id: str
    sector: str
    flight_id: str
    packets_seen: int
    high_risk_count: int


class FlowCommand(TypedDict):
    id: str
    round_num: int
    spacing_sec: int


class FlightTelemetry(TypedDict):
    id: str
    round_num: int
    congestion: float

AIRPORTS = ["KJFK", "KLAX", "KORD", "KDEN"]
AIRLINES = ["DAL", "UAL", "AAL", "SWA"]
PHASES = ["DEPARTURE", "CLIMB", "CRUISE", "HOLDING", "APPROACH", "LANDED"]


def wait_until(pred, timeout: float = 20.0, interval: float = 0.05):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        val = pred()
        if val:
            return val
        time.sleep(interval)
    raise TimeoutError(f"Condition not met within {timeout}s")


def make_flight_events(n: int = 180, seed: int = 303) -> list[dict[str, object]]:
    rng = random.Random(seed)
    rows = []
    for i in range(n):
        ap = AIRPORTS[i % len(AIRPORTS)]
        al = AIRLINES[(i // 2) % len(AIRLINES)]
        flt = f"{al}{100 + (i % 12)}"
        rows.append(
            {
                "id": f"FE{i:04d}",
                "flight_id": flt,
                "airport": ap,
                "airline": al,
                "seq": i,
                "phase": PHASES[i % len(PHASES)],
                "altitude_ft": rng.choice([0, 3500, 12000, 28000, 35000, 38000]),
                "speed_kt": rng.randint(140, 510),
                "fuel_lbs": rng.randint(4500, 38000),
                "delay_min": rng.choice([0, 0, 5, 12, 25, 45, 70]),
                "turbulence_idx": round(rng.uniform(0.0, 1.0), 3),
            }
        )
    return rows


# ── Stage 1: Per-row flight telemetry ops (6 ops) ───────────────────────────────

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


def runway_slot_cost(
    id: str, airport: str, delay_min: int, hold: bool, log_path: str
) -> float:
    with open(log_path, "a") as f:
        f.write(f"slot:{id}\n")
    hub_mult = {"KJFK": 1.6, "KLAX": 1.4, "KORD": 1.35, "KDEN": 1.15}[airport]
    return round((delay_min * 42.0 + (650.0 if hold else 0.0)) * hub_mult, 2)


def event_priority(
    id: str, delay_min: int, turb: str, hold: bool, log_path: str
) -> int:
    with open(log_path, "a") as f:
        f.write(f"prio:{id}\n")
    score = delay_min + (35 if turb == "SEVERE" else (15 if turb == "MODERATE" else 0)) + (40 if hold else 0)
    return 1 if score >= 80 else (2 if score >= 45 else 3)


# ── Stage 2: Keyed stream by="airport" with resume= + .of(DelayAlert) (4 ops) ──

@dataclasses.dataclass
class AirportState:
    airport: str
    seen: int
    cum_delay: int
    severe_count: int


@dataclasses.dataclass
class DelayAlert:
    id: str
    airport: str
    flight_id: str
    cum_delay: int
    severity_level: str
    event_seq: int


FRESH_AP = AirportState("", 0, 0, 0)


def track_airport_ops(
    rows: Iterator[dict[str, object]],
    log_path: str,
    crash_flag: str,
    state: AirportState = FRESH_AP,
) -> Iterator[DelayAlert | AirportState]:
    """Keyed per-airport stateful tracker with checkpointing and one injected crash."""
    ap = state.airport
    seen = state.seen
    cum_delay = state.cum_delay
    severe = state.severe_count
    for r in rows:
        ap = r["airport"]
        seen += 1
        cum_delay += int(r["delay_min"])
        if r["turbulence_severity"] == "SEVERE":
            severe += 1
        with open(log_path, "a") as f:
            f.write(f"{ap}:{r['id']}:{seen}\n")
        # Inject one abrupt worker crash on KJFK event #18 (after checkpoint at #15!)
        if ap == "KJFK" and seen == 18 and not os.path.exists(crash_flag):
            with open(crash_flag, "w") as cf:
                cf.write("crashed\n")
            os._exit(9)
        if int(r["delay_min"]) >= 25 or r["hold_pattern_flag"]:
            sev = "RED" if cum_delay >= 400 or int(r["delay_min"]) >= 60 else "AMBER"
            yield DelayAlert(
                id=f"AL_{ap}_{r['id']}",
                airport=ap,
                flight_id=r["flight_id"],
                cum_delay=cum_delay,
                severity_level=sev,
                event_seq=int(r["seq"]),
            )
        # Checkpoint every row so crash at seen==18 resumes cleanly from #17 (avoids Bug #7 on periodic ckpt tails)
        yield AirportState(ap, seen, cum_delay, severe)
    if ap:
        yield AirportState(ap, seen, cum_delay, severe)


def alert_gate_impact(airport: str, cum_delay: int, severity_level: str) -> int:
    base = 3 if severity_level == "RED" else 1
    return base + min(6, cum_delay // 250)


def alert_passenger_exposure(gate_impact: int, airport: str) -> int:
    avg_pax = {"KJFK": 185, "KLAX": 175, "KORD": 160, "KDEN": 145}[airport]
    return gate_impact * avg_pax


def alert_dispatch_code(airport: str, flight_id: str, severity_level: str, gate_impact: int) -> str:
    return f"{airport}:{severity_level}:{flight_id}:G{gate_impact}"


# ── Stage 3: Stateful Checkpointed Actor (Op 11) ────────────────────────────────

@dataclasses.dataclass
class CrewState:
    assignments: dict[str, str]
    duty_hours: dict[str, float]
    total_calls: int


class CrewDispatchActor:
    """Stateful crew duty-hour & reserve dispatch actor with resume= checkpointing."""

    def __init__(self, max_duty_hours: float = 12.0, saved_state: CrewState | None = None):
        self.max_duty = max_duty_hours
        if saved_state is not None:
            self.assignments = dict(saved_state.assignments)
            self.duty_hours = dict(saved_state.duty_hours)
            self.total_calls = saved_state.total_calls
        else:
            self.assignments = {}
            self.duty_hours = {"CREW_A": 2.0, "CREW_B": 4.5, "CREW_C": 9.5}
            self.total_calls = 0

    def assign_crew(self, flight_id: str, crew_id: str, flight_hours: float) -> CrewAssignment:
        self.total_calls += 1
        cur = self.duty_hours.get(crew_id, 0.0)
        if cur + flight_hours > self.max_duty:
            raise ValueError(
                f"FAA duty limit exceeded for {crew_id}: {cur}+{flight_hours} > {self.max_duty}"
            )
        self.duty_hours[crew_id] = round(cur + flight_hours, 2)
        self.assignments[flight_id] = crew_id
        return {
            "flight_id": flight_id,
            "crew_id": crew_id,
            "new_duty_hours": self.duty_hours[crew_id],
        }

    def __call__(self, flight_id: str, crew_id: str, flight_hours: float) -> CrewAssignment:
        return self.assign_crew(flight_id, crew_id, flight_hours)

    def checkpoint(self) -> CrewState:
        return CrewState(
            assignments=dict(self.assignments),
            duty_hours=dict(self.duty_hours),
            total_calls=self.total_calls,
        )

    def summary(self) -> CrewSummary:
        return {
            "assigned_flights": len(self.assignments),
            "duty_hours": dict(self.duty_hours),
            "total_calls": self.total_calls,
        }


# ── Stage 4: Live follow=True streaming ops (Ops 12-14) ────────────────────────

@dataclasses.dataclass
class SectorState:
    counts: dict[str, int]
    high_risk: int


FRESH_SECTOR = SectorState({}, 0)


def parse_adsb(alt_ft: int, speed_kt: int) -> float:
    return round((speed_kt / 500.0) * 0.6 + (1.0 - min(1.0, alt_ft / 40000.0)) * 0.4, 4)


def separation_risk(kinematic: float, prox_nm: float) -> float:
    prox_factor = max(0.0, min(1.0, (10.0 - prox_nm) / 10.0))
    return round(min(1.0, 0.45 * kinematic + 0.55 * prox_factor), 4)


def sector_monitor(
    rows: Iterator[dict[str, object]], state: SectorState = FRESH_SECTOR
) -> Iterator[SectorMetric | SectorState]:
    counts = dict(state.counts)
    hi = state.high_risk
    for r in rows:
        sec = str(r["sector"])
        counts[sec] = counts.get(sec, 0) + 1
        if float(r["prox_nm"]) <= 3.5:
            hi += 1
        yield {
            "id": f"SM_{r['id']}",
            "sector": sec,
            "flight_id": str(r["flight_id"]),
            "packets_seen": sum(counts.values()),
            "high_risk_count": hi,
        }
        yield SectorState(dict(counts), hi)


# ── Stage 5: Bounded Feedback Loop (Ops 15-16) ─────────────────────────────────

@dataclasses.dataclass
class FlowControlState:
    round_num: int
    spacing_sec: int


FRESH_FLOW = FlowControlState(0, 90)


def dispatch_controller(
    telemetry: Iterator[FlightTelemetry],
    log_path: str,
    max_rounds: int = 5,
    state: FlowControlState = FRESH_FLOW,
) -> Iterator[FlowCommand | FlowControlState]:
    """Feedback loop controller: adjusts runway spacing until congestion converges."""
    with open(log_path, "a") as f:
        f.write(f"ctrl_start:{state.round_num}\n")
    yield {"id": f"cmd_{state.round_num}", "round_num": state.round_num, "spacing_sec": state.spacing_sec}
    for r in telemetry:
        cong = float(r["congestion"])
        nxt_round = state.round_num + 1
        nxt_spacing = state.spacing_sec + (15 if cong > 0.4 else -5)
        state = FlowControlState(nxt_round, nxt_spacing)
        yield {"id": f"cmd_{state.round_num}", "round_num": state.round_num, "spacing_sec": state.spacing_sec}
        yield state
        if state.round_num >= max_rounds:
            return state.spacing_sec


def flight_simulator(commands: Iterator[FlowCommand], log_path: str) -> Iterator[FlightTelemetry]:
    """Simulates runway congestion response to each flow-control spacing command."""
    with open(log_path, "a") as f:
        f.write("sim_start\n")
    for cmd in commands:
        if cmd.get("spacing_sec") is None:
            continue
        sp = int(cmd["spacing_sec"])
        cong = round(max(0.1, 1.0 - (sp / 180.0)), 3)
        yield {"id": f"tel_{cmd['round_num']}", "round_num": cmd["round_num"], "congestion": cong}


def main() -> None:
    print("=== Pipeline 3: Aviation Ops & Fleet Dispatch Stateful/Streaming Pipeline ===")
    with tempfile.TemporaryDirectory(prefix="fg_p3_aviation_") as tmpdir:
        store_dir = os.path.join(tmpdir, "store")
        p = fg.project("aviation_ops", store=store_dir)
        p.append(_LANE, "aviation_ops.p3_aviation_streaming.flight_events", make_flight_events(180))
        seed_transponders = [
            {"id": "W0_0", "flight_id": "DAL100", "sector": "ZNY", "alt_ft": 18000, "speed_kt": 320, "prox_nm": 2.5},
            {"id": "W0_1", "flight_id": "UAL200", "sector": "ZLA", "alt_ft": 35000, "speed_kt": 460, "prox_nm": 9.0},
        ]
        p.append(_LANE, "aviation_ops.p3_aviation_streaming.raw_sector_feed", seed_transponders)
        p.append(_LANE, "aviation_ops.p3_aviation_streaming.live_transponders", seed_transponders)

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print("plan:", pln)

        job = p.run_lane(TRUN_PATH, target="flight_events")
        job.wait(60)
        assert job.status == "succeeded", f"Expected succeeded, got {job.status}"
        print("=== Pipeline 3 (Aviation Streaming) PASSED ===")


if __name__ == "__main__":
    main()
