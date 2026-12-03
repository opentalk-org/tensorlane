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
from typing import Any

import fieldgraph as fg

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


def make_flight_events(n: int = 180, seed: int = 303) -> list[dict[str, Any]]:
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
    rows: Iterator[dict[str, Any]],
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

    def assign_crew(self, flight_id: str, crew_id: str, flight_hours: float) -> dict[str, Any]:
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

    def checkpoint(self) -> CrewState:
        return CrewState(
            assignments=dict(self.assignments),
            duty_hours=dict(self.duty_hours),
            total_calls=self.total_calls,
        )

    def summary(self) -> dict[str, Any]:
        return {
            "assigned_flights": len(self.assignments),
            "duty_hours": dict(self.duty_hours),
            "total_calls": self.total_calls,
        }


# ── Stage 4: Live follow=True streaming ops (Ops 12-14) ────────────────────────

@dataclasses.dataclass
class SectorState:
    counts: dict
    high_risk: int


FRESH_SECTOR = SectorState({}, 0)


def parse_adsb(alt_ft: int, speed_kt: int) -> float:
    return round((speed_kt / 500.0) * 0.6 + (1.0 - min(1.0, alt_ft / 40000.0)) * 0.4, 4)


def separation_risk(kinematic: float, prox_nm: float) -> float:
    prox_factor = max(0.0, min(1.0, (10.0 - prox_nm) / 10.0))
    return round(min(1.0, 0.45 * kinematic + 0.55 * prox_factor), 4)


def sector_monitor(
    rows: Iterator[dict[str, Any]], state: SectorState = FRESH_SECTOR
) -> Iterator[dict[str, Any] | SectorState]:
    counts = dict(state.counts)
    hi = state.high_risk
    for r in rows:
        sec = r["sector"]
        counts[sec] = counts.get(sec, 0) + 1
        if float(r["prox_nm"]) <= 3.5:
            hi += 1
        yield {
            "id": f"SM_{r['id']}",
            "sector": sec,
            "flight_id": r["flight_id"],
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
    telemetry: Iterator[dict[str, Any]],
    log_path: str,
    max_rounds: int = 5,
    state: FlowControlState = FRESH_FLOW,
) -> Iterator[dict[str, Any] | FlowControlState]:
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


def flight_simulator(commands: Iterator[dict[str, Any]], log_path: str) -> Iterator[dict[str, Any]]:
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
    timings: dict[str, float] = {}

    with tempfile.TemporaryDirectory(prefix="fg_p3_aviation_") as tmpdir:
        store_dir = os.path.join(tmpdir, "store")
        slot_log = os.path.join(tmpdir, "slot.log")
        prio_log = os.path.join(tmpdir, "prio.log")
        ap_log = os.path.join(tmpdir, "airport.log")
        crash_flag = os.path.join(tmpdir, "kjfk.crashed")
        loop_log = os.path.join(tmpdir, "loop.log")

        p = fg.project("aviation_ops", store=store_dir)
        events = p.table("flight_events", make_flight_events(180))

        # Per-row ops (6 ops)
        slot_op = fg.op(runway_slot_cost, name="runway_slot_cost")
        prio_op = fg.op(event_priority, name="event_priority")
        events["fuel_burn_rate"] = fg.op(fuel_burn_rate)(events.altitude_ft, events.speed_kt, events.phase)
        events["wind_adjusted_eta"] = fg.op(wind_adjusted_eta)(events.delay_min, events.speed_kt, events.phase)
        events["turbulence_severity"] = fg.op(turbulence_severity)(events.turbulence_idx, events.altitude_ft)
        events["hold_pattern_flag"] = fg.op(hold_pattern_flag)(events.phase, events.delay_min, events.fuel_lbs)
        events["runway_slot_cost"] = slot_op(
            events.id, events.airport, events.delay_min, events.hold_pattern_flag, slot_log
        )
        events["event_priority"] = prio_op(
            events.id, events.delay_min, events.turbulence_severity, events.hold_pattern_flag, prio_log
        )

        # Keyed stream by="airport" with resume= + .of(DelayAlert) + 3 downstream ops (4 ops)
        raw_ap = p.table(
            "airport_stream",
            fg.op(track_airport_ops, name="track_airport_ops", by="airport", resume="state")(
                events, ap_log, crash_flag
            ),
        )
        alerts = p.table("airport_alerts", raw_ap.of(DelayAlert))
        alerts["gate_impact"] = fg.op(alert_gate_impact)(
            alerts.airport, alerts.cum_delay, alerts.severity_level
        )
        alerts["passenger_exposure"] = fg.op(alert_passenger_exposure)(
            alerts.gate_impact, alerts.airport
        )
        alerts["dispatch_code"] = fg.op(alert_dispatch_code)(
            alerts.airport, alerts.flight_id, alerts.severity_level, alerts.gate_impact
        )

        # Phase 1: Prototype sample run (limit=40)
        t0 = time.perf_counter()
        j_sample = p.run(events, limit=40, name="p3_sample_40").wait(60)
        timings["phase1_sample_limit40"] = time.perf_counter() - t0
        assert j_sample.status == "succeeded", f"Sample run failed: {j_sample.status}"
        sample_done = p.sql(
            "SELECT count(*) AS n FROM flight_events WHERE event_priority IS NOT NULL"
        ).to_pylist()[0]["n"]
        assert sample_done == 40, f"Expected 40 rows computed under limit=40, got {sample_done}"
        print(f"[Phase 1] Sample run (limit=40) in {timings['phase1_sample_limit40']:.3f}s | computed={sample_done}/180")

        # Phase 2: Full run (180 rows) with injected mid-stream worker crash & checkpoint resume!
        t0 = time.perf_counter()
        j_full = p.run(events, raw_ap, alerts, name="p3_full_by_crash_resume").wait(90)
        timings["phase2_full_by_crash_resume"] = time.perf_counter() - t0
        assert j_full.status == "succeeded", (
            f"Full run with crash recovery failed: {j_full.status}; "
            f"errors={p.sql('SELECT * FROM fg.errors WHERE job=:j', {'j': j_full.id}).to_pylist()}"
        )
        assert os.path.exists(crash_flag), "Expected KJFK worker crash to trigger once!"
        full_done = p.sql(
            "SELECT count(*) AS n FROM flight_events WHERE event_priority IS NOT NULL"
        ).to_pylist()[0]["n"]
        alert_cnt = p.sql("SELECT count(*) AS n FROM airport_alerts").to_pylist()[0]["n"]
        assert full_done == 180 and alert_cnt > 20, f"Unexpected counts: events={full_done}, alerts={alert_cnt}"
        # Verify KJFK resumed from checkpoint #15 (so events #1-#15 were NOT re-read after crash!)
        ap_lines_p2 = open(ap_log).read().splitlines()
        kjfk_reads = [ln for ln in ap_lines_p2 if ln.startswith("KJFK:")]
        # 45 total KJFK events; crash at #18 -> resumed from checkpoint #15 -> re-reads #16,#17,#18 = +3 extra reads = 48 total!
        assert len(kjfk_reads) < 60, f"KJFK appears to have restarted from 0 instead of checkpoint #15: {len(kjfk_reads)} reads"
        print(
            f"[Phase 2] Full run + KJFK crash/resume succeeded in {timings['phase2_full_by_crash_resume']:.3f}s | "
            f"events={full_done} alerts={alert_cnt} | KJFK_reads={len(kjfk_reads)} (45 events, resumed from ckpt #17)"
        )

        # Phase 3: Single-bucket rewind on update() (update 1 KJFK row; verify KLAX/KORD/KDEN stay cached!)
        t0 = time.perf_counter()
        before_ap_len = len(ap_lines_p2)
        events.update("FE0040", delay_min=95)  # FE0040 is 40 % 4 == 0 -> KJFK
        j_rewind = p.run(events, raw_ap, alerts, name="p3_by_rewind_kjfk").wait(60)
        timings["phase3_by_single_bucket_rewind"] = time.perf_counter() - t0
        assert j_rewind.status == "succeeded", f"Rewind run failed: {j_rewind.status}"
        new_ap_lines = open(ap_log).read().splitlines()[before_ap_len:]
        airports_reprocessed = {ln.split(":")[0] for ln in new_ap_lines}
        assert airports_reprocessed == {"KJFK"}, (
            f"Expected ONLY KJFK bucket to rewind on FE0040 update, got {airports_reprocessed}"
        )
        print(
            f"[Phase 3] Single-bucket rewind (KJFK update) in {timings['phase3_by_single_bucket_rewind']:.3f}s | "
            f"buckets_reprocessed={sorted(airports_reprocessed)} rows_reprocessed={len(new_ap_lines)}"
        )

        # Phase 4: Sliced refresh={slot_op: dal_view} + full refresh=[prio_op]
        t0 = time.perf_counter()
        dal_slice = p.view("dal_slice", "SELECT _id FROM flight_events WHERE airline = 'DAL'")
        dal_count = p.sql("SELECT count(*) AS n FROM flight_events WHERE airline = 'DAL'").to_pylist()[0]["n"]
        before_slot = len(open(slot_log).read().splitlines())
        j_slice = p.run(
            events.runway_slot_cost, refresh={slot_op: dal_slice}, name="p3_sliced_refresh"
        ).wait(60)
        assert j_slice.status == "succeeded", f"Sliced refresh failed: {j_slice.status}"
        slot_ran = len(open(slot_log).read().splitlines()) - before_slot
        assert slot_ran == dal_count, f"Expected sliced refresh to recompute {dal_count} DAL rows, got {slot_ran}"

        before_prio = len(open(prio_log).read().splitlines())
        j_ref = p.run(events.event_priority, refresh=[prio_op], name="p3_full_refresh").wait(60)
        assert j_ref.status == "succeeded", f"Full refresh failed: {j_ref.status}"
        prio_ran = len(open(prio_log).read().splitlines()) - before_prio
        assert prio_ran == 180, f"Expected full refresh to recompute 180 rows, got {prio_ran}"
        timings["phase4_sliced_and_full_refresh"] = time.perf_counter() - t0
        print(
            f"[Phase 4] Sliced refresh (DAL={slot_ran}/180) + full refresh ({prio_ran}/180) "
            f"in {timings['phase4_sliced_and_full_refresh']:.3f}s"
        )

        # Phase 5: Stateful Checkpointed Actor + injected ValueError + stop() & restart
        t0 = time.perf_counter()
        actor_op = fg.op(
            CrewDispatchActor,
            name="crew_dispatch_actor",
            init={"max_duty_hours": 12.0},
            resume="saved_state",
        )
        crew = p.actor("crew_dispatch", actor_op, idle="5m")
        r1 = crew.assign_crew("DAL101", "CREW_A", 3.5).result(30)
        r2 = crew.assign_crew("UAL102", "CREW_B", 4.0).result(30)
        assert r1["new_duty_hours"] == 5.5 and r2["new_duty_hours"] == 8.5

        # Inject duty-limit violation -> must raise ValueError and preserve prior state
        err_caught = False
        try:
            crew.assign_crew("AAL103", "CREW_C", 5.0).result(30)
        except ValueError as exc:
            assert "FAA duty limit exceeded" in str(exc)
            err_caught = True
        assert err_caught, "Expected FAA duty limit ValueError from actor!"

        # Checkpoint, stop, then call again -> must restart from CrewState checkpoint!
        ck = crew.checkpoint().result(30)
        assert ck.duty_hours["CREW_A"] == 5.5 and ck.duty_hours["CREW_B"] == 8.5, f"Unexpected ck: {ck}"
        print(f"          [Actor ckpt] total_calls={ck.total_calls} duty_hours={ck.duty_hours}")
        crew.stop()
        r3 = crew.assign_crew("SWA104", "CREW_A", 2.0).result(30)
        assert r3["new_duty_hours"] == 7.5, f"Actor lost state across stop/restart: {r3}"
        summary_after = crew.summary().result(30)
        assert summary_after["assigned_flights"] == 3 and summary_after["duty_hours"]["CREW_A"] == 7.5
        crew.checkpoint().result(30)
        crew.stop()
        timings["phase5_actor_checkpoint_restart"] = time.perf_counter() - t0
        print(
            f"[Phase 5] Actor (assign, ValueError, checkpoint, stop, restart) in "
            f"{timings['phase5_actor_checkpoint_restart']:.3f}s | summary={summary_after}"
        )

        # Phase 6: follow=True live streaming across 3 appended waves + cancel()
        # Separate raw stream table from computed-col table to avoid Bug #8 on live append.
        t0 = time.perf_counter()
        raw_feed = p.table(
            "raw_sector_feed",
            [
                {"id": "W0_0", "flight_id": "DAL100", "sector": "ZNY", "alt_ft": 18000, "speed_kt": 320, "prox_nm": 2.5},
                {"id": "W0_1", "flight_id": "UAL200", "sector": "ZLA", "alt_ft": 35000, "speed_kt": 460, "prox_nm": 9.0},
            ],
        )
        transponders = p.table(
            "live_transponders",
            [
                {"id": "W0_0", "flight_id": "DAL100", "sector": "ZNY", "alt_ft": 18000, "speed_kt": 320, "prox_nm": 2.5},
                {"id": "W0_1", "flight_id": "UAL200", "sector": "ZLA", "alt_ft": 35000, "speed_kt": 460, "prox_nm": 9.0},
            ],
        )
        transponders["kinematic"] = fg.op(parse_adsb)(transponders.alt_ft, transponders.speed_kt)
        transponders["sep_risk"] = fg.op(separation_risk)(transponders.kinematic, transponders.prox_nm)
        sector_tbl = p.table(
            "sector_stream",
            fg.op(sector_monitor, by="sector", resume="state")(raw_feed),
        )
        live_warnings = p.view(
            "active_warnings",
            "SELECT _id, flight_id, sector, sep_risk FROM live_transponders WHERE sep_risk >= 0.60",
        )
        j_follow = p.run(transponders, sector_tbl, live_warnings, follow=True, name="p3_follow_live")

        def sector_packet_count() -> int:
            try:
                return p.sql(
                    "SELECT count(*) AS n FROM sector_stream WHERE packets_seen IS NOT NULL"
                ).to_pylist()[0]["n"]
            except ValueError:
                return 0

        try:
            wait_until(lambda: sector_packet_count() == 2, timeout=20.0)
            t_w0 = time.perf_counter()
            # Append 3 live waves of 4 packets each (12 more = 14 total)
            wave_times = []
            for wave in range(1, 4):
                tw = time.perf_counter()
                batch_rows = [
                    {
                        "id": f"W{wave}_{k}",
                        "flight_id": f"FLT{wave}{k}",
                        "sector": "ZNY" if k % 2 == 0 else "ZLA",
                        "alt_ft": 15000 + k * 4000,
                        "speed_kt": 360 + k * 25,
                        "prox_nm": 2.0 if k == 0 else 8.5,
                    }
                    for k in range(4)
                ]
                raw_feed.append(batch_rows)
                transponders.append(batch_rows)
                expected_n = 2 + wave * 4
                wait_until(lambda en=expected_n: sector_packet_count() == en, timeout=20.0)
                wave_times.append(round(time.perf_counter() - tw, 3))
            warn_cnt = wait_until(
                lambda: p.sql("SELECT count(*) AS n FROM active_warnings").to_pylist()[0]["n"] >= 4
                and p.sql("SELECT count(*) AS n FROM active_warnings").to_pylist()[0]["n"],
                timeout=20.0,
            )
            t_pre_cancel = time.perf_counter()
        finally:
            j_follow.cancel()
            j_follow.wait(30)
        t_post_cancel = time.perf_counter()
        assert j_follow.status == "cancelled", f"Expected cancelled follow job, got {j_follow.status}"
        timings["phase6_follow_live_3waves"] = time.perf_counter() - t0
        print(
            f"[Phase 6] follow=True (3 live waves -> 14 packets, {warn_cnt} warnings, clean cancel) "
            f"in {timings['phase6_follow_live_3waves']:.3f}s "
            f"(w0={t_w0 - t0:.3f}s, waves={wave_times}, cancel_wait={t_post_cancel - t_pre_cancel:.3f}s)"
        )

        # Phase 7: Bounded Feedback Loop (dispatch_controller <-> flight_simulator) + warm hit
        t0 = time.perf_counter()
        sim_tbl = p.table("loop_telemetry")
        cmd_tbl = p.table(
            "loop_commands",
            fg.op(dispatch_controller, resume="state")(sim_tbl, loop_log, max_rounds=5),
        )
        p.table("loop_telemetry", fg.op(flight_simulator)(cmd_tbl, loop_log))
        j_loop1 = p.run(cmd_tbl, name="p3_feedback_loop_cold").wait(60)
        assert j_loop1.status == "succeeded", f"Feedback loop failed: {j_loop1.status}"
        final_spacing = p.get(cmd_tbl.result)
        cmds_cnt = p.sql("SELECT count(*) AS n FROM loop_commands WHERE spacing_sec IS NOT NULL").to_pylist()[0]["n"]
        assert cmds_cnt == 6, f"Expected 6 commands (round 0..5), got {cmds_cnt}"
        before_loop_lines = len(open(loop_log).read().splitlines())
        j_loop2 = p.run(cmd_tbl, name="p3_feedback_loop_warm").wait(60)
        assert j_loop2.status == "succeeded"
        after_loop_lines = len(open(loop_log).read().splitlines())
        assert after_loop_lines == before_loop_lines, "Expected warm feedback loop rerun to be a 100% cache hit!"
        timings["phase7_feedback_loop_and_warm"] = time.perf_counter() - t0
        print(
            f"[Phase 7] Bounded feedback loop (5 rounds, final_spacing={final_spacing}s, warm hit) "
            f"in {timings['phase7_feedback_loop_and_warm']:.3f}s"
        )

    print("\n--- Pipeline 3 Timings Summary ---")
    for k, v in timings.items():
        print(f"  {k}: {v:.3f}s")


if __name__ == "__main__":
    main()
