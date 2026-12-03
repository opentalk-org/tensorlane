"""Pipeline 3 (Complex, 16 ops + Actor + @fg.graph + follow=True):
Global Maritime Vessel Routing, Customs Clearance & Port Berth Dispatch.

Exercises:
- 240 vessels + 960 shipping containers + 120 actor calls + 30 live-followed beacons
- Async high-concurrency I/O ops (concurrency=16 / 24) with simulated network latency & transient retries
- @fg.graph wiring group (voyage_planning_graph) + in-place function overwrite & warm rerun
- Dynamic cost-based batching (Batch(max_items=64, max_cost=120.0, cost="weight_tons")) with
  REAL MemoryError OOM split/retry (asserting OOM splitting + 100% row recovery!)
- Poison-row batch isolation (Batch(max_items=48) with 3 poison rows -> 957 healthy siblings succeed)
- Stream generator with by="vessel_id", stream reduce -> Value, Value consumer
- Stateful Actor (PortSlotAllocator) with resume= checkpointing, 120 pipelined Futures,
  exception reconstruction, stop() + restart from checkpoint, and SQL query of actor log
- Live follow=True streaming job with background thread append/update waves, deadline polling,
  and clean cancel() + wait()
- Iterative edits on vessels (append 15, update 5) + incremental rerun + ad-hoc cross-table SQL
"""

import asyncio
import dataclasses
import os
import random
import tempfile
import threading
import time
from collections.abc import Iterator
from pathlib import Path

import fieldgraph as fg

PORTS = ["ROTTERDAM", "SINGAPORE", "SHANGHAI", "BUSAN", "ANTWERP", "HAMBURG", "LOS_ANGELES", "SAVANNAH"]
LANES = ["ASIA_EUR", "TRANS_PAC", "TRANS_ATL", "INTRA_ASIA"]


def make_vessel_row(idx: int, salt: int = 0) -> dict:
    rng = random.Random(300000 + idx * 53 + salt * 4099)
    return {
        "id": f"VSL-{idx:04d}",
        "imo": f"IMO{9000000 + idx}",
        "lane": LANES[idx % len(LANES)],
        "dest_port": PORTS[idx % len(PORTS)],
        "teu_capacity": rng.choice([4000, 8000, 12000, 18000]),
        "distance_nm": round(rng.uniform(450.0, 9200.0), 1),
        "cruise_knots": round(rng.uniform(14.0, 22.5), 2),
        "flag_state": rng.choice(["PA", "LR", "MH", "SG", "HK", "NO", "DK"]),
    }


# ── Stage A: Async High-Concurrency Enrichment (Ops 1-3) + @fg.graph (Ops 4-6) ──

async def fetch_ais_position(id: str, distance_nm: float, cruise_knots: float) -> dict:
    """Op 1 (async, concurrency=16): Simulated AIS satellite transponder lookup (~12ms I/O)."""
    await asyncio.sleep(0.012)
    h = sum(ord(c) for c in id)
    progress = round(0.15 + ((h % 70) / 100.0), 3)
    remaining_nm = round(distance_nm * (1.0 - progress), 1)
    actual_knots = round(cruise_knots * (0.90 + (h % 15) / 100.0), 2)
    return {
        "progress_frac": progress,
        "remaining_nm": remaining_nm,
        "actual_knots": actual_knots,
        "lat": round(-35.0 + (h % 90), 3),
        "lon": round(-140.0 + ((h * 7) % 280), 3),
    }


async def fetch_port_weather(dest_port: str, lane: str) -> dict:
    """Op 2 (async, concurrency=16): Simulated marine weather / wave-height API (~10ms I/O)."""
    await asyncio.sleep(0.010)
    seed = sum(ord(c) for c in dest_port) + len(lane) * 13
    wave_m = round(0.8 + (seed % 45) / 10.0, 2)
    wind_kt = round(8.0 + (seed % 32), 1)
    congestion_h = round((seed % 18) * 1.5, 1)
    return {
        "wave_m": wave_m,
        "wind_kt": wind_kt,
        "port_congestion_h": congestion_h,
        "storm_advisory": wave_m >= 4.0,
    }


def make_sanctions_op(flaky_dir: str):
    async def check_sanctions_api(id: str, imo: str, flag_state: str) -> dict:
        """Op 3 (async, concurrency=16, retries=3): Simulated compliance API with transient 1st-attempt failures."""
        await asyncio.sleep(0.008)
        idx = int(id.split("-")[1])
        # First-attempt transient 503 for 15 vessels -> verifies async retry recovery
        if idx < 150 and idx % 10 == 3:
            marker = Path(flaky_dir) / f"sanc_{id}.seen"
            if not marker.exists():
                marker.write_text("1")
                raise RuntimeError(f"HTTP 503 transient compliance API timeout for {imo}")
        cleared = flag_state not in ("XX",)
        risk_pts = 15 if flag_state in ("PA", "LR") else 5
        return {"cleared": cleared, "risk_pts": risk_pts, "screening_ref": f"SCR-{imo}"}

    return fg.op(check_sanctions_api, name="check_sanctions_api", concurrency=16, retries=3)


def estimate_fuel_burn(teu_capacity: int, ais: dict, weather: dict) -> dict:
    """Op 4 (in @fg.graph): Estimate remaining bunker fuel burn in metric tons."""
    hours_left = ais["remaining_nm"] / max(ais["actual_knots"], 1.0)
    weather_mult = 1.0 + 0.06 * weather["wave_m"]
    tons_per_day = (teu_capacity / 1000.0) * 6.8 * weather_mult
    fuel_mt = round((hours_left / 24.0) * tons_per_day, 2)
    return {"hours_at_sea": round(hours_left, 2), "fuel_mt": fuel_mt, "co2_mt": round(fuel_mt * 3.114, 2)}


def compute_eta_window_v1(fuel: dict, weather: dict) -> dict:
    """Op 5 v1 (in @fg.graph): Compute ETA hours including port congestion."""
    total_h = round(fuel["hours_at_sea"] + weather["port_congestion_h"], 2)
    delay_h = round(weather["port_congestion_h"] + (8.0 if weather["storm_advisory"] else 0.0), 2)
    return {"eta_hours": total_h, "delay_hours": delay_h, "model_ver": 1}


def compute_eta_window_v2(fuel: dict, weather: dict) -> dict:
    """Op 5 v2 (overwritten in Phase 3): Adds wind drag penalty to ETA model."""
    wind_penalty = round(max(0.0, (weather["wind_kt"] - 20.0) * 0.25), 2)
    total_h = round(fuel["hours_at_sea"] + weather["port_congestion_h"] + wind_penalty, 2)
    delay_h = round(weather["port_congestion_h"] + wind_penalty + (8.0 if weather["storm_advisory"] else 0.0), 2)
    return {"eta_hours": total_h, "delay_hours": delay_h, "model_ver": 2}


def score_voyage_risk(eta: dict, sanctions: dict, weather: dict) -> float:
    """Op 6 (in @fg.graph): Composite voyage operational risk score [0, 100]."""
    score = sanctions["risk_pts"] + min(45.0, eta["delay_hours"] * 1.4) + (20.0 if weather["storm_advisory"] else 0.0)
    return round(min(score, 100.0), 2)


# ── Stage B: 1->N Manifest Expansion + OOM-Splitting Batch + Poison Isolation ───

def expand_manifests(id: str, dest_port: str, teu_capacity: int) -> Iterator[dict]:
    """Op 7 (1->N): Expand each vessel into 4 shipping containers (~960 total)."""
    idx = int(id.split("-")[1])
    rng = random.Random(500000 + idx * 31)
    commodities = ["electronics", "machinery", "pharma_cold", "textiles", "chemicals", "auto_parts"]
    for c in range(4):
        weight = round(rng.uniform(4.5, 26.5), 2)
        value_usd = round(rng.uniform(18000.0, 420000.0), 2)
        comm = commodities[(idx + c) % len(commodities)]
        yield {
            "id": f"{id}_CNT_{c:02d}",
            "vessel_id": id,
            "dest_port": dest_port,
            "commodity": comm,
            "weight_tons": weight,
            "declared_value_usd": value_usd,
            "hazmat_code": "IMDG-3" if comm == "chemicals" else "NONE",
            "reefer": comm == "pharma_cold",
        }


def stowage_cost(id: str, weight_tons: float, reefer: bool) -> float:
    return float(weight_tons)


def make_oom_stowage_op(oom_log_path: str):
    def optimize_container_stowage(
        id: list[str], weight_tons: list[float], reefer: list[bool]
    ) -> list[dict]:
        """Op 8 (cost-batched 1->1): Deliberately raises MemoryError when batch > 10 items or > 75 tons.

        Exercises Fieldgraph's OOM batch split/retry loop down to safe sub-batches while retaining
        all successful siblings without duplicate work!
        """
        n = len(id)
        tot_w = sum(weight_tons)
        with open(oom_log_path, "a") as f:
            f.write(f"batch:{n}:{tot_w:.1f}\n")
        # Trigger real MemoryError on oversized batches (>10 rows or >75 tons) when n > 1
        if n > 1 and (n > 10 or tot_w > 75.0):
            raise MemoryError(f"simulated solver OOM for batch of {n} containers ({tot_w:.1f}t)")
        out = []
        for cid, w, rf in zip(id, weight_tons, reefer):
            tier = "DECK_REEFER" if rf else ("HOLD_BOTTOM" if w >= 18.0 else "HOLD_MID")
            stability_cost = round(w * (1.35 if rf else 1.0), 3)
            out.append({"stow_tier": tier, "stability_cost": stability_cost, "batch_fit": n})
        return out

    return fg.op(
        optimize_container_stowage,
        name="optimize_container_stowage",
        batch=fg.Batch(max_items=64, max_cost=120.0, cost=stowage_cost, max_wait_ms=15),
        retries=3,
    )


def classify_hazmat_batch(id: list[str], commodity: list[str], hazmat_code: list[str]) -> list[str]:
    """Op 9 (batched 1->1): 3 poisoned containers raise ValueError even at batch size 1; siblings survive."""
    poison = {"VSL-0012_CNT_01", "VSL-0087_CNT_02", "VSL-0195_CNT_03"}
    for cid in id:
        if cid in poison:
            raise ValueError(f"corrupt IMDG hazmat declaration for {cid}")
    out = []
    for comm, code in zip(commodity, hazmat_code):
        if code != "NONE":
            out.append("HAZMAT_CLASS_3")
        elif comm == "pharma_cold":
            out.append("TEMP_CONTROLLED")
        else:
            out.append("GENERAL_CARGO")
    return out


async def compute_customs_duty(commodity: str, declared_value_usd: float, dest_port: str) -> float:
    """Op 10 (async, concurrency=24): Simulated async customs tariff lookup (~3ms)."""
    await asyncio.sleep(0.003)
    rates = {
        "electronics": 0.045,
        "machinery": 0.032,
        "pharma_cold": 0.015,
        "textiles": 0.085,
        "chemicals": 0.055,
        "auto_parts": 0.040,
    }
    port_surcharge = 0.005 if dest_port in ("LOS_ANGELES", "SAVANNAH") else 0.0
    return round(declared_value_usd * (rates.get(commodity, 0.05) + port_surcharge), 2)


def aggregate_vessel_cargo(rows: Iterator[dict]) -> Iterator[dict]:
    """Op 11 (stream by='vessel_id'): Aggregate container totals per vessel (multiple keys per hash bucket)."""
    acc: dict[str, dict] = {}
    for r in rows:
        vid = r["vessel_id"]
        st = acc.get(vid)
        if st is None:
            st = {"dest_port": r["dest_port"], "n": 0, "w": 0.0, "duty": 0.0, "haz": 0}
            acc[vid] = st
        st["n"] += 1
        st["w"] += r["weight_tons"]
        if r["duty_usd"] is not None:
            st["duty"] += r["duty_usd"]
        if r["hazmat_class"] == "HAZMAT_CLASS_3":
            st["haz"] += 1
    for vid in sorted(acc):
        st = acc[vid]
        yield {
            "id": f"CARGO_{vid}",
            "vessel_id": vid,
            "dest_port": st["dest_port"],
            "container_count": st["n"],
            "total_weight_tons": round(st["w"], 2),
            "total_duty_usd": round(st["duty"], 2),
            "hazmat_count": st["haz"],
        }


def fleet_kpi_summary(rows: Iterator[dict]) -> dict:
    """Op 12 (stream reduce -> Value): Fleet-wide cargo & customs KPI summary over containers."""
    vessels_seen = set()
    tot_containers = 0
    tot_weight = 0.0
    tot_duty = 0.0
    for r in rows:
        vessels_seen.add(r["vessel_id"])
        tot_containers += 1
        tot_weight += r["weight_tons"]
        if r["duty_usd"] is not None:
            tot_duty += r["duty_usd"]
    n_vessels = len(vessels_seen)
    return {
        "vessels": n_vessels,
        "containers": tot_containers,
        "total_weight_tons": round(tot_weight, 2),
        "avg_vessel_weight_tons": round(tot_weight / max(n_vessels, 1), 2),
        "total_duty_usd": round(tot_duty, 2),
    }


def plan_berth_priority(
    vessel_id: str, dest_port: str, total_weight_tons: float, hazmat_count: int, fleet_kpi: dict
) -> Iterator[dict]:
    """Op 13 (1->N consuming Value): Compute crane allocation & berth priority relative to fleet mean."""
    ratio = total_weight_tons / max(fleet_kpi["avg_vessel_weight_tons"], 1.0)
    cranes = 4 if ratio >= 1.15 else (3 if ratio >= 0.85 else 2)
    priority = "EXPRESS" if (hazmat_count > 0 or ratio >= 1.2) else "STANDARD"
    yield {
        "id": f"BERTH_{vessel_id}",
        "vessel_id": vessel_id,
        "dest_port": dest_port,
        "cranes_needed": cranes,
        "priority": priority,
        "weight_vs_fleet": round(ratio, 3),
    }


# ── Stage C: Stateful Actor with resume= Checkpointing (Op 14) ──────────────────

@dataclasses.dataclass
class PortState:
    slots_allocated: int
    active_by_port: dict
    total_cranes_assigned: int


class PortSlotAllocator:
    """Op 14 (Stateful Actor with resume=): Manages port crane slot allocations & checkpoints."""

    def __init__(self, max_cranes_per_port: int = 40, state: PortState | None = None):
        self.max_cranes = max_cranes_per_port
        if state is not None:
            self.slots_allocated = state.slots_allocated
            self.active_by_port = dict(state.active_by_port)
            self.total_cranes_assigned = state.total_cranes_assigned
        else:
            self.slots_allocated = 0
            self.active_by_port = {}
            self.total_cranes_assigned = 0

    def allocate(self, vessel_id: str, port: str, cranes: int) -> dict:
        if port not in PORTS:
            raise ValueError(f"unknown terminal port: {port}")
        used = self.active_by_port.get(port, 0)
        assigned = min(cranes, max(1, self.max_cranes - (used % self.max_cranes)))
        self.active_by_port[port] = used + assigned
        self.slots_allocated += 1
        self.total_cranes_assigned += assigned
        return {
            "slot_id": f"SLOT-{self.slots_allocated:04d}",
            "vessel_id": vessel_id,
            "port": port,
            "cranes": assigned,
        }

    def stats(self) -> dict:
        return {
            "slots_allocated": self.slots_allocated,
            "total_cranes_assigned": self.total_cranes_assigned,
            "ports_active": len(self.active_by_port),
        }

    def checkpoint(self) -> PortState:
        return PortState(
            slots_allocated=self.slots_allocated,
            active_by_port=dict(self.active_by_port),
            total_cranes_assigned=self.total_cranes_assigned,
        )


# ── Stage D: follow=True Live Beacon Streaming Ops (Ops 15-16) ──────────────────

def enrich_live_beacon(vessel_id: str, speed_kt: float, heading_deg: float, corridor_deg: float) -> dict:
    """Op 15 (1->1 under follow=True): Compute heading deviation & speed status on live AIS beacons."""
    diff = abs((heading_deg - corridor_deg + 180.0) % 360.0 - 180.0)
    return {
        "heading_error_deg": round(diff, 2),
        "underway": speed_kt >= 3.0,
        "speed_bucket": "FAST" if speed_kt >= 18.0 else ("CRUISE" if speed_kt >= 10.0 else "SLOW"),
    }


def detect_route_deviation(vessel_id: str, enriched: dict) -> str:
    """Op 16 (1->1 under follow=True): Flag corridor deviations in real time."""
    if not enriched["underway"]:
        return "DRIFTING_ALERT"
    if enriched["heading_error_deg"] > 22.0:
        return "OFF_CORRIDOR_ALERT"
    return "ON_TRACK"


def wait_until(pred, deadline_s: float = 30.0, interval_s: float = 0.05) -> bool:
    end = time.monotonic() + deadline_s
    while time.monotonic() < end:
        if pred():
            return True
        time.sleep(interval_s)
    return False


def summarize_calls(p: fg.Project, job_id: str) -> list[dict]:
    return p.sql(
        """
        SELECT op,
               count(*) AS calls,
               sum(rows_in) AS rows_in,
               sum(rows_out) AS rows_out,
               sum(rows_cached) AS rows_cached,
               round(sum(coalesce(worker_s, 0.0)), 4) AS worker_s
        FROM fg.calls
        WHERE job = :jid
        GROUP BY op
        ORDER BY worker_s DESC
        """,
        {"jid": job_id},
    ).to_pylist()


def main() -> None:
    timings: dict[str, float] = {}
    with tempfile.TemporaryDirectory(prefix="fg_p3_maritime_") as tmp:
        store = os.path.join(tmp, "store")
        flaky_dir = os.path.join(tmp, "flaky")
        oom_log = os.path.join(tmp, "oom_batches.log")
        os.makedirs(flaky_dir, exist_ok=True)

        t0 = time.perf_counter()
        p = fg.project("maritime_routing_dispatch", store=store)
        vessels = p.table("vessels", [make_vessel_row(i) for i in range(240)])
        timings["setup_load_240_vessels"] = time.perf_counter() - t0

        # Define Stage A & B ops
        op_ais = fg.op(fetch_ais_position, name="fetch_ais_position", concurrency=16)
        op_wx = fg.op(fetch_port_weather, name="fetch_port_weather", concurrency=16)
        op_sanc = make_sanctions_op(flaky_dir)
        op_fuel = fg.op(estimate_fuel_burn, name="estimate_fuel_burn")
        op_eta_v1 = fg.op(compute_eta_window_v1, name="compute_eta_window")
        op_risk = fg.op(score_voyage_risk, name="score_voyage_risk")

        op_expand = fg.op(expand_manifests, name="expand_manifests", key="id")
        op_stow = make_oom_stowage_op(oom_log)
        op_haz = fg.op(
            classify_hazmat_batch,
            name="classify_hazmat_batch",
            batch=fg.Batch(max_items=48, max_wait_ms=15),
            retries=2,
        )
        op_duty = fg.op(compute_customs_duty, name="compute_customs_duty", concurrency=24)
        op_agg = fg.op(aggregate_vessel_cargo, name="aggregate_vessel_cargo", by="vessel_id", key="id")
        op_fleet = fg.op(fleet_kpi_summary, name="fleet_kpi_summary")
        op_berth = fg.op(plan_berth_priority, name="plan_berth_priority", key="id")

        # Worker pools with modest CPU/memory footprint for 6-core host
        p.worker("io_async", ops=[op_ais, op_wx, op_sanc, op_duty], cpu=0.25, memory="256MB", count=2)
        p.worker("batch_cpu", ops=[op_fuel, op_eta_v1, op_risk, op_stow, op_haz], cpu=0.25, memory="256MB", count=2)
        p.worker("stream_expand", ops=[op_expand, op_agg, op_berth], cpu=0.25, memory="256MB", count=2)
        p.worker("fleet_reduce", ops=[op_fleet], cpu=0.25, memory="256MB", count=1)

        # Wire async enrichment + @fg.graph group
        vessels["ais"] = op_ais(vessels.id, vessels.distance_nm, vessels.cruise_knots)
        vessels["weather"] = op_wx(vessels.dest_port, vessels.lane)
        vessels["sanctions"] = op_sanc(vessels.id, vessels.imo, vessels.flag_state)

        def make_voyage_plan_row(
            id: str, dest_port: str, teu_capacity: int, ais: dict, weather: dict, sanctions: dict
        ) -> Iterator[dict]:
            yield {
                "id": f"PLAN_{id}",
                "vessel_id": id,
                "dest_port": dest_port,
                "teu_capacity": teu_capacity,
                "ais": ais,
                "weather": weather,
                "sanctions": sanctions,
            }

        op_seed_plan = fg.op(make_voyage_plan_row, name="seed_voyage_plan", key="id")
        p.worker("stream_expand", ops=[op_expand, op_agg, op_berth, op_seed_plan], cpu=0.25, memory="256MB", count=2)

        @fg.graph
        def voyage_planning_graph(v_tbl, eta_op):
            vp = p.table(
                "voyage_plans",
                op_seed_plan(
                    v_tbl.id, v_tbl.dest_port, v_tbl.teu_capacity, v_tbl.ais, v_tbl.weather, v_tbl.sanctions
                ),
            )
            vp["fuel"] = op_fuel(vp.teu_capacity, vp.ais, vp.weather)
            vp["eta"] = eta_op(vp.fuel, vp.weather)
            vp["risk"] = op_risk(vp.eta, vp.sanctions, vp.weather)
            return vp

        voyage_plans = voyage_planning_graph(vessels, op_eta_v1)

        # Wire Stage B: manifests -> OOM batch stowage + poison batch hazmat + async duty -> by= -> reduce -> berth
        containers = p.table("containers", op_expand(vessels.id, vessels.dest_port, vessels.teu_capacity))
        containers["stowage"] = op_stow(containers.id, containers.weight_tons, containers.reefer)
        containers["hazmat_class"] = op_haz(containers.id, containers.commodity, containers.hazmat_code)
        containers["duty_usd"] = op_duty(containers.commodity, containers.declared_value_usd, containers.dest_port)

        vessel_cargo = p.table("vessel_cargo", op_agg(containers))
        fleet_kpi = op_fleet(containers)
        berth_plans = p.table(
            "berth_plans",
            op_berth(
                vessel_cargo.vessel_id,
                vessel_cargo.dest_port,
                vessel_cargo.total_weight_tons,
                vessel_cargo.hazmat_count,
                fleet_kpi,
            ),
        )

        # ── Phase 1: Full run (async concurrency + OOM split/retry + poison batch isolation) ──
        t0 = time.perf_counter()
        j1 = p.run(
            vessels,
            voyage_plans,
            containers,
            vessel_cargo,
            fleet_kpi,
            berth_plans,
            name="p3_initial_full_run",
        ).wait(180)
        timings["phase1_full_async_oom_batch_run"] = time.perf_counter() - t0
        assert j1.status == "partial", f"Expected partial (3 poison hazmat containers), got {j1.status}"

        # Verify OOM splitting occurred and ALL 960 containers succeeded on stowage!
        n_stow = p.sql("SELECT count(*) AS n FROM containers WHERE stowage IS NOT NULL").to_pylist()[0]["n"]
        assert n_stow == 960, f"Expected 960/960 stowage cells after OOM split/retry, got {n_stow}"
        oom_lines = Path(oom_log).read_text().splitlines()
        batch_sizes = [int(line.split(":")[1]) for line in oom_lines]
        assert max(batch_sizes) > 10, f"Expected oversized batch triggering OOM split, got sizes={set(batch_sizes)}"
        assert min(batch_sizes) <= 10, f"Expected split sub-batches <= 10, got sizes={set(batch_sizes)}"
        print(f"  [OK] OOM split/retry verified: {len(oom_lines)} batch attempts, sizes {min(batch_sizes)}..{max(batch_sizes)}, 960/960 rows succeeded")

        # Verify poison-row batch isolation: exactly 3 errors in classify_hazmat_batch, 957 healthy siblings succeeded!
        errs1 = p.sql(
            "SELECT _id, op, error_type FROM fg.errors WHERE job = :j ORDER BY _id", {"j": j1.id}
        ).to_pylist()
        assert len(errs1) == 3, f"Expected 3 poison container errors, got {errs1}"
        assert {e["_id"] for e in errs1} == {"VSL-0012_CNT_01", "VSL-0087_CNT_02", "VSL-0195_CNT_03"}, errs1
        n_haz_ok = p.sql("SELECT count(*) AS n FROM containers WHERE hazmat_class IS NOT NULL").to_pylist()[0]["n"]
        assert n_haz_ok == 957, f"Expected 957 healthy siblings on hazmat_class, got {n_haz_ok}"

        # Verify async transient retries succeeded (240/240 sanctions cleared)
        n_sanc = p.sql("SELECT count(*) AS n FROM vessels WHERE sanctions IS NOT NULL").to_pylist()[0]["n"]
        assert n_sanc == 240
        n_vc = p.sql("SELECT count(*) AS n FROM vessel_cargo").to_pylist()[0]["n"]
        print(f"  [DIAG] vessel_cargo count={n_vc}, fleet_kpi={p.get(fleet_kpi)}")
        assert n_vc == 240, f"Expected 240 vessel_cargo rows, got {n_vc}"
        kpi1 = p.get(fleet_kpi)
        assert kpi1["vessels"] == 240 and kpi1["containers"] == 960, kpi1
        c1 = summarize_calls(p, j1.id)

        # ── Phase 2: Warm rerun of voyage_plans (100% clean) -> 0 recompute ────
        t0 = time.perf_counter()
        j2_warm = p.run(vessels, voyage_plans, name="p3_warm_voyage_plans").wait(120)
        timings["phase2_warm_rerun_voyage_plans"] = time.perf_counter() - t0
        assert j2_warm.status == "succeeded"
        c2 = summarize_calls(p, j2_warm.id)
        assert all((r["rows_out"] or 0) == 0 for r in c2), f"Warm rerun recomputed: {c2}"

        # ── Phase 3: Function overwrite inside @fg.graph (compute_eta_window v2) ──
        op_eta_v2 = fg.op(compute_eta_window_v2, name="compute_eta_window")
        p.worker("batch_cpu", ops=[op_fuel, op_eta_v2, op_risk, op_stow, op_haz], cpu=0.25, memory="256MB", count=2)
        voyage_plans["eta"] = op_eta_v2(voyage_plans.fuel, voyage_plans.weather)
        voyage_plans["risk"] = op_risk(voyage_plans.eta, voyage_plans.sanctions, voyage_plans.weather)

        t0 = time.perf_counter()
        j3_ov = p.run(voyage_plans, name="p3_overwrite_eta_v2").wait(120)
        timings["phase3_overwrite_eta_v2"] = time.perf_counter() - t0
        assert j3_ov.status == "succeeded"
        vers = p.sql("SELECT DISTINCT eta['model_ver'] AS mv FROM voyage_plans").to_pylist()
        assert vers == [{"mv": 2}], vers
        c3 = summarize_calls(p, j3_ov.id)
        # fuel should NOT have recomputed!
        fuel_c3 = next((r for r in c3 if r["op"] == "estimate_fuel_burn"), None)
        assert fuel_c3 is None or fuel_c3["rows_out"] == 0, fuel_c3

        # ── Phase 4: Iterative edits on vessels (append 15, update 5) + incremental rerun ──
        t0 = time.perf_counter()
        vessels.append([make_vessel_row(i) for i in range(240, 255)])
        for upd_i in (0, 20, 40, 60, 80):
            u = make_vessel_row(upd_i, salt=77)
            vessels.update(u["id"], distance_nm=u["distance_nm"], cruise_knots=u["cruise_knots"])
        timings["phase4a_edits_append15_upd5"] = time.perf_counter() - t0

        t0 = time.perf_counter()
        j4_inc = p.run(
            vessels, voyage_plans, containers, vessel_cargo, fleet_kpi, berth_plans, name="p3_incremental_edits"
        ).wait(180)
        timings["phase4b_incremental_rerun"] = time.perf_counter() - t0
        # Note: the 3 poison containers still fail -> status partial
        assert j4_inc.status == "partial", f"Expected partial, got {j4_inc.status}"
        assert p.sql("SELECT count(*) AS n FROM vessels").to_pylist()[0]["n"] == 255
        assert p.sql("SELECT count(*) AS n FROM containers").to_pylist()[0]["n"] == 1020
        kpi4 = p.get(fleet_kpi)
        assert kpi4["vessels"] == 255 and kpi4["containers"] == 1020, kpi4
        c4 = summarize_calls(p, j4_inc.id)
        ais_c4 = next(r for r in c4 if r["op"] == "fetch_ais_position")
        assert ais_c4["rows_out"] == 20, f"Expected 20 recomputed AIS rows (15 append + 5 update), got {ais_c4}"

        # ── Phase 5: Stateful Actor with resume= checkpoint, error propagation, stop & restart ──
        t0 = time.perf_counter()
        berth_rows = p.sql(
            "SELECT vessel_id, dest_port, cranes_needed AS cranes FROM berth_plans ORDER BY _pos LIMIT 120"
        ).to_pylist()
        actor_op = fg.op(PortSlotAllocator, name="PortSlotAllocator", init={"max_cranes_per_port": 40}, resume="state")
        p.worker("port_actor", ops=[actor_op], cpu=0.25, memory="256MB", count=1)

        actor = p.actor("port_slots", actor_op, idle="2m")
        # Pipeline 120 allocation Futures!
        futs = [actor.allocate(r["vessel_id"], r["dest_port"], int(r["cranes"])) for r in berth_rows]
        replies = [f.result(30) for f in futs]
        assert len(replies) == 120 and replies[-1]["slot_id"] == "SLOT-0120", replies[-1]

        # Test actor exception propagation (unknown port -> ValueError)
        err_caught = False
        try:
            actor.allocate("VSL-BAD", "ATLANTIS", 2).result(30)
        except ValueError as exc:
            err_caught = "unknown terminal port" in str(exc)
        assert err_caught, "Actor ValueError was not reconstructed on Future.result()!"

        # Checkpoint state, stop cleanly, then restart and verify resumed state!
        ckpt = actor.checkpoint().result(30)
        assert ckpt.slots_allocated == 120
        actor.stop()

        # Re-call after stop() -> actor restarts from PortState checkpoint!
        resumed_stats = actor.stats().result(30)
        assert resumed_stats["slots_allocated"] == 120, f"Actor did not resume from checkpoint: {resumed_stats}"
        extra = actor.allocate("VSL-EXTRA", "SINGAPORE", 3).result(30)
        assert extra["slot_id"] == "SLOT-0121", extra
        actor.checkpoint().result(30)
        actor.stop()
        timings["phase5_actor_120_calls_ckpt_restart"] = time.perf_counter() - t0

        # Query actor log table via SQL!
        actor_log_count = p.sql("SELECT count(*) AS n FROM port_slots").to_pylist()[0]["n"]
        assert actor_log_count >= 123, f"Expected >=123 actor log entries, got {actor_log_count}"

        # ── Phase 6: follow=True Live Streaming with Background Append/Update Waves ──
        beacons = p.table(
            "beacons",
            [
                {"id": f"BCN-{i:03d}", "vessel_id": f"VSL-{i:04d}", "speed_kt": 15.0 + i % 6, "heading_deg": 90.0 + i * 3, "corridor_deg": 90.0}
                for i in range(10)
            ],
        )
        op_bcn = fg.op(enrich_live_beacon, name="enrich_live_beacon")
        op_dev = fg.op(detect_route_deviation, name="detect_route_deviation")
        p.worker("live_follow", ops=[op_bcn, op_dev], cpu=0.25, memory="256MB", count=1)
        beacons["enriched"] = op_bcn(beacons.vessel_id, beacons.speed_kt, beacons.heading_deg, beacons.corridor_deg)
        beacons["alert"] = op_dev(beacons.vessel_id, beacons.enriched)

        t0 = time.perf_counter()
        j_follow = p.run(beacons, follow=True, name="p3_live_beacons_follow")

        # Wait for initial 10 rows to process
        assert wait_until(
            lambda: p.sql("SELECT count(*) AS n FROM beacons WHERE alert IS NOT NULL").to_pylist()[0]["n"] == 10,
            deadline_s=30.0,
        ), "Initial 10 live beacon rows did not finish in time"
        t_init10 = time.perf_counter() - t0

        # Stream 2 additional waves (10 rows each) + 2 updates from a background thread
        wave_errors: list[Exception] = []

        def feed_waves() -> None:
            try:
                for wave in (1, 2):
                    time.sleep(0.15)
                    base = wave * 10
                    beacons.append(
                        [
                            {
                                "id": f"BCN-{base + k:03d}",
                                "vessel_id": f"VSL-{base + k:04d}",
                                "speed_kt": 1.5 if k == 0 else 16.0,
                                "heading_deg": 130.0 if k == 1 else 95.0,
                                "corridor_deg": 90.0,
                            }
                            for k in range(10)
                        ]
                    )
                time.sleep(0.15)
                # Update BCN-000 to trigger OFF_CORRIDOR_ALERT
                beacons.update("BCN-000", heading_deg=145.0)
                beacons.update("BCN-001", speed_kt=1.0)
            except Exception as e:
                wave_errors.append(e)

        t_w0 = time.perf_counter()
        th = threading.Thread(target=feed_waves, daemon=True)
        th.start()
        th.join(timeout=15.0)
        assert not wave_errors, f"Background wave feed failed: {wave_errors}"

        # Wait until all 30 rows + both updates are reflected in beacons.alert
        def all_live_done() -> bool:
            rows = p.sql("SELECT _id, alert FROM beacons WHERE alert IS NOT NULL").to_pylist()
            if len(rows) < 30:
                return False
            by_id = {r["_id"]: r["alert"] for r in rows}
            return by_id.get("BCN-000") == "OFF_CORRIDOR_ALERT" and by_id.get("BCN-001") == "DRIFTING_ALERT"

        assert wait_until(all_live_done, deadline_s=30.0), (
            "Live follow=True updates did not propagate within 30s: "
            + str(p.sql("SELECT _id, alert FROM beacons WHERE _id IN ('BCN-000', 'BCN-001')").to_pylist())
        )
        t_waves = time.perf_counter() - t_w0
        t_c0 = time.perf_counter()
        j_follow.cancel()
        j_follow.wait(30)
        t_cancel = time.perf_counter() - t_c0
        assert j_follow.status == "cancelled", f"Expected cancelled, got {j_follow.status}"
        timings["phase6_follow_live_30rows_2updates"] = time.perf_counter() - t0
        timings["  phase6_sub_init10"] = t_init10
        timings["  phase6_sub_waves_and_updates"] = t_waves
        timings["  phase6_sub_cancel_and_wait"] = t_cancel

        # ── Phase 7: Ad-hoc Cross-Table SQL Join across vessels, voyage_plans, vessel_cargo ──
        t0 = time.perf_counter()
        port_report = p.sql(
            """
            SELECT vp.dest_port,
                   count(*) AS vessels,
                   round(avg(vp.eta['eta_hours']), 1) AS avg_eta_h,
                   round(avg(vp.risk), 1) AS avg_risk,
                   round(sum(vc.total_duty_usd), 2) AS total_duty_usd
            FROM voyage_plans vp
            JOIN vessel_cargo vc ON vp.vessel_id = vc.vessel_id
            GROUP BY vp.dest_port
            ORDER BY total_duty_usd DESC
            """
        ).to_pylist()
        assert len(port_report) == len(PORTS)
        assert sum(r["vessels"] for r in port_report) == 255
        timings["phase7_adhoc_cross_table_sql"] = time.perf_counter() - t0

        print("=== PIPELINE 3 (Maritime Routing, OOM Batching, Actor & Live Follow — 16+ ops) PASSED ===")
        for k, v in timings.items():
            print(f"  {k:38s}: {v:.3f}s")
        print("  Fleet KPI Value:", kpi4)
        print("  Actor log rows:", actor_log_count)
        print("  Top 3 ports by duty:", port_report[:3])
        print("  Top Phase 1 calls by worker_s:")
        for r in c1[:8]:
            print("   ", r)


if __name__ == "__main__":
    main()
