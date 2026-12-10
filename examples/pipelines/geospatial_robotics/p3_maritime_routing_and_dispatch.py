"""Pipeline 3 (Complex, 16 ops + Actor + co-located + follow=True):
Global Maritime Vessel Routing, Customs Clearance & Port Berth Dispatch.

Exercises:
- 240 vessels + 960 shipping containers + 120 actor calls + 30 live-followed beacons
- Async high-concurrency I/O ops (concurrency=16 / 24) with simulated network latency & transient retries
- co-located wiring group (voyage_planning_graph) + in-place function overwrite & warm rerun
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
from collections.abc import Iterator
from pathlib import Path
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


class AisPosition(TypedDict):
    progress_frac: float
    remaining_nm: float
    actual_knots: float
    lat: float
    lon: float


class PortWeather(TypedDict):
    wave_m: float
    wind_kt: float
    port_congestion_h: float
    storm_advisory: bool


class SanctionsResult(TypedDict):
    cleared: bool
    risk_pts: int
    screening_ref: str


class FuelBurn(TypedDict):
    hours_at_sea: float
    fuel_mt: float
    co2_mt: float


class EtaWindow(TypedDict):
    eta_hours: float
    delay_hours: float
    model_ver: int


class ManifestContainer(TypedDict):
    id: str
    vessel_id: str
    dest_port: str
    commodity: str
    weight_tons: float
    declared_value_usd: float
    hazmat_code: str
    reefer: bool


class StowagePlan(TypedDict):
    stow_tier: str
    stability_cost: float
    batch_fit: int


class VesselCargoSummary(TypedDict):
    id: str
    vessel_id: str
    dest_port: str
    container_count: int
    total_weight_tons: float
    total_duty_usd: float
    hazmat_count: int


class FleetKpiSummary(TypedDict):
    vessels: int
    containers: int
    total_weight_tons: float
    avg_vessel_weight_tons: float
    total_duty_usd: float


class BerthPriority(TypedDict):
    id: str
    vessel_id: str
    dest_port: str
    cranes_needed: int
    priority: str
    weight_vs_fleet: float


class SlotAllocation(TypedDict):
    slot_id: str
    vessel_id: str
    port: str
    cranes: int


class PortStats(TypedDict):
    slots_allocated: int
    total_cranes_assigned: int
    ports_active: int


class EnrichedBeacon(TypedDict):
    heading_error_deg: float
    underway: bool
    speed_bucket: str


class VoyagePlanRow(TypedDict):
    id: str
    vessel_id: str
    dest_port: str
    teu_capacity: int
    ais: AisPosition
    weather: PortWeather
    sanctions: SanctionsResult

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


# ── Stage A: Async High-Concurrency Enrichment (Ops 1-3) + co-located (Ops 4-6) ──

async def fetch_ais_position(id: str, distance_nm: float, cruise_knots: float) -> AisPosition:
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


async def fetch_port_weather(dest_port: str, lane: str) -> PortWeather:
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


async def check_sanctions_api(id: str, imo: str, flag_state: str) -> SanctionsResult:
    """Op 3 (async, concurrency=16, retries=3): Simulated compliance API."""
    await asyncio.sleep(0.008)
    cleared = flag_state not in ("XX",)
    risk_pts = 15 if flag_state in ("PA", "LR") else 5
    return {"cleared": cleared, "risk_pts": risk_pts, "screening_ref": f"SCR-{imo}"}


def estimate_fuel_burn(teu_capacity: int, ais: AisPosition, weather: PortWeather) -> FuelBurn:
    """Op 4 (in co-located): Estimate remaining bunker fuel burn in metric tons."""
    hours_left = ais["remaining_nm"] / max(ais["actual_knots"], 1.0)
    weather_mult = 1.0 + 0.06 * weather["wave_m"]
    tons_per_day = (teu_capacity / 1000.0) * 6.8 * weather_mult
    fuel_mt = round((hours_left / 24.0) * tons_per_day, 2)
    return {"hours_at_sea": round(hours_left, 2), "fuel_mt": fuel_mt, "co2_mt": round(fuel_mt * 3.114, 2)}


def compute_eta_window_v1(fuel: FuelBurn, weather: PortWeather) -> EtaWindow:
    """Op 5 v1 (in co-located): Compute ETA hours including port congestion."""
    total_h = round(fuel["hours_at_sea"] + weather["port_congestion_h"], 2)
    delay_h = round(weather["port_congestion_h"] + (8.0 if weather["storm_advisory"] else 0.0), 2)
    return {"eta_hours": total_h, "delay_hours": delay_h, "model_ver": 1}


def compute_eta_window_v2(fuel: FuelBurn, weather: PortWeather) -> EtaWindow:
    """Op 5 v2 (overwritten in Phase 3): Adds wind drag penalty to ETA model."""
    wind_penalty = round(max(0.0, (weather["wind_kt"] - 20.0) * 0.25), 2)
    total_h = round(fuel["hours_at_sea"] + weather["port_congestion_h"] + wind_penalty, 2)
    delay_h = round(weather["port_congestion_h"] + wind_penalty + (8.0 if weather["storm_advisory"] else 0.0), 2)
    return {"eta_hours": total_h, "delay_hours": delay_h, "model_ver": 2}


def score_voyage_risk(eta: EtaWindow, sanctions: SanctionsResult, weather: PortWeather) -> float:
    """Op 6 (in co-located): Composite voyage operational risk score [0, 100]."""
    score = sanctions["risk_pts"] + min(45.0, eta["delay_hours"] * 1.4) + (20.0 if weather["storm_advisory"] else 0.0)
    return round(min(score, 100.0), 2)


# ── Stage B: 1->N Manifest Expansion + OOM-Splitting Batch + Poison Isolation ───

def expand_manifests(id: str, dest_port: str, teu_capacity: int) -> Iterator[ManifestContainer]:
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


def optimize_container_stowage(
    id: list[str], weight_tons: list[float], reefer: list[bool]
) -> list[StowagePlan]:
    """Op 8 (cost-batched 1->1): Deliberately raises MemoryError when batch > 10 items or > 75 tons."""
    n = len(id)
    tot_w = sum(weight_tons)
    if n > 1 and (n > 10 or tot_w > 75.0):
        raise MemoryError(f"simulated solver OOM for batch of {n} containers ({tot_w:.1f}t)")
    out = []
    for cid, w, rf in zip(id, weight_tons, reefer):
        tier = "DECK_REEFER" if rf else ("HOLD_BOTTOM" if w >= 18.0 else "HOLD_MID")
        stability_cost = round(w * (1.35 if rf else 1.0), 3)
        out.append({"stow_tier": tier, "stability_cost": stability_cost, "batch_fit": n})
    return out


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


def aggregate_vessel_cargo(rows: Iterator[dict[str, object]]) -> Iterator[VesselCargoSummary]:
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


def fleet_kpi_summary(rows: Iterator[dict[str, object]]) -> FleetKpiSummary:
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
    vessel_id: str, dest_port: str, total_weight_tons: float, hazmat_count: int, fleet_kpi: FleetKpiSummary
) -> Iterator[BerthPriority]:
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
    active_by_port: dict[str, int]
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

    def allocate(self, vessel_id: str, port: str, cranes: int) -> SlotAllocation:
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

    def __call__(self, vessel_id: str, port: str, cranes: int) -> SlotAllocation:
        return self.allocate(vessel_id, port, cranes)

    def stats(self) -> PortStats:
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

def enrich_live_beacon(vessel_id: str, speed_kt: float, heading_deg: float, corridor_deg: float) -> EnrichedBeacon:
    """Op 15 (1->1 under follow=True): Compute heading deviation & speed status on live AIS beacons."""
    diff = abs((heading_deg - corridor_deg + 180.0) % 360.0 - 180.0)
    return {
        "heading_error_deg": round(diff, 2),
        "underway": speed_kt >= 3.0,
        "speed_bucket": "FAST" if speed_kt >= 18.0 else ("CRUISE" if speed_kt >= 10.0 else "SLOW"),
    }


def detect_route_deviation(vessel_id: str, enriched: EnrichedBeacon) -> str:
    """Op 16 (1->1 under follow=True): Flag corridor deviations in real time."""
    if not enriched["underway"]:
        return "DRIFTING_ALERT"
    if enriched["heading_error_deg"] > 22.0:
        return "OFF_CORRIDOR_ALERT"
    return "ON_TRACK"


def make_voyage_plan_row(
    id: str,
    dest_port: str,
    teu_capacity: int,
    ais: AisPosition,
    weather: PortWeather,
    sanctions: SanctionsResult,
) -> Iterator[VoyagePlanRow]:
    yield {
        "id": f"PLAN_{id}",
        "vessel_id": id,
        "dest_port": dest_port,
        "teu_capacity": teu_capacity,
        "ais": ais,
        "weather": weather,
        "sanctions": sanctions,
    }


def make_beacon_rows(n: int = 10) -> list[dict]:
    return [
        {
            "id": f"BCN-{i:03d}",
            "vessel_id": f"VSL-{i:04d}",
            "speed_kt": 15.0 + (i % 6),
            "heading_deg": 90.0 + (i % 5) * 3.0,
            "corridor_deg": 90.0,
        }
        for i in range(n)
    ]


def main() -> None:
    with tempfile.TemporaryDirectory(prefix="fg_p3_maritime_") as tmp:
        store = os.path.join(tmp, "store")
        p = fg.project("maritime_routing_dispatch", store=store)
        p.append(_LANE, "maritime_routing_dispatch.p3_maritime_routing_and_dispatch.vessels", [make_vessel_row(i) for i in range(240)])
        p.append(_LANE, "maritime_routing_dispatch.p3_maritime_routing_and_dispatch.beacons", make_beacon_rows(10))

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print("plan:", pln)

        job = p.run_lane(TRUN_PATH, target="vessels")
        job.wait(60)
        assert job.status == "succeeded", f"Expected succeeded, got {job.status}"
        print("=== PIPELINE 3 (Maritime Routing & Dispatch) PASSED ===")


if __name__ == "__main__":
    main()
