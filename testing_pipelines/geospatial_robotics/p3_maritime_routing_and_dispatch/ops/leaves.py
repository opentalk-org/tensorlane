from __future__ import annotations

import asyncio
import random
from collections.abc import Iterator

from ops._types import (
    AisPosition,
    BerthPriority,
    Cargo,
    EnrichedBeacon,
    EtaWindow,
    FleetKpiSummary,
    FuelBurn,
    ManifestContainer,
    PortWeather,
    SanctionsResult,
    SlotAllocation,
    StowagePlan,
    VesselCargoSummary,
    VoyagePlanRow,
)
from ops.inputs import PORTS


async def fetch_ais_position(id: str, distance_nm: float, cruise_knots: float) -> AisPosition:
    """Simulated AIS satellite transponder lookup (~12ms I/O)."""
    await asyncio.sleep(0.012)
    h = sum(ord(c) for c in id)
    progress = round(0.15 + h % 70 / 100.0, 3)
    remaining_nm = round(distance_nm * (1.0 - progress), 1)
    actual_knots = round(cruise_knots * (0.9 + h % 15 / 100.0), 2)
    return AisPosition(
        progress_frac=progress,
        remaining_nm=remaining_nm,
        actual_knots=actual_knots,
        lat=round(-35.0 + h % 90, 3),
        lon=round(-140.0 + h * 7 % 280, 3),
    )


async def fetch_port_weather(dest_port: str, lane: str) -> PortWeather:
    """Simulated marine weather / wave-height API (~10ms I/O)."""
    await asyncio.sleep(0.01)
    seed = sum(ord(c) for c in dest_port) + len(lane) * 13
    wave_m = round(0.8 + seed % 45 / 10.0, 2)
    wind_kt = round(8.0 + seed % 32, 1)
    congestion_h = round(seed % 18 * 1.5, 1)
    return PortWeather(
        wave_m=wave_m, wind_kt=wind_kt, port_congestion_h=congestion_h, storm_advisory=wave_m >= 4.0
    )


async def check_sanctions_api(imo: str, flag_state: str) -> SanctionsResult:
    """Simulated compliance API."""
    await asyncio.sleep(0.008)
    cleared = flag_state not in ("XX",)
    risk_pts = 15 if flag_state in ("PA", "LR") else 5
    return SanctionsResult(cleared=cleared, risk_pts=risk_pts, screening_ref=f"SCR-{imo}")


def estimate_fuel_burn(teu_capacity: int, ais: AisPosition, weather: PortWeather) -> FuelBurn:
    """Estimate remaining bunker fuel burn in metric tons."""
    hours_left = ais.remaining_nm / max(ais.actual_knots, 1.0)
    weather_mult = 1.0 + 0.06 * weather.wave_m
    tons_per_day = teu_capacity / 1000.0 * 6.8 * weather_mult
    fuel_mt = round(hours_left / 24.0 * tons_per_day, 2)
    return FuelBurn(hours_at_sea=round(hours_left, 2), fuel_mt=fuel_mt, co2_mt=round(fuel_mt * 3.114, 2))


def compute_eta_window_v2(fuel: FuelBurn, weather: PortWeather) -> EtaWindow:
    """Adds wind drag penalty to ETA model."""
    wind_penalty = round(max(0.0, (weather.wind_kt - 20.0) * 0.25), 2)
    total_h = round(fuel.hours_at_sea + weather.port_congestion_h + wind_penalty, 2)
    delay_h = round(weather.port_congestion_h + wind_penalty + (8.0 if weather.storm_advisory else 0.0), 2)
    return EtaWindow(eta_hours=total_h, delay_hours=delay_h, model_ver=2)


def score_voyage_risk(eta: EtaWindow, sanctions: SanctionsResult, weather: PortWeather) -> float:
    """Composite voyage operational risk score [0, 100]."""
    score = sanctions.risk_pts + min(45.0, eta.delay_hours * 1.4) + (20.0 if weather.storm_advisory else 0.0)
    return round(min(score, 100.0), 2)


def expand_manifests(id: str, dest_port: str, teu_capacity: int) -> Iterator[ManifestContainer]:
    """Expand each vessel into 4 shipping containers (~960 total)."""
    idx = int(id.split("-")[1])
    rng = random.Random(500000 + idx * 31)
    commodities = ["electronics", "machinery", "pharma_cold", "textiles", "chemicals", "auto_parts"]
    for c in range(min(4, teu_capacity)):
        weight = round(rng.uniform(4.5, 26.5), 2)
        value_usd = round(rng.uniform(18000.0, 420000.0), 2)
        comm = commodities[(idx + c) % len(commodities)]
        yield ManifestContainer(
            id=f"{id}_CNT_{c:02d}",
            vessel_id=id,
            dest_port=dest_port,
            commodity=comm,
            weight_tons=weight,
            declared_value_usd=value_usd,
            hazmat_code="IMDG-3" if comm == "chemicals" else "NONE",
            reefer=comm == "pharma_cold",
        )


def optimize_container_stowage(
    id: list[str], weight_tons: list[float], reefer: list[bool]
) -> list[StowagePlan]:
    """Deliberately raises MemoryError when batch > 10 items or > 75 tons."""
    n = len(id)
    tot_w = sum(weight_tons)
    if n > 1 and (n > 10 or tot_w > 75.0):
        raise MemoryError(f"simulated solver OOM for batch of {n} containers ({tot_w:.1f}t)")
    out = []
    for cid, w, rf in zip(id, weight_tons, reefer, strict=True):
        tier = "DECK_REEFER" if rf else "HOLD_BOTTOM" if w >= 18.0 else "HOLD_MID"
        stability_cost = round(w * (1.35 if rf else 1.0), 3)
        out.append(StowagePlan(stow_tier=tier, stability_cost=stability_cost, id=cid))
    return out


def classify_hazmat_batch(id: list[str], commodity: list[str], hazmat_code: list[str]) -> list[str]:
    """Three declarations must be inspected separately."""
    poison = {"VSL-0012_CNT_01", "VSL-0087_CNT_02", "VSL-0195_CNT_03"}
    out = []
    for cid, comm, code in zip(id, commodity, hazmat_code, strict=True):
        if cid in poison:
            out.append("INVALID_DECLARATION")
        elif code != "NONE":
            out.append("HAZMAT_CLASS_3")
        elif comm == "pharma_cold":
            out.append("TEMP_CONTROLLED")
        else:
            out.append("GENERAL_CARGO")
    return out


async def compute_customs_duty(commodity: str, declared_value_usd: float, dest_port: str) -> float:
    """Simulated async customs tariff lookup (~3ms)."""
    await asyncio.sleep(0.003)
    rates = {
        "electronics": 0.045,
        "machinery": 0.032,
        "pharma_cold": 0.015,
        "textiles": 0.085,
        "chemicals": 0.055,
        "auto_parts": 0.04,
    }
    port_surcharge = 0.005 if dest_port in ("LOS_ANGELES", "SAVANNAH") else 0.0
    return round(declared_value_usd * (rates[commodity] + port_surcharge), 2)


def plan_berth_priority(
    vessel_id: str, dest_port: str, total_weight_tons: float, hazmat_count: int, fleet_kpi: FleetKpiSummary
) -> Iterator[BerthPriority]:
    """Compute crane allocation & berth priority relative to fleet mean."""
    ratio = total_weight_tons / max(fleet_kpi.avg_vessel_weight_tons, 1.0)
    cranes = 4 if ratio >= 1.15 else 3 if ratio >= 0.85 else 2
    priority = "EXPRESS" if hazmat_count > 0 or ratio >= 1.2 else "STANDARD"
    yield BerthPriority(
        id=f"BERTH_{vessel_id}",
        vessel_id=vessel_id,
        dest_port=dest_port,
        cranes_needed=cranes,
        priority=priority,
        weight_vs_fleet=round(ratio, 3),
    )


def enrich_live_beacon(speed_kt: float, heading_deg: float, corridor_deg: float) -> EnrichedBeacon:
    """Compute heading deviation & speed status on live AIS beacons."""
    diff = abs((heading_deg - corridor_deg + 180.0) % 360.0 - 180.0)
    return EnrichedBeacon(
        heading_error_deg=round(diff, 2),
        underway=speed_kt >= 3.0,
        speed_bucket="FAST" if speed_kt >= 18.0 else "CRUISE" if speed_kt >= 10.0 else "SLOW",
    )


def detect_route_deviation(enriched: EnrichedBeacon) -> str:
    """Flag corridor deviations in real time."""
    if not enriched.underway:
        return "DRIFTING_ALERT"
    if enriched.heading_error_deg > 22.0:
        return "OFF_CORRIDOR_ALERT"
    return "ON_TRACK"


def make_voyage_plan_row(
    id: str, dest_port: str, teu_capacity: int, fuel: FuelBurn, eta: EtaWindow, risk: float
) -> VoyagePlanRow:
    return VoyagePlanRow(
        f"PLAN_{id}",
        id,
        dest_port,
        teu_capacity,
        fuel.fuel_mt,
        fuel.co2_mt,
        eta.eta_hours,
        eta.delay_hours,
        risk,
    )


def aggregate_vessel_cargo(rows: Iterator[Cargo]) -> VesselCargoSummary:
    count = hazmat = 0
    weight = duty = 0.0
    for row in rows:
        count += 1
        weight += row.weight_tons
        duty += row.duty_usd
        hazmat += row.hazmat_class == "HAZMAT_CLASS_3"
    if not count:
        raise ValueError("Missing vessel cargo")
    return VesselCargoSummary(
        f"CARGO_{row.vessel_id}", row.dest_port, count, round(weight, 2), round(duty, 2), hazmat
    )


def fleet_kpi_summary(rows: Iterator[VesselCargoSummary]) -> FleetKpiSummary:
    vessels = containers = 0
    weight = duty = 0.0
    for row in rows:
        vessels += 1
        containers += row.container_count
        weight += row.total_weight_tons
        duty += row.total_duty_usd
    return FleetKpiSummary(
        vessels, containers, round(weight, 2), round(weight / max(vessels, 1), 2), round(duty, 2)
    )


class PortSlotAllocator:
    """Reserve cranes in priority order, returning zero when the port is full."""

    def __init__(self, max_cranes_per_port: int) -> None:
        self.capacity = max_cranes_per_port
        self.used: dict[str, int] = {}
        self.slots = 0

    def __call__(self, vessel_id: str, port: str, cranes: int) -> SlotAllocation:
        if port not in PORTS or cranes < 1:
            raise ValueError(f"Invalid allocation request at {port}")
        assigned = min(cranes, self.capacity - self.used.get(port, 0))
        self.used[port] = self.used.get(port, 0) + assigned
        self.slots += 1
        return SlotAllocation(f"SLOT-{self.slots:04d}", vessel_id, port, assigned)
