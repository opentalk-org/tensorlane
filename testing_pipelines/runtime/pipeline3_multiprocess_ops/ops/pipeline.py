import hashlib
import tempfile
from collections.abc import Iterator
from pathlib import Path

from ops._types import Shipment, ShipmentLeg


def make_shipments(count: int) -> Iterator[Shipment]:
    for i in range(count):
        yield Shipment(f"ship_{i}", float(10 + i * 5), float(100 + i * 50))


def make_manifest(ship_id: str) -> Path:
    path = Path(tempfile.mkdtemp(prefix="manifests-")) / "manifest.txt"
    path.write_text(f"MANIFEST:{ship_id}\nCARRIER:FG-FREIGHT\n\n")
    return path


def compute_risk(weight_kg: float, distance_km: float) -> float:
    """Risk score from shipment weight and distance."""
    if weight_kg < 0:
        raise ValueError(f"invalid negative weight: {weight_kg}")
    return round((weight_kg * 0.15) + (distance_km * 0.002), 4)


def summarize_manifest(manifest: Path) -> str:
    """Read uploaded manifest blob and return line count + sha256 prefix."""
    data = manifest.read_bytes()
    lines = len(data.splitlines())
    digest = hashlib.sha256(data).hexdigest()[:12]
    return f"lines={lines}|sha={digest}"


def assign_tier(risk_score: float) -> str:
    """Chained computed column over risk_score."""
    if risk_score >= 20.0:
        return "CRITICAL"
    if risk_score >= 10.0:
        return "ELEVATED"
    return "STANDARD"


def expand_legs(ship_id: str, weight_kg: float) -> Iterator[ShipmentLeg]:
    if weight_kg < 0:
        raise ValueError(f"invalid negative weight: {weight_kg}")
    yield ShipmentLeg(ship_id + "_orig", ship_id, "origin", round(weight_kg * 0.4, 2))
    yield ShipmentLeg(ship_id + "_dest", ship_id, "dest", round(weight_kg * 0.6, 2))


def total_fleet_weight(weights: Iterator[float]) -> float:
    return round(sum(weights), 2)
