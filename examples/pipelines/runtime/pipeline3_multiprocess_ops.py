"""Pipeline 3: Multi-Process Cold-Restart, Operational Lifecycle & CLI Inspection."""

from __future__ import annotations

import hashlib
import os
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


# ── Pure-Python Ops ─────────────────────────────────────────────────────────────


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


class ShipmentLeg(TypedDict):
    id: str
    ship_id: str
    leg: str
    alloc_kg: float


class ShipmentRow(TypedDict):
    id: str
    weight_kg: float
    distance_km: float
    manifest: Path


def expand_legs(ship_id: str, weight_kg: float) -> Iterator[ShipmentLeg]:
    """1->N expansion into origin and destination legs."""
    w = max(0.0, weight_kg)
    yield {"id": f"{ship_id}_orig", "ship_id": ship_id, "leg": "origin", "alloc_kg": round(w * 0.4, 2)}
    yield {"id": f"{ship_id}_dest", "ship_id": ship_id, "leg": "dest", "alloc_kg": round(w * 0.6, 2)}


def total_fleet_weight(rows: Iterator[ShipmentRow]) -> float:
    """Stream reduction returning a Value."""
    return round(sum(max(0.0, r["weight_kg"]) for r in rows), 2)


# ── Seed Helpers ────────────────────────────────────────────────────────────────


def make_manifest(blob_dir: Path, ship_id: str, extra: str = "") -> Path:
    fp = blob_dir / f"{ship_id}.txt"
    fp.write_text(f"MANIFEST:{ship_id}\nCARRIER:FG-FREIGHT\n{extra}\n")
    return fp


def make_shipments(blob_dir: Path, n: int = 29, include_bad: bool = True) -> list[dict]:
    rows = []
    for i in range(n):
        sid = f"ship_{i}"
        rows.append(
            {
                "id": sid,
                "weight_kg": float(10 + i * 5),
                "distance_km": float(100 + i * 50),
                "manifest": make_manifest(blob_dir, sid),
            }
        )
    if include_bad:
        rows.append(
            {
                "id": "ship_bad",
                "weight_kg": -5.0,
                "distance_km": 200.0,
                "manifest": make_manifest(blob_dir, "ship_bad"),
            }
        )
    return rows


def main() -> None:
    t0 = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="fg_p3_mp_") as tmp:
        blob_dir = Path(tmp) / "blobs"
        blob_dir.mkdir()
        p = fg.project("enterprise_lakehouse", store=os.path.join(tmp, "store"))
        ns = "enterprise_lakehouse.pipeline3_multiprocess_ops"
        p.append(_LANE, f"{ns}.shipments", make_shipments(blob_dir, n=12, include_bad=True))

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print(f"[plan] {pln}")

        job = p.run_lane(TRUN_PATH, target="initial_ingest").wait(60)
        assert job.status == "partial", (
            f"expected partial for initial_ingest (ship_bad negative weight), got {job.status}"
        )
        legs = p.sql(_LANE, f"SELECT _id FROM {ns}.shipment_legs").to_pylist()
        hi = p.sql(_LANE, f"SELECT _id FROM {ns}.high_risk_shipments").to_pylist()
        errs = p.sql(_LANE, "SELECT _id, op, error_type FROM fg.errors").to_pylist()
        print(
            f"MULTIPROCESS OPS FINISHED in {time.monotonic() - t0:.2f}s "
            f"(status={job.status}, legs={len(legs)}, high_risk={len(hi)}, errors={len(errs)})"
        )


if __name__ == "__main__":
    main()
