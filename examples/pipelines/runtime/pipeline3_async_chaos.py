"""Pipeline 3: High-Concurrency Async Ingestion, Retries, Timeouts & Multi-Consumer Integrity."""

from __future__ import annotations

import asyncio
import os
import tempfile
import time
from collections.abc import AsyncIterator
from pathlib import Path
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


# ── Pure-Python Async Ops ───────────────────────────────────────────────────────


class EnrichedDoc(TypedDict):
    doc_id: str
    cat: str
    score: int
    tag: str


class Finding(TypedDict):
    fid: str
    doc_id: str
    category: str
    label: str
    score: int


async def enrich_doc(doc_id: str, category: str, text: str) -> EnrichedDoc:
    await asyncio.sleep(0.01)
    return {
        "doc_id": doc_id,
        "cat": category,
        "score": len(text),
        "tag": f"v1:{doc_id}",
    }


async def expand_findings(doc_id: str, category: str, enriched: EnrichedDoc) -> AsyncIterator[Finding]:
    if enriched is None:
        raise AssertionError(f"BUG: expand_findings received enriched=None for {doc_id}!")
    await asyncio.sleep(0.01)
    for idx in range(2):
        yield {
            "fid": f"{doc_id}:f{idx}",
            "doc_id": doc_id,
            "category": category,
            "label": f"{enriched['tag']}:f{idx}",
            "score": enriched["score"] + idx,
        }


# ── Seed Helpers ────────────────────────────────────────────────────────────────


def make_docs(n: int = 32) -> list[dict]:
    cats = ["legal", "med", "tech", "fin"]
    return [
        {"id": f"d{i:02d}", "category": cats[i % 4], "text": f"payload_document_{i:02d}"}
        for i in range(n)
    ]


def main() -> None:
    t0 = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="fg_p3_async_") as tmp:
        p = fg.project("p3_async_chaos", store=os.path.join(tmp, "store"))
        ns = "p3_async_chaos.pipeline3_async_chaos"
        p.append(_LANE, f"{ns}.docs", make_docs(32))

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print(f"[plan] {pln}")

        job = p.run_lane(TRUN_PATH, target="phase_a").wait(60)
        assert job.status == "succeeded", (
            f"phase_a failed: {job.status}, errors={p.sql(_LANE, 'SELECT * FROM fg.errors').to_pylist()}"
        )
        findings = p.sql(_LANE, f"SELECT _id FROM {ns}.findings").to_pylist()
        hp = p.sql(_LANE, f"SELECT _id FROM {ns}.hp_findings").to_pylist()
        feed = p.sql(_LANE, f"SELECT _id FROM {ns}.knowledge_feed").to_pylist()
        assert len(findings) == 64
        assert len(hp) == 64
        assert len(feed) == 64 + 32
        print(
            f"ASYNC CHAOS FINISHED in {time.monotonic() - t0:.2f}s "
            f"(findings={len(findings)}, hp={len(hp)}, feed={len(feed)})"
        )


if __name__ == "__main__":
    main()
