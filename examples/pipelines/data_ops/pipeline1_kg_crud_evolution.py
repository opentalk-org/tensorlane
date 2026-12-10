"""Pipeline 1: Live Document & Knowledge-Graph Indexer under CRUD Churn & Schema Evolution."""

from __future__ import annotations

import hashlib
import os
import tempfile
import time
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


# ── Pure-Python Ops ─────────────────────────────────────────────────────────────


class DocMeta(TypedDict):
    author: str
    dept: str | None
    tier: int | None


class NormalizedDoc(TypedDict):
    clean: str
    word_count: int
    author: str
    dept: str
    tier: int


class DocChunk(TypedDict):
    doc_id: str
    tenant: str
    chunk_idx: int
    text: str


class DocEntity(TypedDict):
    entity_id: str
    doc_id: str
    tenant: str
    kind: str
    name: str
    weight: float


class KgEdge(TypedDict):
    edge_id: str
    tenant: str
    doc_id: str
    src: str
    dst: str
    seq: int


def normalize_doc(body: str | None, meta: DocMeta | None) -> NormalizedDoc:
    text = (body or "").strip().lower()
    author = (meta or {}).get("author", "unknown")
    dept = (meta or {}).get("dept", "none")
    tier = (meta or {}).get("tier", 0)
    return {
        "clean": text,
        "word_count": len(text.split()) if text else 0,
        "author": str(author),
        "dept": str(dept),
        "tier": int(tier) if tier is not None else 0,
    }


def compute_fingerprint(norm: NormalizedDoc, score: float | None, tags: list[str] | None) -> str:
    t_repr = ",".join(
        f"{x.get('k', '')}:{x.get('w', '')}" if isinstance(x, dict) else str(x)
        for x in (tags or [])
    )
    raw = f"{norm['clean']}|{norm['author']}|{norm['dept']}|{norm['tier']}|{score}|{t_repr}"
    return hashlib.sha256(raw.encode()).hexdigest()[:16]


def chunk_doc(doc_id: str, tenant: str, body: str | None) -> Iterator[DocChunk]:
    words = (body or "").strip().split()
    for i in range(0, len(words), 2):
        seg = " ".join(words[i : i + 2])
        yield {
            "doc_id": doc_id,
            "tenant": tenant,
            "chunk_idx": i // 2,
            "text": seg,
        }


def extract_entities(doc_id: str, tenant: str, body: str | None, score: float | None) -> Iterator[DocEntity]:
    words = (body or "").strip().split()
    seen = set()
    for w in words:
        if w.startswith(("#", "@")):
            kind = "tag" if w.startswith("#") else "mention"
            name = w[1:].lower()
            if (kind, name) in seen:
                continue
            seen.add((kind, name))
            yield {
                "entity_id": f"{doc_id}:{kind}:{name}",
                "doc_id": doc_id,
                "tenant": tenant,
                "kind": kind,
                "name": name,
                "weight": float(score) if score is not None else 0.0,
            }


def build_kg_edges(rows: Iterable[DocEntity]) -> Iterator[KgEdge]:
    by_doc: dict[str, list[DocEntity]] = {}
    tenant_val = "unknown"
    for r in rows:
        tenant_val = r["tenant"]
        by_doc.setdefault(r["doc_id"], []).append(r)
    edge_idx = 0
    for doc_id in sorted(by_doc):
        ents = sorted(by_doc[doc_id], key=lambda x: x["entity_id"])
        for i in range(len(ents)):
            for j in range(i + 1, len(ents)):
                yield {
                    "edge_id": f"{tenant_val}:{doc_id}:{ents[i]['name']}->{ents[j]['name']}",
                    "tenant": tenant_val,
                    "doc_id": doc_id,
                    "src": ents[i]["name"],
                    "dst": ents[j]["name"],
                    "seq": edge_idx,
                }
                edge_idx += 1


# ── Seed Helpers ────────────────────────────────────────────────────────────────


def make_initial_docs() -> list[dict]:
    return [
        {
            "id": "d1",
            "tenant": "acme",
            "category": "spec",
            "body": "Hello @alice check #rust and #arrow",
            "score": None,
            "tags": [],
            "meta": {"author": "alice"},
            "extra_note": "note1",
        },
        {
            "id": "d2",
            "tenant": "acme",
            "category": "blog",
            "body": "Welcome @bob on #lance",
            "score": None,
            "tags": [],
            "meta": {"author": "bob"},
            "extra_note": "note2",
        },
        {
            "id": "d3",
            "tenant": "globex",
            "category": "spec",
            "body": "Plain text without entities",
            "score": None,
            "tags": [],
            "meta": {"author": "carol"},
            "extra_note": "note3",
        },
    ]


def assert_unique_ids(p: fg.Project, table_name: str) -> list[dict]:
    rows = p.sql(_LANE, f'SELECT * FROM "{table_name}" ORDER BY _pos').to_pylist()
    ids = [r["_id"] for r in rows]
    assert len(ids) == len(set(ids)), f"Duplicate _id in {table_name}: {ids}"
    return rows


def main() -> None:
    t0 = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="fg_p1_kg_") as tmp:
        p = fg.project("p1_kg_crud", store=os.path.join(tmp, "store"))
        ns = "p1_kg_crud.pipeline1_kg_crud_evolution"
        p.append(_LANE, f"{ns}.docs", make_initial_docs())

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print(f"[plan] {pln}")

        job = p.run_lane(TRUN_PATH, target="phase_a").wait(60)
        assert job.status == "succeeded", (
            f"Phase A failed: {job.status}, errors={p.sql(_LANE, 'SELECT * FROM fg.errors').to_pylist()}"
        )

        d_rows = assert_unique_ids(p, f"{ns}.docs")
        c_rows = assert_unique_ids(p, f"{ns}.chunks")
        e_rows = assert_unique_ids(p, f"{ns}.entities")
        k_rows = assert_unique_ids(p, f"{ns}.kg_edges")
        ae_rows = assert_unique_ids(p, f"{ns}.active_entities")
        si_rows = assert_unique_ids(p, f"{ns}.search_index")
        assert len(d_rows) == 3
        assert len(c_rows) == 7
        assert len(e_rows) == 5
        assert len(k_rows) == 4
        assert len(ae_rows) == 5
        assert len(si_rows) == 12
        print(
            f"KG CRUD FINISHED in {time.monotonic() - t0:.2f}s "
            f"(docs={len(d_rows)}, chunks={len(c_rows)}, entities={len(e_rows)}, edges={len(k_rows)}, search={len(si_rows)})"
        )


if __name__ == "__main__":
    main()
