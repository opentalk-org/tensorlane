from __future__ import annotations

import hashlib
import itertools
import json
from collections.abc import Iterator

from ops._types import DocChunk, DocEdge, DocEntity, NormalizedDoc


def normalize_doc(body: str, author: str, dept: str | None, tier: int | None) -> NormalizedDoc:
    clean = body.strip().lower()
    return NormalizedDoc(clean, len(clean.split()), author, dept if dept is not None else "none", tier or 0)


def compute_fingerprint(norm: NormalizedDoc, score: float | None, tags: list[str]) -> str:
    fields = (norm.clean, norm.author, norm.dept, norm.tier, score, tags)
    return hashlib.sha256(json.dumps(fields, separators=(",", ":")).encode()).hexdigest()[:16]


def chunk_doc(doc_id: str, tenant: str, body: str) -> Iterator[DocChunk]:
    words = body.split()
    for i in range(0, len(words), 2):
        yield DocChunk(doc_id, tenant, i // 2, " ".join(words[i : i + 2]))


def extract_entities(doc_id: str, tenant: str, body: str, score: float | None) -> Iterator[DocEntity]:
    seen = set()
    for word in body.split():
        if word.startswith(("#", "@")) and len(word) > 1:
            kind = "tag" if word.startswith("#") else "mention"
            name = word[1:].lower()
            if (kind, name) not in seen:
                seen.add((kind, name))
                yield DocEntity(f"{doc_id}:{kind}:{name}", doc_id, tenant, kind, name, score or 0.0)


def build_kg_edges(rows: Iterator[DocEntity]) -> Iterator[DocEdge]:
    # Group by document too. A tenant can contain millions of unrelated documents.
    ordered = sorted(rows, key=lambda row: row.entity_id)
    for i, (left, right) in enumerate(itertools.combinations(ordered, 2)):
        edge_id = json.dumps([left.tenant, left.entity_id, right.entity_id], separators=(",", ":"))
        yield DocEdge(edge_id, left.name, right.name, i)
