import asyncio
import hashlib
import json
import math
import re
from collections.abc import Iterator
from pathlib import Path

import numpy as np

from ops._types import (
    ChunkStatsRow,
    CorpusStats,
    DocChunk,
    Embedding,
    EnrichedMetadata,
    TierCount,
)


def mime_detect(suffix: str, header: bytes) -> str:
    """Detect MIME type from magic header bytes and file suffix."""
    if header.startswith(b"\x89FGDOC"):
        return "application/x-fgdoc-binary"
    stripped = header.lstrip()
    if stripped.startswith((b"<html", b"<!DOCTYPE")):
        return "text/html"
    if stripped.startswith(b"{"):
        return "application/json"
    if suffix == ".md" or stripped.startswith(b"## "):
        return "text/markdown"
    return "text/plain"


def doc_type_classify(mime: str, size_bytes: int) -> str:
    """Classify document into logical ingestion bucket."""
    if mime == "application/x-fgdoc-binary":
        return "binary_archive"
    if size_bytes < 512:
        return "short_note"
    if mime == "application/json":
        return "structured_json"
    if size_bytes >= 128 * 1024:
        return "long_spec"
    return "article"


def extract_text(file_path: Path, mime: str) -> str:
    """CPU-bound text extraction from content-addressed blob files."""
    raw = file_path.read_bytes()
    if mime == "application/x-fgdoc-binary":
        # Extract printable ASCII runs from binary payload
        runs = re.findall(rb"[ -~]{12,}", raw)
        text = " ".join(r.decode("ascii", errors="ignore") for r in runs)
    elif mime == "text/html":
        decoded = raw.decode("utf-8", errors="replace")
        text = re.sub(r"<[^>]+>", " ", decoded)
    elif mime == "application/json":
        obj = json.loads(raw.decode("utf-8"))
        text = " ".join(obj.get("sections", []))
    else:
        text = raw.decode("utf-8", errors="replace")
    return re.sub(r"\s+", " ", text).strip()


def detect_language(text: str) -> str:
    """Heuristic stopword/vocabulary language detector."""
    sample = set(text[:4000].lower().split())
    scores = {
        "en": len(
            sample & {"distributed", "streaming", "storage", "pipeline", "embedding", "query"}
        ),
        "es": len(sample & {"sistema", "datos", "consulta", "rendimiento", "memoria", "archivo"}),
        "fr": len(sample & {"donnees", "requete", "memoire", "fichier", "recherche", "stockage"}),
        "de": len(sample & {"daten", "abfrage", "speicher", "datei", "modell", "durchsatz"}),
    }
    best = max(scores.items(), key=lambda kv: kv[1])
    return best[0] if best[1] > 0 else "unknown"


async def enrich_metadata(title: str, doc_type: str, lang: str) -> EnrichedMetadata:
    """Simulated async external taxonomy/catalog enrichment (5-20ms I/O wait)."""
    h = int(hashlib.blake2b(title.encode(), digest_size=4).hexdigest(), 16)
    delay_s = 0.005 + (h % 16) * 0.001  # 5ms - 20ms deterministic
    await asyncio.sleep(delay_s)
    domains = ("search", "infra", "ml", "analytics", "platform")

    return EnrichedMetadata(
        domains[h % len(domains)],
        "verified" if h % 3 else "community",
        round(0.5 + (h % 50) / 100.0, 2),
        f"{lang}:{doc_type}",
    )


def chunk_document(doc_id: str, text: str, doc_type: str, title: str) -> Iterator[DocChunk]:
    words = text.split()
    if not words:
        return
    width = len(words) if len(words) <= 80 else 140 if len(words) <= 2500 else 180
    # Retain the overlap without truncating the tail of long documents.
    stride = max(1, int(width * 0.85), math.ceil((len(words) - width) / 79))
    width = max(width, math.ceil(stride / 0.85))
    for idx, pos in enumerate(range(0, len(words), stride)):
        yield DocChunk(doc_id, idx, doc_type, title, " ".join(words[pos : pos + width]))
        if pos + width >= len(words):
            break


def clean_chunk_v1(raw_chunk: str) -> str:
    """V1 chunk cleaner: strip markdown headings and collapse whitespace."""
    cleaned = re.sub(r"##\s*Section\s+\d+", "", raw_chunk)
    return re.sub(r"\s+", " ", cleaned).strip()


def clean_chunk_v2(raw_chunk: str) -> str:
    """V2 chunk cleaner (WIP overwrite): also lowercase and strip non-alphanumeric punctuation."""
    cleaned = re.sub(r"##\s*Section\s+\d+", "", raw_chunk)
    cleaned = re.sub(r"[^a-zA-Z0-9\s]", " ", cleaned).lower()
    return re.sub(r"\s+", " ", cleaned).strip()


def count_tokens(cleaned: str) -> int:
    """Fast whitespace + punctuation token estimator."""
    if not cleaned:
        return 0
    return len(cleaned.split())


def embed_chunks(cleaned_batch: list[str]) -> list[Embedding]:
    """Batched 64-dim normalized hash embeddings."""
    dim = 64
    mat = np.zeros((len(cleaned_batch), dim), dtype=np.float32)
    for row_i, text in enumerate(cleaned_batch):
        tokens = text.split()
        if not tokens:
            continue
        # Hash-projection trick into 64 dims
        for tok in tokens[:256]:
            digest = hashlib.blake2b(tok.encode("utf-8"), digest_size=4).digest()
            val = int.from_bytes(digest, "little")
            idx = val & 63
            sign = 1.0 if (val & 64) else -1.0
            mat[row_i, idx] += sign
    norms = np.linalg.norm(mat, axis=1, keepdims=True)
    norms = np.where(norms > 1e-8, norms, 1.0)
    mat /= norms
    return [Embedding(row.tolist()) for row in mat]


def score_quality(cleaned: str, token_count: int, embedding: list[float]) -> float:
    """Compute RAG chunk quality score from lexical diversity, length, and embedding norm."""
    if token_count == 0:
        return 0.0
    words = cleaned.split()
    diversity = len(set(words)) / max(len(words), 1)
    length_score = min(1.0, token_count / 120.0)
    norm = math.sqrt(sum(v * v for v in embedding))
    return round(0.45 * diversity + 0.40 * length_score + 0.15 * min(1.0, norm), 4)


def assign_tier(quality: float, token_count: int) -> str:
    """Assign RAG indexing tier."""
    if quality >= 0.55 and token_count >= 25:
        return "gold"
    if quality >= 0.40 and token_count >= 10:
        return "silver"
    if token_count >= 5:
        return "bronze"
    return "drop"


def corpus_stats(rows: Iterator[ChunkStatsRow]) -> CorpusStats:
    count = tokens = 0
    quality = 0.0
    tiers: dict[str, int] = {}
    for row in rows:
        count += 1
        tokens += row.token_count
        quality += row.quality
        tiers[row.tier] = tiers.get(row.tier, 0) + 1
    return CorpusStats(
        count,
        tokens,
        round(quality / max(count, 1), 4),
        [TierCount(k, v) for k, v in sorted(tiers.items())],
    )


def shingle_signature(cleaned: str) -> str:
    """Single-use WIP exploratory op: 3-shingle minhash signature for near-duplicate detection."""
    words = cleaned.split()
    if len(words) < 3:
        return hashlib.blake2b(cleaned.encode(), digest_size=8).hexdigest()
    hashes = sorted(
        hashlib.blake2b(
            f"{words[i]} {words[i + 1]} {words[i + 2]}".encode(), digest_size=4
        ).hexdigest()
        for i in range(min(len(words) - 2, 120))
    )
    return "-".join(hashes[:4])
