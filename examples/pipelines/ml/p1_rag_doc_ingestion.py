"""Pipeline 1: RAG Document Ingestion & Chunking (Variable Data Sizes & Blobs).

14-node initial DAG + 1 WIP exploratory op (15 total):
- Variable document sizes: 100 B notes, ~10 KiB articles, 256 KiB-1 MiB blobs (Path) + bytes headers
- Async metadata enrichment (concurrency=12)
- 1->N variable-fanout chunking (1-80 chunks/doc)
- Batched numpy pseudo-embeddings (Batch(max_items=32))
- SQL views with index=["doc_type"], corpus stats Value op, per-doc rollup view
- Full WIP workflow: cold, warm, ad-hoc SQL, exploratory op, op overwrite, incremental append
"""

import asyncio
import hashlib
import json
import math
import random
import re
import resource
import tempfile
import time
from collections.abc import Iterable, Iterator
from pathlib import Path
from typing import TypedDict

import numpy as np

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))

# ── Helpers for metrics & telemetry ─────────────────────────────────────────────


def rss_mb() -> float:
    """Current and peak RSS in MiB (Linux /proc/self/status VmHWM fallback to ru_maxrss)."""
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmHWM:"):
                    return int(line.split()[1]) / 1024.0
    except OSError:
        pass
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0


def current_rss_mb() -> float:
    try:
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    return int(line.split()[1]) / 1024.0
    except OSError:
        pass
    return rss_mb()


def summarize_job(p: fg.Project, job: fg.Job, label: str, wall_s: float) -> dict:
    calls = p.sql(
        _LANE, """
        SELECT op,
               count(*) AS n_calls,
               coalesce(sum(rows_in), 0) AS rows_in,
               coalesce(sum(rows_out), 0) AS rows_out,
               coalesce(sum(rows_cached), 0) AS rows_cached,
               coalesce(sum(worker_s), 0.0) AS worker_s,
               coalesce(sum(wait_s), 0.0) AS wait_s,
               coalesce(sum(blob_s), 0.0) AS blob_s,
               coalesce(sum(transfer_s), 0.0) AS transfer_s,
               coalesce(sum(bytes_in), 0) AS bytes_in,
               coalesce(sum(bytes_out), 0) AS bytes_out
        FROM fg.calls
        WHERE job = $1
        GROUP BY op
        ORDER BY worker_s DESC
        """,
        [job.id],
    ).to_pylist()
    errs = p.sql(
        _LANE, "SELECT op, error_type, count(*) AS n FROM fg.errors WHERE job = $1 GROUP BY op, error_type",
        [job.id],
    ).to_pylist()
    edges = p.sql(
        _LANE, """
        SELECT op, rows_in, read, starved_s, saturated_s, blocked_s
        FROM fg.edges
        WHERE job = $1 AND op IS NOT NULL
        ORDER BY saturated_s DESC
        """,
        [job.id],
    ).to_pylist()
    total_calls = sum(c["n_calls"] for c in calls)
    total_in = sum(c["rows_in"] for c in calls)
    total_out = sum(c["rows_out"] for c in calls)
    total_cached = sum(c["rows_cached"] for c in calls)
    total_errs = sum(e["n"] for e in errs)
    print(
        f"\n[{label}] job={job.id} status={job.status} wall={wall_s:.3f}s "
        f"calls={total_calls} rows_in={total_in} rows_out={total_out} "
        f"cached={total_cached} errors={total_errs} peak_rss={rss_mb():.1f}MiB cur_rss={current_rss_mb():.1f}MiB"
    )
    for c in calls[:8]:
        print(
            f"  call op={c['op']:<22} n={c['n_calls']:<4} in={c['rows_in']:<6} "
            f"out={c['rows_out']:<6} cache={c['rows_cached']:<6} "
            f"worker={c['worker_s']:.3f}s wait={c['wait_s']:.3f}s blob={c['blob_s']:.3f}s "
            f"bin={c['bytes_in'] / 1024:.1f}KiB bout={c['bytes_out'] / 1024:.1f}KiB"
        )
    if errs:
        print(f"  ERRORS: {errs}")
    return {
        "label": label,
        "job": job.id,
        "status": job.status,
        "wall_s": round(wall_s, 4),
        "calls": total_calls,
        "rows_in": total_in,
        "rows_out": total_out,
        "rows_cached": total_cached,
        "errors": total_errs,
        "peak_rss_mb": round(rss_mb(), 1),
        "op_calls": calls,
        "edges": edges,
    }


# ── Synthetic Corpus Generator ──────────────────────────────────────────────────

VOCAB_EN = ["distributed", "streaming", "storage", "vector", "index", "retrieval", "pipeline", "embedding", "query", "latency", "throughput", "partition", "cache", "shard", "compaction", "schema", "arrow", "lance", "dataframe", "batching", "worker", "scheduler", "backpressure", "checkpoint", "memory", "document", "chunk", "token", "ranking", "precision", "recall", "context", "window", "model"]
VOCAB_ES = ["sistema", "datos", "consulta", "rendimiento", "memoria", "archivo", "proceso", "busqueda", "modelo", "vector", "indice", "documento", "fragmento", "calidad", "analisis", "flujo", "tabla"]
VOCAB_FR = ["donnees", "requete", "memoire", "fichier", "processus", "recherche", "modele", "vecteur", "document", "fragment", "qualite", "analyse", "flux", "table", "stockage", "latence"]
VOCAB_DE = ["daten", "abfrage", "speicher", "datei", "prozess", "suche", "modell", "vektor", "dokument", "qualitaet", "analyse", "strom", "tabelle", "latenz", "durchsatz", "schicht"]


def _make_sentences(rng: random.Random, vocab: list[str], target_bytes: int, fmt: str) -> bytes:
    parts: list[str] = []
    cur = 0
    if fmt == "html":
        parts.append("<html><head><title>Doc</title></head><body><article>")
        cur += len(parts[-1])
    elif fmt == "json":
        chunks = []
        while cur < target_bytes:
            sent = " ".join(rng.choices(vocab, k=14)) + "."
            chunks.append(sent)
            cur += len(sent) + 6
        return json.dumps({"sections": chunks}).encode("utf-8")
    elif fmt == "bin":
        # Binary-like container with magic header + alternating binary markers & text blocks
        buf = bytearray(b"\x89FGDOC\x00\x01")
        while len(buf) < target_bytes:
            buf.extend(b"\x00\xff\xfe\x02")
            sent = (" ".join(rng.choices(vocab, k=18)) + ". ").encode("ascii")
            buf.extend(sent)
        return bytes(buf[:target_bytes])

    while cur < target_bytes:
        sent = " ".join(rng.choices(vocab, k=rng.randint(10, 22))) + ". "
        if fmt == "html":
            sent = f"<p>{sent}</p>\n"
        elif fmt == "md" and rng.random() < 0.15:
            sent = f"## Section {rng.randint(1, 99)}\n{sent}\n"
        parts.append(sent)
        cur += len(sent)

    if fmt == "html":
        parts.append("</article></body></html>")
    return "".join(parts).encode("utf-8")[:target_bytes]


def generate_docs(blob_dir: Path, start_idx: int, count: int, seed: int) -> tuple[list[dict], int]:
    """Generate realistic variable-size documents: tiny ~100B, medium ~10KiB, large 256KiB-1MiB."""
    rng = random.Random(seed)
    langs = [("en", VOCAB_EN), ("en", VOCAB_EN), ("en", VOCAB_EN), ("es", VOCAB_ES), ("fr", VOCAB_FR), ("de", VOCAB_DE)]
    rows: list[dict] = []
    total_bytes = 0

    for i in range(start_idx, start_idx + count):
        r = rng.random()
        if r < 0.42:
            # Tiny 90B - 220B note
            size = rng.randint(90, 220)
            fmt = rng.choice(["txt", "md"])
            tier = "tiny"
        elif r < 0.85:
            # Medium 8 KiB - 14 KiB article
            size = rng.randint(8 * 1024, 14 * 1024)
            fmt = rng.choice(["md", "html", "json"])
            tier = "medium"
        else:
            # Large 256 KiB - 1 MiB payload
            size = rng.randint(256 * 1024, 1024 * 1024)
            fmt = rng.choice(["bin", "html", "txt"])
            tier = "large"

        lang_hint, vocab = rng.choice(langs)
        payload = _make_sentences(rng, vocab, size, fmt)
        ext = {"txt": ".txt", "md": ".md", "html": ".html", "json": ".json", "bin": ".fgbin"}[fmt]
        fpath = blob_dir / f"doc_{i:04d}{ext}"
        fpath.write_bytes(payload)
        total_bytes += len(payload)

        rows.append(
            {
                "id": f"doc-{i:04d}",
                "title": f"{tier.upper()} {lang_hint} report #{i}",
                "file_path": fpath,
                "header": payload[:64],
                "size_bytes": len(payload),
            }
        )
    return rows, total_bytes


# ── Ops (14 initial + 1 WIP exploratory) ────────────────────────────────────────


# Note: Non-batched 1->1 row ops below use `async def` (with default concurrency=1) to bypass
# a real Fieldgraph runtime bug in `python/fieldgraph/worker.py:160` (`return _rows(...)` returns
# bool False to `_serve`, causing post-batch TypeError that nulls `done.batch`, drops Stage i>=1
# values, and omits `Msg::Stats`). See repro_bugs.py for the exact minimal repro.


async def mime_detect(file_path: Path, header: bytes) -> str:
    """Detect MIME type from magic header bytes and file suffix."""
    if header.startswith(b"\x89FGDOC"):
        return "application/x-fgdoc-binary"
    stripped = header.lstrip()
    if stripped.startswith(b"<html") or stripped.startswith(b"<!DOCTYPE"):
        return "text/html"
    if stripped.startswith(b"{"):
        return "application/json"
    if file_path.suffix == ".md" or stripped.startswith(b"## "):
        return "text/markdown"
    return "text/plain"


async def doc_type_classify(mime: str, size_bytes: int, title: str) -> str:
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


async def extract_text(file_path: Path, mime: str) -> str:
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


async def detect_language(text: str) -> str:
    """Heuristic stopword/vocabulary language detector."""
    sample = set(text[:4000].lower().split())
    scores = {
        "en": len(sample & {"distributed", "streaming", "storage", "pipeline", "embedding", "query"}),
        "es": len(sample & {"sistema", "datos", "consulta", "rendimiento", "memoria", "archivo"}),
        "fr": len(sample & {"donnees", "requete", "memoire", "fichier", "recherche", "stockage"}),
        "de": len(sample & {"daten", "abfrage", "speicher", "datei", "modell", "durchsatz"}),
    }
    best = max(scores.items(), key=lambda kv: kv[1])
    return best[0] if best[1] > 0 else "unknown"


class EnrichedMetadata(TypedDict):
    domain: str
    author_tier: str
    priority_weight: float
    lang_tag: str


class DocChunk(TypedDict):
    chunk_idx: int
    doc_type: str
    doc_title: str
    raw_chunk: str


class ChunkStatsRow(TypedDict):
    token_count: int
    quality: float
    tier: str


class CorpusStats(TypedDict):
    total_chunks: int
    total_tokens: int
    avg_quality: float
    tiers: dict[str, int]


async def enrich_metadata(title: str, doc_type: str, lang: str) -> EnrichedMetadata:
    """Simulated async external taxonomy/catalog enrichment (5-20ms I/O wait)."""
    h = int(hashlib.blake2b(title.encode(), digest_size=4).hexdigest(), 16)
    delay_s = 0.005 + (h % 16) * 0.001  # 5ms - 20ms deterministic
    await asyncio.sleep(delay_s)
    domains = ("search", "infra", "ml", "analytics", "platform")
    return {
        "domain": domains[h % len(domains)],
        "author_tier": "verified" if (h % 3) != 0 else "community",
        "priority_weight": round(0.5 + (h % 50) / 100.0, 2),
        "lang_tag": f"{lang}:{doc_type}",
    }


def chunk_document(text: str, doc_type: str, title: str) -> Iterator[DocChunk]:
    """1->N variable-fanout chunker (1 chunk for notes, ~8-15 for articles, up to 80 for large payloads)."""
    words = text.split()
    if not words:
        return
    # Target chunk size adapts so large payloads produce up to 80 chunks, articles ~10, notes 1
    if len(words) <= 80:
        chunk_words = max(len(words), 1)
    elif len(words) <= 2500:
        chunk_words = 140
    else:
        # Cap at 80 chunks per doc while exercising high fanout
        chunk_words = max(180, math.ceil(len(words) / 80))

    stride = max(1, int(chunk_words * 0.85))
    idx = 0
    pos = 0
    while pos < len(words) and idx < 80:
        piece = " ".join(words[pos : pos + chunk_words])
        yield {
            "chunk_idx": idx,
            "doc_type": doc_type,
            "doc_title": title,
            "raw_chunk": piece,
        }
        idx += 1
        if pos + chunk_words >= len(words):
            break
        pos += stride


async def _clean_chunk_v1(raw_chunk: str) -> str:
    """V1 chunk cleaner: strip markdown headings and collapse whitespace."""
    cleaned = re.sub(r"##\s*Section\s+\d+", "", raw_chunk)
    return re.sub(r"\s+", " ", cleaned).strip()


async def _clean_chunk_v2(raw_chunk: str) -> str:
    """V2 chunk cleaner (WIP overwrite): also lowercase and strip non-alphanumeric punctuation."""
    cleaned = re.sub(r"##\s*Section\s+\d+", "", raw_chunk)
    cleaned = re.sub(r"[^a-zA-Z0-9\s]", " ", cleaned).lower()
    return re.sub(r"\s+", " ", cleaned).strip()


async def count_tokens(cleaned: str) -> int:
    """Fast whitespace + punctuation token estimator."""
    if not cleaned:
        return 0
    return len(cleaned.split())


def embed_chunks(cleaned_batch: list[str]) -> list[list[float]]:
    """Batched 64-dim normalized pseudo-embeddings using numpy (Batch(max_items=32))."""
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
    return mat.tolist()


async def score_quality(cleaned: str, token_count: int, embedding: list[float]) -> float:
    """Compute RAG chunk quality score from lexical diversity, length, and embedding norm."""
    if token_count == 0:
        return 0.0
    words = cleaned.split()
    diversity = len(set(words)) / max(len(words), 1)
    length_score = min(1.0, token_count / 120.0)
    norm = math.sqrt(sum(v * v for v in embedding))
    return round(0.45 * diversity + 0.40 * length_score + 0.15 * min(1.0, norm), 4)


async def assign_tier(quality: float, token_count: int) -> str:
    """Assign RAG indexing tier."""
    if quality >= 0.55 and token_count >= 25:
        return "gold"
    if quality >= 0.40 and token_count >= 10:
        return "silver"
    if token_count >= 5:
        return "bronze"
    return "drop"


def corpus_stats(rows: Iterable[ChunkStatsRow]) -> CorpusStats:
    """Stream N->1 Value op computing corpus-wide chunk statistics."""
    total_chunks = 0
    total_tokens = 0
    q_sum = 0.0
    tiers: dict[str, int] = {}
    for r in rows:
        total_chunks += 1
        total_tokens += int(r["token_count"])
        q_sum += float(r["quality"])
        t = str(r["tier"])
        tiers[t] = tiers.get(t, 0) + 1
    return {
        "total_chunks": total_chunks,
        "total_tokens": total_tokens,
        "avg_quality": round(q_sum / max(total_chunks, 1), 4),
        "tiers": tiers,
    }


async def shingle_signature(cleaned: str) -> str:
    """Single-use WIP exploratory op: 3-shingle minhash signature for near-duplicate detection."""
    words = cleaned.split()
    if len(words) < 3:
        return hashlib.blake2b(cleaned.encode(), digest_size=8).hexdigest()
    hashes = sorted(
        hashlib.blake2b(f"{words[i]} {words[i+1]} {words[i+2]}".encode(), digest_size=4).hexdigest()
        for i in range(min(len(words) - 2, 120))
    )
    return "-".join(hashes[:4])


# ── Main Benchmark Driver ───────────────────────────────────────────────────────


def main() -> None:
    report: dict = {"pipeline": "p1_rag_doc_ingestion", "phases": []}

    with tempfile.TemporaryDirectory(prefix="fg_p1_rag_") as tmpdir:
        tmp = Path(tmpdir)
        store_dir = tmp / "store"
        blob_dir = tmp / "blobs"
        blob_dir.mkdir(parents=True, exist_ok=True)

        t0 = time.perf_counter()
        initial_docs, init_bytes = generate_docs(blob_dir, 0, 260, seed=42)
        gen_s = time.perf_counter() - t0

        t_def = time.perf_counter()
        p = fg.project("rag_ingestion", store=str(store_dir))
        p.replace(_LANE, "rag_ingestion.p1_rag_doc_ingestion.docs", initial_docs)
        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        def_s = time.perf_counter() - t_def
        print(
            f"[Phase 1: define] docs={len(initial_docs)} payload={init_bytes / (1024*1024):.2f}MiB "
            f"gen={gen_s:.3f}s define+upload={def_s:.3f}s plan={bool(pln)} peak_rss={rss_mb():.1f}MiB"
        )
        report["phases"].append(
            {
                "label": "define_and_upload_blobs",
                "docs": len(initial_docs),
                "payload_mib": round(init_bytes / (1024 * 1024), 2),
                "gen_s": round(gen_s, 4),
                "wall_s": round(def_s, 4),
                "peak_rss_mb": round(rss_mb(), 1),
            }
        )

        # Phase 2: Cold run
        t1 = time.perf_counter()
        j_cold = p.run_lane(TRUN_PATH, target="cold_all").wait(60)
        report["phases"].append(summarize_job(p, j_cold, "Phase 2: cold_all", time.perf_counter() - t1))

        # Phase 3: Exploratory shingle op
        t2 = time.perf_counter()
        j_exp = p.run_lane(TRUN_PATH, target="exploratory_shingle").wait(60)
        report["phases"].append(summarize_job(p, j_exp, "Phase 3: exploratory_shingle", time.perf_counter() - t2))

        # Phase 4: Append 20 docs + incremental rerun
        new_docs, _ = generate_docs(blob_dir, 260, 20, seed=99)
        p.append(_LANE, "rag_ingestion.p1_rag_doc_ingestion.docs", new_docs)
        t3 = time.perf_counter()
        j_inc = p.run_lane(TRUN_PATH, target="cold_all").wait(60)
        report["phases"].append(summarize_job(p, j_inc, "Phase 4: incremental_append_20", time.perf_counter() - t3))

        print("\n=== P1 SUMMARY JSON ===")
        print(json.dumps(report, default=str))


if __name__ == "__main__":
    main()
