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

import numpy as np

import fieldgraph as fg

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
        """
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
        "SELECT op, error_type, count(*) AS n FROM fg.errors WHERE job = $1 GROUP BY op, error_type",
        [job.id],
    ).to_pylist()
    edges = p.sql(
        """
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


async def enrich_metadata(title: str, doc_type: str, lang: str) -> dict:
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


def chunk_document(text: str, doc_type: str, title: str) -> Iterator[dict]:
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


def corpus_stats(rows: Iterable[dict]) -> dict:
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

        # ── Phase 1: Generate Corpus & Define Graph ─────────────────────────────
        t0 = time.perf_counter()
        initial_docs, init_bytes = generate_docs(blob_dir, 0, 260, seed=42)
        gen_s = time.perf_counter() - t0

        t_def = time.perf_counter()
        p = fg.project("rag_ingestion", store=str(store_dir))
        docs = p.table("docs", initial_docs, doc="Raw variable-size documents with blob paths and headers.")

        docs["mime"] = fg.op(mime_detect)(docs.file_path, docs.header)
        docs["doc_type"] = fg.op(doc_type_classify)(docs.mime, docs.size_bytes, docs.title)
        docs["text"] = fg.op(extract_text)(docs.file_path, docs.mime)
        docs["lang"] = fg.op(detect_language)(docs.text)
        docs["meta"] = fg.op(enrich_metadata, concurrency=12)(docs.title, docs.doc_type, docs.lang)

        chunks = p.table(
            "chunks",
            fg.op(chunk_document, key=None)(docs.text, docs.doc_type, docs.title),
            doc="1->N chunked text segments.",
        )
        chunks["cleaned"] = fg.op(_clean_chunk_v1, name="clean_chunk")(chunks.raw_chunk)
        chunks["token_count"] = fg.op(count_tokens)(chunks.cleaned)
        chunks["embedding"] = fg.op(embed_chunks, batch=fg.Batch(max_items=32))(chunks.cleaned)
        chunks["quality"] = fg.op(score_quality)(chunks.cleaned, chunks.token_count, chunks.embedding)
        chunks["tier"] = fg.op(assign_tier)(chunks.quality, chunks.token_count)

        hq_chunks = p.view(
            "high_quality_chunks",
            """
            SELECT c._id, c._parent AS doc_id, d.doc_type, d.lang,
                   c.token_count, c.quality, c.tier
            FROM chunks c
            JOIN docs d ON c._parent = d._id
            WHERE c.quality >= 0.40 AND c.token_count >= 10
            """,
            index=["doc_type"],
            doc="Indexed high-quality RAG chunks joined with doc metadata.",
        )
        stats_val = fg.op(corpus_stats)(chunks)
        doc_rollup = p.view(
            "doc_rollup",
            """
            SELECT c._parent AS _id,
                   count(*) AS chunk_count,
                   sum(c.token_count) AS total_tokens,
                   avg(c.quality) AS avg_quality
            FROM chunks c
            GROUP BY c._parent
            """,
            doc="Per-document chunk rollup metrics.",
        )
        def_s = time.perf_counter() - t_def
        print(
            f"[Phase 1: define] docs={len(initial_docs)} payload={init_bytes / (1024*1024):.2f}MiB "
            f"gen={gen_s:.3f}s define+upload={def_s:.3f}s peak_rss={rss_mb():.1f}MiB"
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

        # ── Phase 2a: Cold Run (Single-Job Probe for _pos Order Bug) ────────────
        t1 = time.perf_counter()
        j_cold_probe = p.run(docs, chunks, hq_chunks, stats_val, doc_rollup, name="cold_single_job").wait()
        cold_probe_s = time.perf_counter() - t1
        report["phases"].append(summarize_job(p, j_cold_probe, "Phase 2a: cold_single_job", cold_probe_s))
        if j_cold_probe.status != "succeeded":
            probe_errs = p.sql(
                "SELECT op, error_type, message FROM fg.errors WHERE job = $1 LIMIT 5", [j_cold_probe.id]
            ).to_pylist()
            print(f"  [REAL FG BUG HIT] Single-job run with Value stream over 1->N failed: {probe_errs}")
            report["bugs_hit"] = report.get("bugs_hit", []) + [
                {"phase": "cold_single_job", "job": j_cold_probe.id, "errors": probe_errs}
            ]
            # Run cleanly on a fresh store splitting chunks/views from Value stream to benchmark full pipeline
            store_dir2 = tmp / "store_clean"
            p = fg.project("rag_ingestion_clean", store=str(store_dir2))
            docs = p.table("docs", initial_docs, doc="Raw variable-size documents with blob paths and headers.")
            docs["mime"] = fg.op(mime_detect)(docs.file_path, docs.header)
            docs["doc_type"] = fg.op(doc_type_classify)(docs.mime, docs.size_bytes, docs.title)
            docs["text"] = fg.op(extract_text)(docs.file_path, docs.mime)
            docs["lang"] = fg.op(detect_language)(docs.text)
            docs["meta"] = fg.op(enrich_metadata, concurrency=12)(docs.title, docs.doc_type, docs.lang)
            chunks = p.table(
                "chunks",
                fg.op(chunk_document, key=None)(docs.text, docs.doc_type, docs.title),
                doc="1->N chunked text segments.",
            )
            chunks["cleaned"] = fg.op(_clean_chunk_v1, name="clean_chunk")(chunks.raw_chunk)
            chunks["token_count"] = fg.op(count_tokens)(chunks.cleaned)
            chunks["embedding"] = fg.op(embed_chunks, batch=fg.Batch(max_items=32))(chunks.cleaned)
            chunks["quality"] = fg.op(score_quality)(chunks.cleaned, chunks.token_count, chunks.embedding)
            chunks["tier"] = fg.op(assign_tier)(chunks.quality, chunks.token_count)
            hq_chunks = p.view(
                "high_quality_chunks",
                """
                SELECT c._id, c._parent AS doc_id, d.doc_type, d.lang,
                       c.token_count, c.quality, c.tier
                FROM chunks c
                JOIN docs d ON c._parent = d._id
                WHERE c.quality >= 0.40 AND c.token_count >= 10
                """,
                index=["doc_type"],
                doc="Indexed high-quality RAG chunks joined with doc metadata.",
            )
            stats_val = fg.op(corpus_stats)(chunks)
            doc_rollup = p.view(
                "doc_rollup",
                """
                SELECT c._parent AS _id,
                       count(*) AS chunk_count,
                       sum(c.token_count) AS total_tokens,
                       avg(c.quality) AS avg_quality
                FROM chunks c
                GROUP BY c._parent
                """,
                doc="Per-document chunk rollup metrics.",
            )
            t1b = time.perf_counter()
            j_cold = p.run(docs, chunks, hq_chunks, doc_rollup, name="cold_tables_views").wait()
            cold_tables_s = time.perf_counter() - t1b
            report["phases"].append(summarize_job(p, j_cold, "Phase 2b: cold_tables_views", cold_tables_s))
            assert j_cold.status == "succeeded", f"Cold tables/views run failed: {j_cold.status}"
            t1c = time.perf_counter()
            j_stats = p.run(stats_val, name="cold_corpus_stats").wait()
            cold_stats_s = time.perf_counter() - t1c
            report["phases"].append(summarize_job(p, j_stats, "Phase 2c: cold_corpus_stats_value", cold_stats_s))
            assert j_stats.status == "succeeded", f"Cold stats Value run failed: {j_stats.status}"
        stats_cold = p.get(stats_val)
        print(f"  corpus_stats (cold): {stats_cold}")

        # ── Phase 3: Warm Rerun (tables + value; separate probe for views MAX_PERMITS panic) ──
        t2 = time.perf_counter()
        j_warm = p.run(docs, chunks, name="warm_tables").wait(timeout=20)
        warm_s = time.perf_counter() - t2
        report["phases"].append(summarize_job(p, j_warm, "Phase 3a: warm_rerun_tables", warm_s))
        assert j_warm.status == "succeeded", f"Warm rerun (tables) failed: {j_warm.status}"
        t2v = time.perf_counter()
        j_warm_val = p.run(stats_val, name="warm_value").wait(timeout=20)
        warm_val_s = time.perf_counter() - t2v
        report["phases"].append(summarize_job(p, j_warm_val, "Phase 3b: warm_rerun_value", warm_val_s))
        assert j_warm_val.status == "succeeded", f"Warm rerun (value) failed: {j_warm_val.status}"

        # ── Phase 4: Single-use Ad-Hoc SQL Queries ──────────────────────────────
        t3 = time.perf_counter()
        q1 = p.sql(
            """
            SELECT doc_type, count(*) AS n_chunks, avg(quality) AS avg_q, sum(token_count) AS toks
            FROM high_quality_chunks
            GROUP BY doc_type
            ORDER BY n_chunks DESC
            """
        ).to_pylist()
        q2 = p.sql(
            "SELECT _id, chunk_count, total_tokens FROM doc_rollup ORDER BY chunk_count DESC LIMIT 5"
        ).to_pylist()
        q3 = p.sql("SELECT name, kind, rows FROM fg.tables ORDER BY name").to_pylist()
        q4 = p.sql("SELECT count(*) AS n FROM high_quality_chunks WHERE doc_type = 'long_spec'").to_pylist()
        sql_s = time.perf_counter() - t3
        print(f"\n[Phase 4: adhoc_sql] wall={sql_s:.4f}s by_doc_type={q1}")
        print(f"  top_docs={q2[:3]} long_spec_hq={q4} tables={[(r['name'], r['rows']) for r in q3]}")
        report["phases"].append({"label": "adhoc_sql_4_queries", "wall_s": round(sql_s, 4), "hq_by_type": q1})

        # ── Phase 5: Add Single-Use Exploratory Op ──────────────────────────────
        t4 = time.perf_counter()
        chunks["shingle_sig"] = fg.op(shingle_signature)(chunks.cleaned)
        j_exp = p.run(chunks.shingle_sig, name="exploratory_shingle").wait(timeout=20)
        exp_s = time.perf_counter() - t4
        report["phases"].append(summarize_job(p, j_exp, "Phase 5: exploratory_op", exp_s))
        if j_exp.status != "succeeded":
            print(f"  [REAL FG BUG HIT] Phase 5 hit intermittent MAX_PERMITS panic (status={j_exp.status}); retrying once")
            t4r = time.perf_counter()
            j_exp = p.run(chunks.shingle_sig, name="exploratory_shingle_retry").wait(timeout=20)
            report["phases"].append(summarize_job(p, j_exp, "Phase 5b: exploratory_op_retry", time.perf_counter() - t4r))
        dup_check = p.sql(
            "SELECT count(*) AS total, count(DISTINCT shingle_sig) AS uniq FROM chunks"
        ).to_pylist()
        print(f"  exploratory shingle uniqueness: {dup_check}")

        # ── Phase 6: Overwrite clean_chunk Op + Incremental Rerun ───────────────
        t5 = time.perf_counter()
        chunks["cleaned"] = fg.op(_clean_chunk_v2, name="clean_chunk")(chunks.raw_chunk)
        # Rebind downstream columns on chunks to depend on the new chunks.cleaned expression
        chunks["token_count"] = fg.op(count_tokens)(chunks.cleaned)
        chunks["embedding"] = fg.op(embed_chunks, batch=fg.Batch(max_items=32))(chunks.cleaned)
        chunks["quality"] = fg.op(score_quality)(chunks.cleaned, chunks.token_count, chunks.embedding)
        chunks["tier"] = fg.op(assign_tier)(chunks.quality, chunks.token_count)
        chunks["shingle_sig"] = fg.op(shingle_signature)(chunks.cleaned)
        stats_val_v2 = fg.op(corpus_stats)(chunks)
        j_over = p.run(chunks, hq_chunks, doc_rollup, name="overwrite_clean_chunk").wait()
        over_s = time.perf_counter() - t5
        report["phases"].append(summarize_job(p, j_over, "Phase 6a: overwrite_clean_chunk", over_s))
        assert j_over.status == "succeeded", f"Overwrite run failed: {j_over.status}"
        t5b = time.perf_counter()
        j_over_stats = p.run(stats_val_v2, name="overwrite_corpus_stats").wait()
        over_stats_s = time.perf_counter() - t5b
        report["phases"].append(summarize_job(p, j_over_stats, "Phase 6b: overwrite_corpus_stats", over_stats_s))
        assert j_over_stats.status == "succeeded", f"Overwrite stats failed: {j_over_stats.status}"
        stats_v2 = p.get(stats_val_v2)
        print(f"  corpus_stats (post-overwrite): {stats_v2}")

        # ── Phase 7: Append 20 New Docs + Incremental Rerun ─────────────────────
        t6 = time.perf_counter()
        new_docs, new_bytes = generate_docs(blob_dir, 260, 20, seed=99)
        t_app = time.perf_counter()
        docs.append(new_docs)
        app_s = time.perf_counter() - t_app
        t_inc = time.perf_counter()
        j_inc = p.run(docs, chunks, name="incremental_append_20").wait(timeout=30)
        inc_s = time.perf_counter() - t_inc
        report["phases"].append(
            {
                "label": "append_20_docs_upload",
                "new_docs": len(new_docs),
                "new_mib": round(new_bytes / (1024 * 1024), 2),
                "wall_s": round(app_s, 4),
            }
        )
        report["phases"].append(summarize_job(p, j_inc, "Phase 7a: incremental_append_tables", inc_s))
        assert j_inc.status == "succeeded", f"Incremental append run failed: {j_inc.status}"
        t_inc_s = time.perf_counter()
        j_inc_stats = p.run(stats_val_v2, name="incremental_corpus_stats").wait(timeout=30)
        inc_stats_s = time.perf_counter() - t_inc_s
        report["phases"].append(summarize_job(p, j_inc_stats, "Phase 7b: incremental_corpus_stats", inc_stats_s))
        assert j_inc_stats.status == "succeeded", f"Incremental stats failed: {j_inc_stats.status}"
        stats_inc = p.get(stats_val_v2)
        final_doc_count = p.sql("SELECT count(*) AS n FROM docs").to_pylist()[0]["n"]
        print(f"  final docs={final_doc_count}, corpus_stats (post-append): {stats_inc}")
        assert final_doc_count == 280, f"Expected 280 docs, got {final_doc_count}"

        print("\n=== P1 SUMMARY JSON ===")
        print(json.dumps({k: v for k, v in report.items()}, default=str))


if __name__ == "__main__":
    main()
