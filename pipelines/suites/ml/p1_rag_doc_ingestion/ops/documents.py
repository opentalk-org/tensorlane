import json
import random
import tempfile
from collections.abc import Iterator
from pathlib import Path

from ops._types import Document, DocumentHeader

VOCAB_EN = (
    "distributed",
    "streaming",
    "storage",
    "vector",
    "index",
    "retrieval",
    "pipeline",
    "embedding",
    "query",
    "latency",
    "throughput",
    "partition",
    "cache",
    "shard",
    "compaction",
    "schema",
    "arrow",
    "lance",
    "dataframe",
    "batching",
    "worker",
    "scheduler",
    "backpressure",
    "checkpoint",
    "memory",
    "document",
    "chunk",
    "token",
    "ranking",
    "precision",
    "recall",
    "context",
    "window",
    "model",
)
VOCAB_ES = (
    "sistema",
    "datos",
    "consulta",
    "rendimiento",
    "memoria",
    "archivo",
    "proceso",
    "busqueda",
    "modelo",
    "vector",
    "indice",
    "documento",
    "fragmento",
    "calidad",
    "analisis",
    "flujo",
    "tabla",
)
VOCAB_FR = (
    "donnees",
    "requete",
    "memoire",
    "fichier",
    "processus",
    "recherche",
    "modele",
    "vecteur",
    "document",
    "fragment",
    "qualite",
    "analyse",
    "flux",
    "table",
    "stockage",
    "latence",
)
VOCAB_DE = (
    "daten",
    "abfrage",
    "speicher",
    "datei",
    "prozess",
    "suche",
    "modell",
    "vektor",
    "dokument",
    "qualitaet",
    "analyse",
    "strom",
    "tabelle",
    "latenz",
    "durchsatz",
    "schicht",
)


def _make_sentences(
    rng: random.Random, vocab: tuple[str, ...], target_bytes: int, fmt: str
) -> bytes:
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


def generate_docs(
    start_idx: int, count: int, seed: int
) -> Iterator[tuple[Document, DocumentHeader, Path]]:
    """Generate realistic variable-size documents: tiny ~100B, medium ~10KiB, large 256KiB-1MiB."""
    blob_dir = Path(tempfile.mkdtemp(prefix="documents-"))
    rng = random.Random(seed)
    langs = [
        ("en", VOCAB_EN),
        ("en", VOCAB_EN),
        ("en", VOCAB_EN),
        ("es", VOCAB_ES),
        ("fr", VOCAB_FR),
        ("de", VOCAB_DE),
    ]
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

        yield (
            Document(f"doc-{i:04d}", f"{tier.upper()} {lang_hint} report #{i}", len(payload)),
            DocumentHeader(ext, payload[:64]),
            fpath,
        )
