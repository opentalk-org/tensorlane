"""Real HuggingFace ingestion + text, code-AST, and science/readability ops for 10 HF datasets."""

import ast
import json
import os
import re
import ssl
import urllib.request
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path

_WS = re.compile(r"\s+")
_WORD = re.compile(r"[A-Za-zÀ-ÖØ-öø-ÿĄąĆćĘęŁłŃńÓóŚśŹźŻż0-9_]+")
_PL_CHARS = set("ąćęłńóśźżĄĆĘŁŃÓŚŹŻ")
_PL_WORDS = {"jest", "nie", "się", "bardzo", "tylko", "można", "tego", "przez", "jako", "oraz", "które"}
_FORMULA = re.compile(r"[=+\-*/^]|\b\d+(?:\.\d+)?\b")
_SENTENCE = re.compile(r"[.!?]+")
_HF_CACHE = Path(__file__).resolve().parent / ".hf_cache"


def _log_call(op_name: str) -> None:
    if path := os.environ.get("FG_HF_CALL_LOG"):
        with open(path, "a", encoding="utf-8") as f:
            f.write(f"{op_name}\n")


@dataclass
class RawDoc:
    doc_id: str
    source: str
    domain: str
    body: str


@dataclass
class CodeMetrics:
    parses_ok: bool
    num_funcs: int
    num_classes: int
    num_imports: int
    ast_nodes: int
    loc: int


@dataclass
class ScienceSignals:
    num_equations: int
    num_numbers: int
    has_question: bool
    top_terms: str


def _extract_body(source: str, row: dict) -> str:
    if source == "hf_code_py":
        return str(row.get("output") or row.get("instruction") or "")
    if source == "hf_code_eval":
        return f"{row.get('prompt', '')}\n{row.get('canonical_solution', '')}".strip()
    if source == "hf_sciq":
        return f"{row.get('question', '')} {row.get('support', '')}".strip()
    if source == "hf_squad":
        return f"{row.get('question', '')} {row.get('context', '')}".strip()
    if source == "hf_math":
        return f"{row.get('question', '')}\n{row.get('answer', '')}".strip()
    if source == "hf_polish":
        return str(row.get("sentence") or "")
    if source == "hf_dialog":
        return str(row.get("dialogue") or "")
    return str(row.get("text") or "")


def fetch_hf_dataset(
    source: str,
    dataset: str,
    config: str,
    split: str,
    domain: str,
    offset: int,
    limit: int,
) -> Iterator[RawDoc]:
    """1->N op: fetch a slice of real rows from HuggingFace datasets-server (no API key required)."""
    _log_call("fetch_hf_dataset")
    _HF_CACHE.mkdir(parents=True, exist_ok=True)
    cache_file = _HF_CACHE / f"{source}_{offset}_{limit}.json"
    if cache_file.exists():
        raw_rows = json.loads(cache_file.read_text(encoding="utf-8"))
    else:
        url = (
            "https://datasets-server.huggingface.co/rows"
            f"?dataset={dataset}&config={config}&split={split}&offset={offset}&length={limit}"
        )
        req = urllib.request.Request(url, headers={"User-Agent": "fieldgraph-hf-corpus/0.5"})
        ca = os.environ.get("SSL_CERT_FILE") or "/etc/ssl/certs/ca-certificates.crt"
        ctx = ssl.create_default_context(cafile=ca) if Path(ca).exists() else ssl.create_default_context()
        with urllib.request.urlopen(req, timeout=20, context=ctx) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        raw_rows = [item["row"] for item in payload.get("rows", [])]
        cache_file.write_text(json.dumps(raw_rows, ensure_ascii=False), encoding="utf-8")

    for i, r in enumerate(raw_rows):
        body = _extract_body(source, r).strip() or f"[{source}] empty row {offset + i}"
        yield RawDoc(doc_id=f"{source}:{offset + i}", source=source, domain=domain, body=body)


def clean_text(body: str) -> str:
    """Normalize whitespace and strip control characters."""
    _log_call("clean_text")
    cleaned = "".join(ch if ch.isprintable() or ch in "\n\t" else " " for ch in body)
    return _WS.sub(" ", cleaned).strip()


def count_words(clean: str) -> int:
    """Count word tokens in normalized text."""
    _log_call("count_words")
    return len(_WORD.findall(clean))


def detect_lang(clean: str) -> str:
    """Detect Polish vs English using diacritics and stopword heuristics."""
    _log_call("detect_lang")
    if any(ch in _PL_CHARS for ch in clean):
        return "pl"
    tokens = {w.lower() for w in _WORD.findall(clean)[:80]}
    if len(tokens & _PL_WORDS) >= 2:
        return "pl"
    return "en"


def analyze_python_ast(body: str) -> CodeMetrics:
    """Parse Python code via stdlib `ast` and extract structural complexity metrics."""
    _log_call("analyze_python_ast")
    lines = [ln for ln in body.splitlines() if ln.strip()]
    try:
        tree = ast.parse(body)
    except SyntaxError:
        return CodeMetrics(False, 0, 0, 0, 0, len(lines))
    funcs = sum(isinstance(n, (ast.FunctionDef, ast.AsyncFunctionDef)) for n in ast.walk(tree))
    classes = sum(isinstance(n, ast.ClassDef) for n in ast.walk(tree))
    imports = sum(isinstance(n, (ast.Import, ast.ImportFrom)) for n in ast.walk(tree))
    nodes = sum(1 for _ in ast.walk(tree))
    return CodeMetrics(True, funcs, classes, imports, nodes, len(lines))


def score_code_quality(metrics: CodeMetrics) -> float:
    """Score Python code quality (v1: basic parse + function density)."""
    _log_call("score_code_quality")
    if not metrics.parses_ok:
        return 0.1
    score = 0.35 + min(0.30, metrics.num_funcs * 0.15) + min(0.15, metrics.num_classes * 0.15) + min(0.20, metrics.loc / 60.0)
    return round(min(1.0, score), 3)


def extract_science_signals(clean: str) -> ScienceSignals:
    """Extract numeric density, equation tokens, and top terms from science/math text."""
    _log_call("extract_science_signals")
    nums = re.findall(r"\b\d+(?:\.\d+)?\b", clean)
    eqs = _FORMULA.findall(clean)
    words = [w.lower() for w in _WORD.findall(clean) if len(w) >= 5]
    freq: dict[str, int] = {}
    for w in words:
        freq[w] = freq.get(w, 0) + 1
    top = ",".join(k for k, _ in sorted(freq.items(), key=lambda kv: (-kv[1], kv[0]))[:5])
    return ScienceSignals(len(eqs), len(nums), "?" in clean, top)


def score_readability(clean: str, words: int) -> float:
    """Approximate Flesch-Kincaid reading ease score."""
    _log_call("score_readability")
    if words == 0:
        return 0.0
    sentences = max(1, len([s for s in _SENTENCE.split(clean) if s.strip()]))
    syllables = sum(max(1, len(re.findall(r"[aeiouyąęó]+", w.lower()))) for w in _WORD.findall(clean))
    ease = 206.835 - 1.015 * (words / sentences) - 84.6 * (syllables / words)
    return round(max(0.0, min(100.0, ease)), 2)
