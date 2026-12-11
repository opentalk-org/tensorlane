"""Fetch real rows from 10 small public HuggingFace datasets (no API key required)."""

import json
import os
import ssl
import urllib.request
from pathlib import Path

CACHE_DIR = Path(__file__).resolve().parent / ".hf_cache"

# 10 real public HuggingFace datasets across 6 domains.
DATASETS: dict[str, tuple[str, str, str, str]] = {
    # table_name: (hf_dataset, config, split, domain)
    "hf_code_py": ("iamtarun/python_code_instructions_18k_alpaca", "default", "train", "code"),
    "hf_sciq": ("allenai/sciq", "default", "train", "science"),
    "hf_news": ("fancyzhx/ag_news", "default", "train", "news"),
    "hf_squad": ("rajpurkar/squad", "plain_text", "train", "qa"),
    "hf_code_eval": ("openai/openai_humaneval", "openai_humaneval", "test", "code"),
    "hf_math": ("openai/gsm8k", "main", "train", "math"),
    "hf_polish": ("allegro/klej-polemo2-in", "default", "train", "polish"),
    "hf_wiki": ("Salesforce/wikitext", "wikitext-2-raw-v1", "train", "wiki"),
    "hf_reviews": ("stanfordnlp/imdb", "plain_text", "train", "reviews"),
    "hf_dialog": ("knkarthick/dialogsum", "default", "train", "dialog"),
}


def _extract_body(table: str, row: dict) -> str:
    if table == "hf_code_py":
        return str(row.get("output") or row.get("instruction") or "")
    if table == "hf_code_eval":
        return f"{row.get('prompt', '')}\n{row.get('canonical_solution', '')}".strip()
    if table == "hf_sciq":
        return f"{row.get('question', '')} {row.get('support', '')}".strip()
    if table == "hf_squad":
        return f"{row.get('question', '')} {row.get('context', '')}".strip()
    if table == "hf_math":
        return f"{row.get('question', '')}\n{row.get('answer', '')}".strip()
    if table == "hf_polish":
        return str(row.get("sentence") or "")
    if table == "hf_dialog":
        return str(row.get("dialogue") or "")
    return str(row.get("text") or "")


def fetch_dataset_rows(table: str, offset: int = 0, limit: int = 25) -> list[dict]:
    """Fetch `limit` real rows from HuggingFace datasets-server (cached locally after first pull)."""
    ds, cfg, split, domain = DATASETS[table]
    CACHE_DIR.mkdir(parents=True, exist_ok=True)
    cache_file = CACHE_DIR / f"{table}_{offset}_{limit}.json"
    if cache_file.exists():
        raw_rows = json.loads(cache_file.read_text(encoding="utf-8"))
    else:
        url = (
            "https://datasets-server.huggingface.co/rows"
            f"?dataset={ds}&config={cfg}&split={split}&offset={offset}&length={limit}"
        )
        req = urllib.request.Request(url, headers={"User-Agent": "fieldgraph-hf-corpus/0.5"})
        ca = os.environ.get("SSL_CERT_FILE") or "/etc/ssl/certs/ca-certificates.crt"
        ctx = ssl.create_default_context(cafile=ca) if Path(ca).exists() else ssl.create_default_context()
        with urllib.request.urlopen(req, timeout=20, context=ctx) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        raw_rows = [item["row"] for item in payload.get("rows", [])]
        cache_file.write_text(json.dumps(raw_rows, ensure_ascii=False), encoding="utf-8")

    out: list[dict] = []
    for i, r in enumerate(raw_rows):
        body = _extract_body(table, r).strip()
        if not body:
            body = f"[{table}] empty row {offset + i}"
        out.append(
            {
                "id": f"{table}:{offset + i}",
                "source": table,
                "domain": domain,
                "body": body,
            }
        )
    return out
