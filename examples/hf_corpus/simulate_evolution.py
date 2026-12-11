"""Simulate a real 10-HF-dataset pipeline ingested via a 1->N `fetch_hf_dataset` op
across Day 1 -> Day 30 -> Day 80 -> Day 180 -> steady-state rerun.
"""

import os
import shutil
import time
from collections import Counter
from pathlib import Path

import fieldgraph as fg
from fetch_hf import DATASETS

ROOT = Path(__file__).resolve().parent
LANE = ROOT / "pipeline.tlane"
OPS = ROOT / "ops.py"
STORE = ROOT / "store"
CALL_LOG = ROOT / ".calls.log"


def _reset_call_log() -> None:
    if CALL_LOG.exists():
        CALL_LOG.unlink()


def _read_call_counts() -> Counter[str]:
    if not CALL_LOG.exists():
        return Counter()
    return Counter(line.strip() for line in CALL_LOG.read_text().splitlines() if line.strip())


def _source_row(table: str, offset: int = 0, limit: int = 25) -> dict:
    ds, cfg, split, domain = DATASETS[table]
    return {
        "id": f"{table}:{offset}:{limit}",
        "source": table,
        "dataset": ds,
        "config": cfg,
        "split": split,
        "domain": domain,
        "offset": offset,
        "limit": limit,
    }


def _write_lane(
    *,
    with_code_branch: bool = False,
    with_science_branch: bool = False,
    with_enriched: bool = False,
    with_train_mix: bool = False,
) -> None:
    imports = ["fetch_hf_dataset", "clean_text", "count_words", "detect_lang"]
    if with_code_branch:
        imports += ["analyze_python_ast", "score_code_quality"]
    if with_science_branch:
        imports += ["extract_science_signals", "score_readability"]

    parts = [
        "namespace hf_corpus\n",
        f'from python("./ops.py") import ({", ".join(imports)})\n',
        "type RawDoc {\n    doc_id: str,\n    source: str,\n    domain: str,\n    body: str,\n}\n",
    ]
    if with_code_branch:
        parts.append(
            "type CodeMetrics {\n"
            "    parses_ok: bool,\n"
            "    num_funcs: int,\n"
            "    num_classes: int,\n"
            "    num_imports: int,\n"
            "    ast_nodes: int,\n"
            "    loc: int,\n"
            "}\n"
        )
    if with_science_branch:
        parts.append(
            "type ScienceSignals {\n"
            "    num_equations: int,\n"
            "    num_numbers: int,\n"
            "    has_question: bool,\n"
            "    top_terms: str,\n"
            "}\n"
        )

    parts.append(
        "let hf_sources $= {\n"
        "    id: str\n"
        "    source: str\n"
        "    dataset: str\n"
        "    config: str\n"
        "    split: str\n"
        "    domain: str\n"
        "    offset: int\n"
        "    limit: int\n"
        "}\n"
    )
    parts.append(
        "let raw_docs $= fetch_hf_dataset(\n"
        "    hf_sources.source,\n"
        "    hf_sources.dataset,\n"
        "    hf_sources.config,\n"
        "    hf_sources.split,\n"
        "    hf_sources.domain,\n"
        "    hf_sources.offset,\n"
        "    hf_sources.limit,\n"
        ")\n"
    )
    parts.append(
        "let corpus $= {\n"
        "    from raw_docs\n"
        "    clean $= clean_text(corpus.body)\n"
        "    word_count $= count_words(corpus.clean)\n"
        "    lang $= detect_lang(corpus.clean)\n"
        "}\n"
    )

    if with_code_branch:
        parts.append(
            "let code_docs $= {\n"
            "    from sql`SELECT _id, doc_id, source, domain, body, clean, word_count FROM ${corpus} "
            "WHERE domain = 'code' AND word_count >= 10`\n"
            "    ast $= analyze_python_ast(code_docs.body)\n"
            "    code_quality $= score_code_quality(code_docs.ast)\n"
            "}\n"
        )

    if with_science_branch:
        parts.append(
            "let science_docs $= {\n"
            "    from sql`SELECT _id, doc_id, source, domain, clean, word_count FROM ${corpus} "
            "WHERE domain = 'science' OR domain = 'math'`\n"
            "    signals $= extract_science_signals(science_docs.clean)\n"
            "    readability $= score_readability(science_docs.clean, science_docs.word_count)\n"
            "}\n"
        )

    if with_enriched:
        parts.append(
            "let corpus_with_code $= sql`\n"
            "    SELECT corp._id, corp.doc_id, corp.source, corp.domain, corp.lang, corp.word_count, code.code_quality\n"
            "    FROM ${corpus} corp\n"
            "    LEFT JOIN ${code_docs} code ON corp._id = code._id\n"
            "`\n"
            "let enriched_corpus $= sql`\n"
            "    SELECT corp._id, corp.doc_id, corp.source, corp.domain, corp.lang, corp.word_count, corp.code_quality, sci.readability\n"
            "    FROM ${corpus_with_code} corp\n"
            "    LEFT JOIN ${science_docs} sci ON corp._id = sci._id\n"
            "`\n"
        )

    if with_train_mix:
        parts.append(
            "let train_mix $= sql`\n"
            "    SELECT _id, doc_id, source, domain, lang, word_count, code_quality, readability\n"
            "    FROM ${enriched_corpus}\n"
            "    WHERE word_count >= 15 AND (lang = 'en' OR lang = 'pl')\n"
            "`\n"
        )

    parts.append(
        "let domain_stats $= sql`\n"
        "    SELECT domain AS _id, domain, COUNT(*) AS docs, AVG(word_count) AS avg_words\n"
        "    FROM ${corpus}\n"
        "    GROUP BY domain\n"
        "`\n"
    )
    LANE.write_text("\n".join(parts), encoding="utf-8")


def _upgrade_code_quality_v2() -> None:
    src = OPS.read_text(encoding="utf-8")
    old = "    score = 0.4 + min(0.3, metrics.num_funcs * 0.15) + min(0.3, metrics.loc / 50.0)"
    new = (
        "    score = 0.35 + min(0.30, metrics.num_funcs * 0.15) + "
        "min(0.15, metrics.num_classes * 0.15) + min(0.20, metrics.loc / 60.0)"
    )
    assert old in src, "expected v1 score_code_quality in ops.py"
    OPS.write_text(src.replace(old, new, 1), encoding="utf-8")


def _restore_code_quality_v1() -> None:
    src = OPS.read_text(encoding="utf-8")
    new = (
        "    score = 0.35 + min(0.30, metrics.num_funcs * 0.15) + "
        "min(0.15, metrics.num_classes * 0.15) + min(0.20, metrics.loc / 60.0)"
    )
    old = "    score = 0.4 + min(0.3, metrics.num_funcs * 0.15) + min(0.3, metrics.loc / 50.0)"
    if new in src:
        OPS.write_text(src.replace(new, old, 1), encoding="utf-8")


def _run_step(p: fg.Project, tag: str, desc: str) -> tuple[float, Counter[str]]:
    _reset_call_log()
    t0 = time.perf_counter()
    job = p.run_lane(str(LANE), tag=tag, description=desc)
    job.wait()
    dt = time.perf_counter() - t0
    assert job.status == "succeeded", f"{tag} failed with status={job.status}"
    return dt, _read_call_counts()


def main() -> None:
    os.environ["FG_HF_CALL_LOG"] = str(CALL_LOG)
    _restore_code_quality_v1()
    if STORE.exists():
        shutil.rmtree(STORE)

    p = fg.project("hf_corpus_evo", store=str(STORE))
    lane_s = str(LANE)
    timeline: list[tuple[str, int, int, float, Counter[str]]] = []

    # ── DAY 1: 4 real HF sources ingested via 1->N `fetch_hf_dataset` op ──────
    day1 = ["hf_code_py", "hf_sciq", "hf_news", "hf_squad"]
    _write_lane()
    p.append(lane_s, "hf_sources", [_source_row(s) for s in day1])
    dt, calls = _run_step(
        p,
        "day1_v1",
        "Day 1: Fetch 4 HuggingFace datasets via 1->N fetch_hf_dataset op into corpus with baseline NLP ops.",
    )
    n_rows = p.sql(lane_s, "SELECT COUNT(*) AS n FROM corpus").to_pylist()[0]["n"]
    timeline.append(("Day 1  (4 HF sources, baseline)", len(day1), n_rows, dt, calls))

    # ── DAY 30: +3 HF sources (7 total) + filtered `code_docs` AST branch ─────
    day30 = ["hf_code_eval", "hf_math", "hf_polish"]
    _write_lane(with_code_branch=True)
    p.append(lane_s, "hf_sources", [_source_row(s) for s in day30])
    dt, calls = _run_step(
        p,
        "day30_v2",
        "Day 30: Add 3 HF datasets (HumanEval, GSM8K, Polish) and multi-step Python AST branch on code_docs.",
    )
    n_rows = p.sql(lane_s, "SELECT COUNT(*) AS n FROM corpus").to_pylist()[0]["n"]
    timeline.append(("Day 30 (+3 sources + code AST)", len(day1) + len(day30), n_rows, dt, calls))

    # ── DAY 80: +3 HF sources (10 total!) + science branch + code_quality v2 ──
    day80 = ["hf_wiki", "hf_reviews", "hf_dialog"]
    _upgrade_code_quality_v2()
    _write_lane(with_code_branch=True, with_science_branch=True, with_enriched=True)
    p.append(lane_s, "hf_sources", [_source_row(s) for s in day80])
    dt, calls = _run_step(
        p,
        "day80_v3",
        "Day 80: Scale to all 10 HF datasets via fetch_hf_dataset, add science/readability branch, upgrade score_code_quality v2, and LEFT JOIN enriched_corpus.",
    )
    n_rows = p.sql(lane_s, "SELECT COUNT(*) AS n FROM corpus").to_pylist()[0]["n"]
    timeline.append(("Day 80 (10 sources + sci + v2)", 10, n_rows, dt, calls))

    # ── DAY 180: Live data churn (+15 fresh AG News slice, add train_mix view) ─
    _write_lane(
        with_code_branch=True,
        with_science_branch=True,
        with_enriched=True,
        with_train_mix=True,
    )
    p.append(lane_s, "hf_sources", [_source_row("hf_news", offset=25, limit=15)])
    dt, calls = _run_step(
        p,
        "day180_v4",
        "Day 180: Ingest +15 fresh AG News rows via fetch_hf_dataset op and materialize train_mix view.",
    )
    n_rows = p.sql(lane_s, "SELECT COUNT(*) AS n FROM corpus").to_pylist()[0]["n"]
    timeline.append(("Day 180 (+15 news + train_mix)", 10, n_rows, dt, calls))

    # ── DAY 180b: Steady-state rerun (0 op calls across all 10 datasets) ──────
    dt, calls = _run_step(
        p,
        "day180_rerun",
        "Day 180 steady-state rerun: verify 100% cache settlement with 0 Python op invocations.",
    )
    timeline.append(("Day 180 rerun (steady-state)", 10, n_rows, dt, calls))

    print("\n=== 10-HF-DATASET CORPUS EVOLUTION (OP-BASED INGESTION) ===")
    print(f"{'Milestone':32s} | {'Src':>3s} | {'Rows':>4s} | {'Time':>6s} | Python Op Calls Executed")
    print("-" * 115)
    for label, n_src, rows, secs, c in timeline:
        summary = ", ".join(f"{k}={v}" for k, v in sorted(c.items())) if c else "0 (100% cached!)"
        print(f"{label:32s} | {n_src:3d} | {rows:4d} | {secs:5.2f}s | {summary}")

    print("\n=== LIVE SQL: domain_stats (Day 180) ===")
    for r in p.sql(lane_s, "SELECT domain, docs, ROUND(avg_words, 1) AS avg_w FROM domain_stats ORDER BY docs DESC").to_pylist():
        print(f"  {r['domain']:10s} docs={r['docs']:3d}  avg_words={r['avg_w']}")

    tm = p.sql(lane_s, "SELECT COUNT(*) AS n, COUNT(code_quality) AS with_code, COUNT(readability) AS with_sci FROM train_mix").to_pylist()[0]
    print(f"\n=== LIVE SQL: train_mix (Day 180) ===\n  rows={tm['n']}  with_code_quality={tm['with_code']}  with_readability={tm['with_sci']}")


if __name__ == "__main__":
    main()
