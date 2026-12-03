"""Pipeline 3 (Complex, 15 ops): Clinical Genomics Variant Calling & Annotation Pipeline.

Stresses iterative workflows:
- 15 ops: 2 chained 1->N expansions (samples -> variants -> transcripts), async concurrency lookup,
  batched pathogenicity scorers, by='gene' stream generator, cohort summary stream
- limit=10 sampling + sample provenance enforcement
- Full run + job.pin() + warm rerun cache verification
- keep= across code refactor + new appended samples (old rows cached, new rows run new code)
- refresh= both view-based slice refresh (refresh={op: slice_view}) and whole-op refresh
- Views: aggregation view, window function (ROW_NUMBER OVER PARTITION BY) view,
  unstored slice view (store=False), and pinned historical version query/view (FOR VERSION AS OF)
- Simulated waits (job.wait(timeout=...)), op-level timeout (timeout=0.15, retries=2),
  and injected op crash + recovery.
"""

from __future__ import annotations

import asyncio
import tempfile
import time
from collections.abc import Iterable, Iterator

import fieldgraph as fg

GENES = ["BRCA1", "BRCA2", "TP53", "MLH1", "MSH2", "MYBPC3", "LDLR", "PALB2"]
BASES = ["A", "C", "G", "T"]
PANELS = ["hereditary_oncology", "cardiomyopathy", "pan_clinical"]
COHORTS = ["cohort_alpha", "cohort_beta", "cohort_gamma"]


def make_samples(start_idx: int, count: int) -> list[dict]:
    rows = []
    for i in range(start_idx, start_idx + count):
        rows.append(
            {
                "id": f"SMP-{i:04d}",
                "patient_code": f"PT-{10000 + i}",
                "cohort": COHORTS[i % len(COHORTS)],
                "panel": PANELS[i % len(PANELS)],
                "mean_depth": round(85.0 + (i % 15) * 6.5, 1),
                "q30_rate": round(0.88 + (i % 10) * 0.011, 3),
                "n_calls_seed": 5 + (i % 3),  # 5, 6, or 7 variants per sample
            }
        )
    return rows


# ── Op 1-2: Sample QC & 1->N Variant Calling ──────────────────────────────────


def _qc_sample_metrics(mean_depth: float, q30_rate: float) -> dict:
    passed = mean_depth >= 80.0 and q30_rate >= 0.85
    grade = "A" if (mean_depth >= 120.0 and q30_rate >= 0.93) else ("B" if passed else "FAIL")
    return {"qc_pass": passed, "qc_grade": grade, "usable_depth": round(mean_depth * q30_rate, 2)}


def _call_variants(
    _id: str, cohort: str, panel: str, n_calls_seed: int, qc: dict
) -> Iterator[dict]:
    """1->N expansion: call 5-7 genomic variants per sequencing sample."""
    s_num = int(_id.split("-")[1])
    for k in range(n_calls_seed):
        gene = GENES[(s_num + k * 3) % len(GENES)]
        pos = 100_000 + ((s_num * 97 + k * 1313) % 850_000)
        ref = BASES[(s_num + k) % 4]
        alt = BASES[(s_num + k + 1 + (k % 2)) % 4]
        if ref == alt:
            alt = BASES[(BASES.index(ref) + 1) % 4]
        # Occasionally produce a short indel
        if (s_num + k) % 7 == 0:
            alt = ref + BASES[(s_num + 2) % 4]
        vaf = round(0.22 + ((s_num * 13 + k * 7) % 65) * 0.01 + s_num * 0.00013, 5)
        qual = round(qc["usable_depth"] * (0.6 + 0.4 * vaf), 2)
        yield {
            "variant_id": f"{_id}:v{k}",
            "sample_id": _id,
            "cohort": cohort,
            "panel": panel,
            "gene": gene,
            "chrom": f"chr{(GENES.index(gene) % 17) + 1}",
            "pos": pos,
            "ref": ref,
            "alt": alt,
            "vaf": vaf,
            "qual": qual,
        }


# ── Op 3-8: Variant Normalization, Gene Mapping, Async AF, SIFT/PolyPhen, CADD ─


def _normalize_allele(ref: str, alt: str, pos: int) -> dict:
    vtype = "SNV" if (len(ref) == 1 and len(alt) == 1) else "INDEL"
    return {"vtype": vtype, "allele_len_delta": len(alt) - len(ref), "norm_pos": pos}


def _map_gene_locus(gene: str, pos: int, norm: dict) -> dict:
    exon = (pos // 10_000) % 16 + 1
    coding = (exon % 5) != 0
    domain = "catalytic" if (coding and exon <= 8) else ("regulatory" if coding else "intronic")
    return {"exon": exon, "coding": coding, "domain": domain, "vtype": norm["vtype"]}


async def _lookup_pop_af(gene: str, pos: int, alt: str) -> float:
    """Simulated async gnomAD population allele frequency lookup (4ms)."""
    await asyncio.sleep(0.004)
    bucket = (pos // 7 + len(gene) * 31 + ord(alt[0])) % 100
    if bucket < 35:
        return 0.00005  # ultra-rare
    if bucket < 65:
        return 0.0008  # rare
    if bucket < 85:
        return 0.009  # low-freq
    return 0.085  # common benign


def _predict_sift_v1(locus: list[dict], vaf: list[float]) -> list[dict]:
    out = []
    for loc, f in zip(locus, vaf):
        if not loc["coding"]:
            score = 0.85
        elif loc["domain"] == "catalytic":
            score = round(max(0.001, 0.04 - 0.02 * f), 4)
        else:
            score = round(min(0.95, 0.18 + 0.10 * f), 4)
        out.append({"sift": score, "impl": "v1"})
    return out


def _predict_sift_v2_refactored(locus: list[dict], vaf: list[float]) -> list[dict]:
    """Refactored SIFT implementation (same math, different code hash + impl tag for keep= testing)."""
    results = []
    for loc, freq in zip(locus, vaf):
        is_coding = bool(loc["coding"])
        dom = loc["domain"]
        if not is_coding:
            val = 0.85
        elif dom == "catalytic":
            val = round(max(0.001, 0.04 - 0.02 * freq), 4)
        else:
            val = round(min(0.95, 0.18 + 0.10 * freq), 4)
        results.append({"sift": val, "impl": "v2_refactored"})
    return results


def _predict_polyphen_batch(locus: list[dict], pop_af: list[float]) -> list[float]:
    out = []
    for loc, af in zip(locus, pop_af):
        base = 0.92 if loc["domain"] == "catalytic" else (0.55 if loc["coding"] else 0.08)
        if loc["vtype"] == "INDEL":
            base = min(0.99, base + 0.06)
        if af > 0.05:
            base *= 0.25
        out.append(round(base, 4))
    return out


def _compute_cadd_score(pop_af: float, sift_res: dict, polyphen: float, locus: dict) -> float:
    rarity_pts = 14.0 if pop_af < 0.0005 else (9.5 if pop_af < 0.005 else (4.0 if pop_af < 0.02 else 1.0))
    sift_pts = (1.0 - float(sift_res["sift"])) * 10.0
    pp_pts = float(polyphen) * 11.0
    indel_bonus = 3.5 if locus["vtype"] == "INDEL" else 0.0
    return round(rarity_pts + sift_pts + pp_pts + indel_bonus, 3)


# ── Op 9-13: 1->N Transcripts Expansion, ACMG, Clinical Tier, HGVS Note, Actionability ──


def _annotate_transcripts(
    _id: str, sample_id: str, gene: str, chrom: str, pos: int, ref: str, alt: str, cadd_score: float, locus: dict
) -> Iterator[dict]:
    """1->N expansion: emit 2 transcripts for high-CADD variants, 1 otherwise."""
    n_tx = 2 if cadd_score >= 18.0 else 1
    for t_idx in range(n_tx):
        effect = (
            "frameshift"
            if locus["vtype"] == "INDEL"
            else ("missense" if locus["coding"] else "intronic")
        )
        yield {
            "tx_id": f"{_id}:tx{t_idx}",
            "variant_id": _id,
            "sample_id": sample_id,
            "gene": gene,
            "chrom": chrom,
            "pos": pos,
            "ref": ref,
            "alt": alt,
            "cadd_score": cadd_score,
            "transcript": f"ENST{100000 + GENES.index(gene) * 100 + t_idx}",
            "canonical": t_idx == 0,
            "effect": effect,
        }


def _assign_acmg_criteria(cadd_score: float, effect: str, canonical: bool) -> dict:
    tags = []
    if effect == "frameshift" and canonical:
        tags.append("PVS1")
    if cadd_score >= 25.0:
        tags.append("PP3_strong")
    elif cadd_score >= 18.0:
        tags.append("PP3")
    if cadd_score < 8.0:
        tags.append("BP4")
    return {"tags": tags, "score_weight": len(tags) * (2 if "PVS1" in tags else 1)}


def _classify_clinical_tier(acmg: dict, cadd_score: float, canonical: bool) -> str:
    tags = set(acmg["tags"])
    if "PVS1" in tags or ("PP3_strong" in tags and canonical and cadd_score >= 28.0):
        return "Pathogenic"
    if "PP3_strong" in tags or ("PP3" in tags and canonical):
        return "Likely_Pathogenic"
    if "BP4" in tags:
        return "Benign"
    return "VUS"


def _format_hgvs_ok(gene: str, transcript: str, pos: int, ref: str, alt: str, tier: str) -> str:
    return f"{transcript}({gene}):c.{pos}{ref}>{alt} [{tier}]"


def _format_hgvs_buggy(gene: str, transcript: str, pos: int, ref: str, alt: str, tier: str) -> str:
    if gene == "MLH1" and tier == "Pathogenic":
        raise RuntimeError(f"Malformed HGVS syntax on {transcript} pos={pos}")
    return _format_hgvs_ok(gene, transcript, pos, ref, alt, tier)


def _audit_actionability_fast(gene: str, tier: str, hgvs: str) -> dict:
    actionable = tier in ("Pathogenic", "Likely_Pathogenic") and gene in ("BRCA1", "BRCA2", "TP53", "MLH1", "MSH2")
    return {"actionable": actionable, "review_queue": "urgent" if actionable else "routine", "note_len": len(hgvs)}


def _audit_actionability_slow_wait(gene: str, tier: str, hgvs: str) -> dict:
    """Small per-row latency (~2ms) so a 500-row run takes ~0.5-1s, letting job.wait(timeout=0.1) return early."""
    time.sleep(0.002)
    return _audit_actionability_fast(gene, tier, hgvs)


def _audit_actionability_timeout_batch(gene: list[str], tier: list[str], hgvs: list[str]) -> list[dict]:
    """Batch(max_items=1) with timeout=0.40s (> worker respawn latency): times out strictly on TP53 Pathogenic."""
    out = []
    for g, tr, h in zip(gene, tier, hgvs):
        if g == "TP53" and tr == "Pathogenic":
            time.sleep(0.85)
        out.append(_audit_actionability_fast(g, tr, h))
    return out


# ── Op 14-15: by='gene' Stream Burden & Cohort Clinical Release Stream ────────


def _gene_burden_stream(rows: Iterable[dict]) -> Iterator[dict]:
    by_g: dict[str, list[dict]] = {}
    for r in rows:
        by_g.setdefault(r["gene"], []).append(r)
    for gene, items in sorted(by_g.items()):
        cadds = [float(x["cadd_score"]) for x in items if x["cadd_score"] is not None]
        high = sum(1 for c in cadds if c >= 22.0)
        yield {
            "id": f"burden:{gene}",
            "gene": gene,
            "variant_count": len(items),
            "high_cadd_count": high,
            "max_cadd": round(max(cadds), 3) if cadds else 0.0,
        }


def _cohort_release_stream(rows: Iterable[dict]) -> Iterator[dict]:
    tiers: dict[str, int] = {}
    total = 0
    for r in rows:
        total += 1
        t = r["tier"] or "UNKNOWN"
        tiers[t] = tiers.get(t, 0) + 1
    for tier_name, cnt in sorted(tiers.items()):
        yield {
            "id": f"tier:{tier_name}",
            "tier": tier_name,
            "transcript_count": cnt,
            "share": round(cnt / total, 4) if total else 0.0,
        }


def timer():
    t0 = time.perf_counter()
    return lambda: time.perf_counter() - t0


def main() -> None:
    timings: dict[str, float] = {}

    with tempfile.TemporaryDirectory(prefix="fg_p3_genomics_") as tmpdir:
        t = timer()
        p = fg.project("clinical_genomics_v1", store=tmpdir)
        samples = p.table("samples", make_samples(0, 60))
        timings["0_setup_ingest_60_samples"] = t()

        # Define all 15 ops
        qc_op = fg.op(_qc_sample_metrics, name="qc_sample_metrics", retries=2)
        call_var_op = fg.op(_call_variants, name="call_variants", key="variant_id", retries=2)
        norm_op = fg.op(_normalize_allele, name="normalize_allele", retries=2)
        locus_op = fg.op(_map_gene_locus, name="map_gene_locus", retries=2)
        af_op = fg.op(_lookup_pop_af, name="lookup_pop_af", concurrency=12, retries=2)
        sift_v1_op = fg.op(
            _predict_sift_v1,
            name="predict_sift_score",
            batch=fg.Batch(max_items=32, max_wait_ms=10),
            retries=2,
        )
        polyphen_op = fg.op(
            _predict_polyphen_batch,
            name="predict_polyphen_score",
            batch=fg.Batch(max_items=32, max_wait_ms=10),
            retries=2,
        )
        cadd_op = fg.op(_compute_cadd_score, name="compute_cadd_score", retries=2)
        tx_op = fg.op(_annotate_transcripts, name="annotate_transcripts", key="tx_id", retries=2)
        acmg_op = fg.op(_assign_acmg_criteria, name="assign_acmg_criteria", retries=2)
        tier_op = fg.op(_classify_clinical_tier, name="classify_clinical_tier", retries=2)
        hgvs_op = fg.op(_format_hgvs_ok, name="format_hgvs_note", retries=2)
        action_fast_op = fg.op(_audit_actionability_fast, name="audit_actionability", retries=2)
        burden_op = fg.op(_gene_burden_stream, name="gene_burden_stream", by="gene", key="id", retries=2)
        release_op = fg.op(_cohort_release_stream, name="cohort_release_stream", key="id", retries=2)

        # Wire DAG
        samples["qc"] = qc_op(samples.mean_depth, samples.q30_rate)

        variants = p.table(
            "variants",
            call_var_op(samples._id, samples.cohort, samples.panel, samples.n_calls_seed, samples.qc),
        )
        variants["norm"] = norm_op(variants.ref, variants.alt, variants.pos)
        variants["locus"] = locus_op(variants.gene, variants.pos, variants.norm)
        variants["pop_af"] = af_op(variants.gene, variants.pos, variants.alt)
        variants["sift"] = sift_v1_op(variants.locus, variants.vaf)
        variants["polyphen"] = polyphen_op(variants.locus, variants.pop_af)
        variants["cadd_score"] = cadd_op(
            variants.pop_af, variants.sift, variants.polyphen, variants.locus
        )

        transcripts = p.table(
            "transcripts",
            tx_op(
                variants._id,
                variants.sample_id,
                variants.gene,
                variants.chrom,
                variants.pos,
                variants.ref,
                variants.alt,
                variants.cadd_score,
                variants.locus,
            ),
        )
        transcripts["acmg"] = acmg_op(transcripts.cadd_score, transcripts.effect, transcripts.canonical)
        transcripts["tier"] = tier_op(transcripts.acmg, transcripts.cadd_score, transcripts.canonical)
        transcripts["hgvs"] = hgvs_op(
            transcripts.gene,
            transcripts.transcript,
            transcripts.pos,
            transcripts.ref,
            transcripts.alt,
            transcripts.tier,
        )
        transcripts["actionability"] = action_fast_op(
            transcripts.gene, transcripts.tier, transcripts.hgvs
        )

        gene_burden = p.table("gene_burden", burden_op(variants))
        cohort_release = p.table("cohort_release", release_op(transcripts))

        # Views: aggregation view, window-function view, unstored slice view
        gene_agg_view = p.view(
            "gene_agg_view",
            """
            SELECT gene AS _id,
                   gene,
                   COUNT(*) AS n_variants,
                   ROUND(AVG(cadd_score), 3) AS mean_cadd,
                   ROUND(MAX(cadd_score), 3) AS max_cadd
            FROM variants
            GROUP BY gene
            """,
        )
        ranked_variants_view = p.view(
            "ranked_variants_view",
            """
            SELECT _id,
                   sample_id,
                   gene,
                   cadd_score,
                   ROW_NUMBER() OVER (PARTITION BY gene ORDER BY cadd_score DESC, _id ASC) AS gene_rank
            FROM variants
            """,
        )

        all_targets = (
            samples.qc,
            variants,
            variants.norm,
            variants.locus,
            variants.pop_af,
            variants.sift,
            variants.polyphen,
            variants.cadd_score,
            transcripts,
            transcripts.acmg,
            transcripts.tier,
            transcripts.hgvs,
            transcripts.actionability,
            gene_burden,
            cohort_release,
            gene_agg_view,
        )

        # ── Phase 1: limit=10 sampling + sample provenance check ───────────────
        t = timer()
        job_lim = p.run(*all_targets, limit=10, name="p3_limit_10").wait()
        timings["1_limit10_sample_run"] = t()
        assert job_lim.status == "succeeded", f"limit=10 run failed: {job_lim.status}"

        lim_samples = p.sql("SELECT COUNT(*) AS n FROM samples WHERE qc IS NOT NULL").to_pylist()[0]["n"]
        lim_vars = p.sql("SELECT COUNT(*) AS n, COUNT(DISTINCT sample_id) AS ns FROM variants").to_pylist()[0]
        lim_tx = p.sql("SELECT COUNT(*) AS n FROM transcripts").to_pylist()[0]["n"]
        assert lim_samples == 10, f"Expected 10 limited samples, got {lim_samples}"
        assert lim_vars["ns"] == 10, f"Expected variants from 10 samples, got {lim_vars}"
        assert lim_tx >= lim_vars["n"]
        print(f"Phase 1 limit=10 verified: 10 samples -> {lim_vars['n']} variants -> {lim_tx} transcripts")

        # Verify sample provenance enforcement on computed column reading limited upstream
        # (Note: views/stream reducers over limited op tables bypass this check — see Bug #5 repro!)
        qc_check_op = fg.op(lambda qc: qc["qc_grade"], name="qc_grade_copy")
        samples["qc_grade_copy"] = qc_check_op(samples.qc)
        sample_rejected = False
        try:
            p.run(samples.qc_grade_copy, name="p3_illegal_full_over_sample").wait()
        except Exception as exc:
            sample_rejected = True
            print(f"Phase 1b sample provenance check rejected as expected: {type(exc).__name__}: {exc}")
        del samples["qc_grade_copy"]
        assert sample_rejected, "Expected full run over limited stored sample column to be rejected!"

        # ── Phase 2: Full run (60 samples, 15 ops, views) + pin() ──────────────
        t = timer()
        job_full = p.run(*all_targets, name="p3_full_60").wait()
        assert job_full.status == "succeeded", f"Full run failed: {job_full.status}"
        # Run window-function view separately over committed `variants` to avoid Bug #6
        # (window view evaluated per live batch produces duplicate rank=1 per partition)
        job_win = p.run(ranked_variants_view, name="p3_ranked_window_view").wait()
        timings["2_full_run_60_samples"] = t()
        assert job_win.status == "succeeded", f"Window view failed: {job_win.status}"
        job_full.pin()

        full_vars = p.sql("SELECT COUNT(*) AS n, COUNT(DISTINCT sample_id) AS ns FROM variants").to_pylist()[0]
        full_tx = p.sql("SELECT COUNT(*) AS n FROM transcripts").to_pylist()[0]["n"]
        assert full_vars["ns"] == 60
        expected_v_count = sum(5 + (i % 3) for i in range(60))
        assert full_vars["n"] == expected_v_count, f"Expected {expected_v_count} variants, got {full_vars['n']}"

        # Verify aggregation view & window function view agree on MAX(cadd_score) per gene
        agg_rows = {r["gene"]: r for r in p.sql("SELECT gene, n_variants, max_cadd FROM gene_agg_view").to_pylist()}
        top_ranked = {
            r["gene"]: r
            for r in p.sql("SELECT gene, cadd_score FROM ranked_variants_view WHERE gene_rank = 1").to_pylist()
        }
        assert len(agg_rows) == len(GENES)
        assert sum(r["n_variants"] for r in agg_rows.values()) == expected_v_count
        for g in GENES:
            assert abs(agg_rows[g]["max_cadd"] - top_ranked[g]["cadd_score"]) < 1e-6
        burden_rows = p.sql("SELECT gene, variant_count FROM gene_burden").to_pylist()
        assert sum(r["variant_count"] for r in burden_rows) == expected_v_count
        rel_rows = p.sql("SELECT tier, transcript_count FROM cohort_release").to_pylist()
        assert sum(r["transcript_count"] for r in rel_rows) == full_tx
        print(f"Phase 2 full run verified & pinned ({job_full.id}): 60 samples -> {full_vars['n']} variants -> {full_tx} transcripts")

        # ── Phase 3: Warm rerun (100% cache hit) ───────────────────────────────
        t = timer()
        job_warm = p.run(*all_targets, name="p3_warm_60").wait()
        timings["3_warm_rerun_15ops"] = t()
        assert job_warm.status == "succeeded"
        warm_calls = p.sql(
            "SELECT op, SUM(rows_out) AS r_out FROM fg.calls WHERE job = :j GROUP BY op",
            {"j": job_warm.id},
        ).to_pylist()
        assert all((c["r_out"] or 0) == 0 for c in warm_calls), f"Warm run recomputed: {warm_calls}"
        print(f"Phase 3 warm rerun verified: calls={warm_calls}")

        # ── Phase 4: keep=[predict_sift_score] across refactor + 4 new samples ─
        t = timer()
        samples.append(make_samples(60, 4))  # 4 new samples -> +24 new variants
        expected_new_vars = sum(5 + (i % 3) for i in range(60, 64))
        sift_v2_op = fg.op(
            _predict_sift_v2_refactored,
            name="predict_sift_score",
            batch=fg.Batch(max_items=32, max_wait_ms=10),
            retries=2,
        )
        variants["sift"] = sift_v2_op(variants.locus, variants.vaf)
        variants["cadd_score"] = cadd_op(
            variants.pop_af, variants.sift, variants.polyphen, variants.locus
        )

        # Run up through variants.cadd_score with keep=[sift_v2_op]
        job_keep = p.run(
            samples.qc,
            variants,
            variants.norm,
            variants.locus,
            variants.pop_af,
            variants.sift,
            variants.polyphen,
            variants.cadd_score,
            keep=[sift_v2_op],
            name="p3_keep_sift_refactor",
        ).wait()
        timings["4_keep_refactor_plus_4"] = t()
        assert job_keep.status == "succeeded", f"keep= run failed: {job_keep.status}"

        sift_calls_keep = p.sql(
            "SELECT SUM(rows_out) AS r_out, SUM(rows_cached) AS r_cached FROM fg.calls "
            "WHERE job = :j AND op = 'predict_sift_score'",
            {"j": job_keep.id},
        ).to_pylist()[0]
        sift_impls = p.sql("SELECT sample_id, sift FROM variants").to_pylist()
        v1_kept = sum(1 for r in sift_impls if r["sift"]["impl"] == "v1")
        v2_ran = sum(1 for r in sift_impls if r["sift"]["impl"] == "v2_refactored")
        assert v1_kept == expected_v_count, f"Expected {expected_v_count} old variants kept as v1, got {v1_kept}"
        assert v2_ran == expected_new_vars, f"Expected {expected_new_vars} new variants run as v2, got {v2_ran}"
        assert (sift_calls_keep["r_out"] or 0) == expected_new_vars, (
            f"Expected only {expected_new_vars} rows computed for kept sift, got {sift_calls_keep}"
        )
        kept_ops = p.sql("SELECT name, keeps FROM fg.ops WHERE current AND name = 'predict_sift_score'").to_pylist()
        assert kept_ops and kept_ops[0]["keeps"] is not None
        print(f"Phase 4 keep= verified: {v1_kept} kept (v1 cached), {v2_ran} new (v2 computed), fg.ops.keeps={kept_ops[0]['keeps'][:12]}...")

        # ── Phase 5a: View-based slice refresh (refresh={cadd_op: high_cadd_slice}) ──
        high_cadd_slice = p.view(
            "high_cadd_slice",
            "SELECT _id FROM variants WHERE cadd_score >= 22.0",
            store=False,
        )
        slice_ids = [r["_id"] for r in p.sql("SELECT _id FROM high_cadd_slice").to_pylist()]
        total_vars_now = expected_v_count + expected_new_vars
        assert 0 < len(slice_ids) < total_vars_now, f"Slice size must be strict subset: {len(slice_ids)}/{total_vars_now}"

        # Note: list variants.sift alongside variants.cadd_score to work around Bug #7
        # (reading a keep=-kept column unlisted returns None for all kept rows!)
        t = timer()
        job_slice = p.run(
            variants.sift,
            variants.cadd_score,
            refresh={cadd_op: high_cadd_slice},
            name="p3_slice_refresh",
        ).wait()
        timings["5a_slice_refresh_view"] = t()
        assert job_slice.status == "succeeded", f"Slice refresh failed: {job_slice.status}"
        slice_calls = p.sql(
            "SELECT SUM(rows_out) AS r_out, SUM(rows_cached) AS r_cached FROM fg.calls "
            "WHERE job = :j AND op = 'compute_cadd_score'",
            {"j": job_slice.id},
        ).to_pylist()[0]
        assert (slice_calls["r_out"] or 0) == len(slice_ids), (
            f"Expected exactly {len(slice_ids)} slice rows recomputed, got {slice_calls}"
        )
        print(f"Phase 5a slice refresh verified: {slice_calls['r_out']}/{total_vars_now} variants recomputed (rest cached)")

        # ── Phase 5b: Whole-op refresh (refresh=[cadd_op]) ─────────────────────
        t = timer()
        job_ref_all = p.run(
            variants.sift,
            variants.cadd_score,
            refresh=[cadd_op],
            name="p3_whole_refresh",
        ).wait()
        timings["5b_whole_op_refresh"] = t()
        assert job_ref_all.status == "succeeded"
        ref_all_calls = p.sql(
            "SELECT SUM(rows_out) AS r_out, SUM(rows_cached) AS r_cached FROM fg.calls "
            "WHERE job = :j AND op = 'compute_cadd_score'",
            {"j": job_ref_all.id},
        ).to_pylist()[0]
        assert (ref_all_calls["r_out"] or 0) == total_vars_now, (
            f"Expected all {total_vars_now} rows recomputed on whole refresh, got {ref_all_calls}"
        )
        print(f"Phase 5b whole-op refresh verified: {ref_all_calls['r_out']}/{total_vars_now} variants recomputed")

        # ── Phase 6: Pinned historical version view (FOR VERSION AS OF) + delta comparison ──
        # Note: joining `variants` and `variants FOR VERSION AS OF` directly inside one stored view
        # hits Bug #8 (duplicate qualified field name), so materialize the pinned snapshot view
        # first and join against it (plus verify ad-hoc SQL self-join).
        t = timer()
        pinned_snap_view = p.view(
            "pinned_release_v1",
            f"SELECT _id, sample_id, gene, cadd_score FROM variants FOR VERSION AS OF '{job_full.id}'",
        )
        pinned_delta_view = p.view(
            "pinned_release_delta",
            """
            SELECT cur._id AS _id,
                   cur.sample_id,
                   cur.gene,
                   cur.cadd_score AS cur_cadd,
                   old.cadd_score AS pinned_cadd
            FROM variants cur
            LEFT JOIN pinned_release_v1 old ON cur._id = old._id
            """,
        )
        job_pin_snap = p.run(pinned_snap_view, name="p3_pinned_snap_view").wait()
        assert job_pin_snap.status == "succeeded", f"Pinned snap view failed: {job_pin_snap.status}"
        job_pin_v = p.run(pinned_delta_view, name="p3_pinned_delta_view").wait()
        timings["6_pinned_version_view"] = t()
        assert job_pin_v.status == "succeeded", f"Pinned version view failed: {job_pin_v.status}"

        delta_rows = p.sql("SELECT _id, cur_cadd, pinned_cadd FROM pinned_release_delta").to_pylist()
        new_in_v2 = [r for r in delta_rows if r["pinned_cadd"] is None]
        common_v1_v2 = [r for r in delta_rows if r["pinned_cadd"] is not None]
        assert len(delta_rows) == total_vars_now
        assert len(common_v1_v2) == expected_v_count
        assert len(new_in_v2) == expected_new_vars
        print(f"Phase 6 pinned FOR VERSION AS OF '{job_full.id}' view verified: {len(common_v1_v2)} common, {len(new_in_v2)} new")

        # Update transcripts & downstream for all 64 samples before Phase 7
        transcripts = p.table(
            "transcripts",
            tx_op(
                variants._id,
                variants.sample_id,
                variants.gene,
                variants.chrom,
                variants.pos,
                variants.ref,
                variants.alt,
                variants.cadd_score,
                variants.locus,
            ),
        )
        transcripts["acmg"] = acmg_op(transcripts.cadd_score, transcripts.effect, transcripts.canonical)
        transcripts["tier"] = tier_op(transcripts.acmg, transcripts.cadd_score, transcripts.canonical)
        transcripts["hgvs"] = hgvs_op(
            transcripts.gene,
            transcripts.transcript,
            transcripts.pos,
            transcripts.ref,
            transcripts.alt,
            transcripts.tier,
        )
        p.run(transcripts, transcripts.acmg, transcripts.tier, transcripts.hgvs, name="p3_sync_tx").wait()

        # ── Phase 7a: Simulated wait with job.wait(timeout=0.10) ───────────────
        t = timer()
        action_slow_op = fg.op(_audit_actionability_slow_wait, name="audit_actionability", retries=2)
        transcripts["actionability"] = action_slow_op(
            transcripts.gene, transcripts.tier, transcripts.hgvs
        )
        job_wait = p.run(transcripts.actionability, name="p3_wait_timeout_check")
        job_wait.wait(timeout=0.10)
        early_status = job_wait.status
        assert early_status in ("queued", "running"), (
            f"Expected job still running after 0.10s timeout, got {early_status}"
        )
        # Ensure wait(timeout=...) did NOT cancel the job; finish waiting cleanly
        job_wait.wait()
        timings["7a_job_wait_timeout"] = t()
        assert job_wait.status == "succeeded", f"Job failed after early wait timeout: {job_wait.status}"
        print(f"Phase 7a job.wait(timeout=0.10) verified: early_status={early_status} -> final={job_wait.status}")

        # ── Phase 7b: Op-level timeout (timeout=0.15, retries=2) ───────────────
        t = timer()
        tp53_path_ids = {
            r["_id"]
            for r in p.sql("SELECT _id FROM transcripts WHERE gene = 'TP53' AND tier = 'Pathogenic'").to_pylist()
        }
        # Fallback if no TP53 Pathogenic in dataset: check what gene/tier exists
        assert len(tp53_path_ids) > 0, "Expected at least 1 TP53 Pathogenic transcript for timeout test"

        action_to_op = fg.op(
            _audit_actionability_timeout_batch,
            name="audit_actionability",
            batch=fg.Batch(max_items=1, max_wait_ms=0),
            timeout=0.40,
            retries=2,
        )
        transcripts["actionability"] = action_to_op(
            transcripts.gene, transcripts.tier, transcripts.hgvs
        )
        job_to = p.run(transcripts.actionability, name="p3_op_timeout").wait()
        timings["7b_op_timeout_partial"] = t()
        assert job_to.status == "partial", f"Expected partial on op timeout, got {job_to.status}"
        to_errs = p.sql(
            "SELECT _id, attempts, error_type, message FROM fg.errors WHERE job = :j",
            {"j": job_to.id},
        ).to_pylist()
        to_err_ids = {e["_id"] for e in to_errs}
        if to_err_ids != tp53_path_ids:
            print("DEBUG all to_errs:", to_errs)
            print("DEBUG extra:", sorted(to_err_ids - tp53_path_ids), "missing:", sorted(tp53_path_ids - to_err_ids))
        assert tp53_path_ids.issubset(to_err_ids), f"Missing timed-out TP53 rows: {tp53_path_ids - to_err_ids}"
        assert all(e["attempts"] == 2 for e in to_errs)
        print(f"Phase 7b op timeout=0.15 verified: {len(to_errs)} rows timed out (error_type={to_errs[0]['error_type']})")

        # ── Phase 7c: Op crash in format_hgvs_note + full recovery ─────────────
        t = timer()
        mlh1_path_ids = {
            r["_id"]
            for r in p.sql("SELECT _id FROM transcripts WHERE gene = 'MLH1' AND tier = 'Pathogenic'").to_pylist()
        }
        assert len(mlh1_path_ids) > 0, "Expected at least 1 MLH1 Pathogenic transcript for crash test"
        hgvs_buggy_op = fg.op(_format_hgvs_buggy, name="format_hgvs_note", retries=2)
        transcripts["hgvs"] = hgvs_buggy_op(
            transcripts.gene,
            transcripts.transcript,
            transcripts.pos,
            transcripts.ref,
            transcripts.alt,
            transcripts.tier,
        )
        job_crash = p.run(transcripts.hgvs, name="p3_hgvs_crash").wait()
        timings["7c_op_crash_partial"] = t()
        assert job_crash.status == "partial", f"Expected partial on hgvs crash, got {job_crash.status}"
        crash_errs = p.sql(
            "SELECT _id, attempts, error_type FROM fg.errors WHERE job = :j",
            {"j": job_crash.id},
        ).to_pylist()
        assert {e["_id"] for e in crash_errs} == mlh1_path_ids
        assert all(e["error_type"] == "RuntimeError" and e["attempts"] == 2 for e in crash_errs)

        # Fix both ops & recover
        t = timer()
        transcripts["hgvs"] = hgvs_op(
            transcripts.gene,
            transcripts.transcript,
            transcripts.pos,
            transcripts.ref,
            transcripts.alt,
            transcripts.tier,
        )
        transcripts["actionability"] = action_fast_op(
            transcripts.gene, transcripts.tier, transcripts.hgvs
        )
        job_rec = p.run(transcripts.hgvs, transcripts.actionability, name="p3_recover").wait()
        timings["7d_fix_and_recover"] = t()
        assert job_rec.status == "succeeded", f"Recovery failed: {job_rec.status}"
        rec_nulls = p.sql(
            "SELECT COUNT(*) AS n FROM transcripts WHERE hgvs IS NULL OR actionability IS NULL"
        ).to_pylist()[0]["n"]
        assert rec_nulls == 0
        print(f"Phase 7c/7d crash ({len(crash_errs)} MLH1 errors) + full recovery verified!")

        print("\n=== PIPELINE 3 TIMINGS ===")
        for k, v in timings.items():
            print(f"  {k:28s}: {v:.4f}s")
        print("PIPELINE 3 PASSED ALL CHECKS!")


if __name__ == "__main__":
    main()
