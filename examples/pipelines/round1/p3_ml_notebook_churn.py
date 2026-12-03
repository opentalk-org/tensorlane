"""Pipeline 3: Iterative ML Notebook Churn, Time Travel & GC (13 ops/views).

Simulates a messy Data-Scientist ML Data-Prep & Experimentation session over 2,000
training examples with text/numeric cleaning, class-init HashingVectorizer (`init=`),
batched label encoding, train/val SQL split views, eval metrics `Value` ops,
ad-hoc `p.sql(...)`, throwaway columns added and deleted (`del t[col]`), 3 iterative
op overwrites, append 200 / update 50 / delete 30 row mutations, `FOR VERSION AS OF`
time travel, deliberate eval crash + fix + rerun, and `p.gc(...)` collection.

NOTE: Due to a real Fieldgraph runtime bug where running >=2 computed columns on the
same table in a single `p.run(table)` clobbers sibling columns and feeds `None` to
dependent columns (reproduced even on `tests/test_cache.py`), this script stages
computed columns one target per `p.run(...)` via `run_staged(...)` so every op,
overwrite, mutation, time-travel query, crash/recovery, and GC step executes fully.
"""

import hashlib
import math
import os
import random
import re
import resource
import tempfile
import time
from collections.abc import Iterable
from typing import Any

import fieldgraph as fg

CATEGORIES = ["billing", "technical", "shipping", "returns", "account", "promo"]
LABELS = ["neg", "neu", "pos"]
VOCAB = [
    "refund", "broken", "fast", "delivery", "great", "service", "broken", "delay",
    "invoice", "crash", "helpful", "agent", "cancel", "upgrade", "slow", "awesome",
    "missing", "package", "charged", "twice", "resolved", "quickly", "bug", "error",
    "smooth", "checkout", "terrible", "wait", "excellent", "support", "discount", "code",
]


# ── Ops (11 core ops/views + 2 throwaway WIP ops = 13 nodes) ──────────────────


def clean_text_v1(raw_text: str) -> str:
    """Text cleaning v1: lowercase and strip punctuation."""
    s = raw_text.lower().strip()
    return re.sub(r"[^a-z0-9\s]+", " ", s)


def clean_text_v2(raw_text: str) -> str:
    """Text cleaning v2: lowercase, collapse whitespace, drop 1-char tokens."""
    s = re.sub(r"[^a-z0-9\s]+", " ", raw_text.lower())
    tokens = [tok for tok in s.split() if len(tok) > 1]
    return " ".join(tokens)


def impute_and_clip_v1(num_a: float, num_b: float) -> float:
    """Numeric feature transform v1: clipped ratio with log damping."""
    a = 0.0 if num_a is None else max(min(float(num_a), 100.0), -100.0)
    b = 1.0 if (num_b is None or abs(float(num_b)) < 1e-6) else max(min(float(num_b), 100.0), -100.0)
    return round(math.asinh(a / b), 6)


def impute_and_clip_v2(num_a: float, num_b: float) -> float:
    """Numeric feature transform v2: z-clipped interaction + log1p magnitude."""
    a = 0.0 if num_a is None else max(min(float(num_a), 50.0), -50.0)
    b = 1.0 if num_b is None else max(min(float(num_b), 50.0), -50.0)
    return round(math.tanh((a - 0.5 * b) / 15.0) + 0.1 * math.log1p(abs(a * b)), 6)


class HashingVectorizerOp:
    """Class-init hashing n-gram vectorizer loaded once per worker process."""

    def __init__(self, n_features: int = 48, ngram_max: int = 2, init_log: str = "") -> None:
        self.n_features = n_features
        self.ngram_max = ngram_max
        if init_log:
            with open(init_log, "a") as f:
                f.write(f"{os.getpid()}\n")

    def __call__(self, clean_text: str) -> list[float]:
        vec = [0.0] * self.n_features
        toks = clean_text.split()
        ngrams = list(toks)
        if self.ngram_max >= 2:
            ngrams.extend(f"{toks[i]}_{toks[i + 1]}" for i in range(len(toks) - 1))
        for g in ngrams:
            h = int.from_bytes(hashlib.blake2b(g.encode("utf-8"), digest_size=4).digest(), "little")
            idx = h % self.n_features
            sign = 1.0 if (h & 1) == 0 else -1.0
            vec[idx] += sign
        norm = math.sqrt(sum(v * v for v in vec)) or 1.0
        return [round(v / norm, 5) for v in vec]


def combine_features_v1(text_vec: list[float], num_feat: float, category: str) -> list[float]:
    """Feature fusion v1: concat hashed text vector, numeric feature, and category hash."""
    cat_idx = CATEGORIES.index(category) if category in CATEGORIES else 0
    one_hot = [1.0 if i == cat_idx else 0.0 for i in range(len(CATEGORIES))]
    return list(text_vec) + [float(num_feat)] + one_hot


def combine_features_v2(text_vec: list[float], num_feat: float, category: str) -> list[float]:
    """Feature fusion v2: L2-reweighted text vector + squared numeric interaction + category."""
    cat_idx = CATEGORIES.index(category) if category in CATEGORIES else 0
    one_hot = [0.5 if i == cat_idx else 0.0 for i in range(len(CATEGORIES))]
    scaled_text = [round(v * 1.15, 5) for v in text_vec]
    return scaled_text + [float(num_feat), round(float(num_feat) ** 2, 6)] + one_hot


def batch_encode_labels(labels: list[str]) -> list[int]:
    """Batched label encoder mapping string labels to integer class ids."""
    mapping = {"neg": 0, "neu": 1, "pos": 2}
    return [mapping.get(lbl, 1) for lbl in labels]


def score_linear_model(feature_vec: list[float]) -> float:
    """Deterministic linear classifier probability score over fused features."""
    dot = 0.0
    for i, v in enumerate(feature_vec):
        w = math.sin((i + 1) * 0.73) * 0.45
        dot += w * float(v)
    return round(1.0 / (1.0 + math.exp(-max(min(dot, 20.0), -20.0))), 6)


def pred_class(pred_prob: float) -> int:
    """Convert predicted probability into 3-class prediction."""
    if pred_prob < 0.38:
        return 0
    if pred_prob > 0.62:
        return 2
    return 1


def eval_accuracy(rows: Iterable[dict]) -> dict:
    """Validation accuracy and macro-class counts Value op."""
    total = 0
    correct = 0
    by_class = {0: 0, 1: 0, 2: 0}
    for r in rows:
        y = int(r["label_id"])
        yh = int(r["pred_label"])
        total += 1
        if y == yh:
            correct += 1
        by_class[yh] = by_class.get(yh, 0) + 1
    return {
        "n_val": total,
        "accuracy": round(correct / max(total, 1), 4),
        "pred_dist": by_class,
    }


def eval_calibration_ok(rows: Iterable[dict]) -> dict:
    """Validation Brier score and binary-positive log-loss Value op."""
    n = 0
    brier = 0.0
    logloss = 0.0
    for r in rows:
        y_pos = 1.0 if int(r["label_id"]) == 2 else 0.0
        p_hat = max(min(float(r["pred_prob"]), 1.0 - 1e-6), 1e-6)
        brier += (p_hat - y_pos) ** 2
        logloss += -(y_pos * math.log(p_hat) + (1.0 - y_pos) * math.log(1.0 - p_hat))
        n += 1
    return {
        "n_val": n,
        "brier": round(brier / max(n, 1), 5),
        "logloss": round(logloss / max(n, 1), 5),
    }


def eval_calibration_crash(rows: Iterable[dict]) -> dict:
    """Deliberately buggy calibration op that crashes mid-reduction."""
    n = 0
    for _ in rows:
        n += 1
    raise ZeroDivisionError(f"deliberate calibration bug after scanning {n} val rows")


def tmp_word_count(clean_text: str) -> int:
    """Single-use throwaway WIP column: token count."""
    return len(clean_text.split())


def tmp_num_ratio(num_a: float, num_b: float) -> float:
    """Single-use throwaway WIP column: raw difference."""
    return round(float(num_a) - float(num_b), 4)


# ── Synthetic dataset ──────────────────────────────────────────────────────────


def make_samples(n: int, start_idx: int = 0) -> list[dict]:
    rng = random.Random(777 + start_idx)
    rows = []
    for i in range(start_idx, start_idx + n):
        words = rng.choices(VOCAB, k=rng.randint(8, 22))
        punct = rng.choice(["!", "?!", "...", ".", ""])
        rows.append({
            "id": f"ex_{i:04d}",
            "raw_text": f"Ticket #{i}: " + " ".join(words) + punct,
            "num_a": round(rng.gauss(10.0, 18.0), 3),
            "num_b": round(rng.uniform(0.5, 25.0), 3),
            "category": CATEGORIES[i % len(CATEGORIES)],
            "label": LABELS[i % len(LABELS)],
            "split_bucket": i % 10,  # 0..7 train (80%), 8..9 val (20%)
        })
    return rows


# ── Instrumentation & staged runner ───────────────────────────────────────────


def rss_mb() -> tuple[float, float]:
    self_mb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0
    child_mb = resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss / 1024.0
    return round(self_mb, 1), round(child_mb, 1)


def run_staged(p: fg.Project, stages: list[tuple[str, Any]]) -> dict[str, Any]:
    """Run each stage in topological order, aggregating calls/rows_in/rows_cached/errors."""
    job_ids: list[str] = []
    statuses: list[str] = []
    per_op: list[dict[str, Any]] = []
    tot_calls = tot_in = tot_out = tot_cached = tot_errs = 0
    for sname, target in stages:
        j = p.run(target, name=sname).wait(150)
        job_ids.append(j.id)
        statuses.append(j.status)
        rows = p.sql(
            """
            SELECT op, count(*) AS n_calls, sum(rows_in) AS rows_in,
                   sum(rows_out) AS rows_out, sum(rows_cached) AS rows_cached
            FROM fg.calls WHERE job = :jid GROUP BY op
            """,
            {"jid": j.id},
        ).to_pylist()
        errs = int(p.sql("SELECT count(*) AS n FROM fg.errors WHERE job = :jid", {"jid": j.id}).to_pylist()[0]["n"])
        tot_errs += errs
        for r in rows:
            per_op.append({"stage": sname, **r})
            tot_calls += int(r["n_calls"] or 0)
            tot_in += int(r["rows_in"] or 0)
            tot_out += int(r["rows_out"] or 0)
            tot_cached += int(r["rows_cached"] or 0)
    return {
        "job_ids": job_ids,
        "last_job": job_ids[-1],
        "all_ok": all(s == "succeeded" for s in statuses),
        "statuses": statuses,
        "calls": tot_calls,
        "rows_in": tot_in,
        "rows_out": tot_out,
        "rows_cached": tot_cached,
        "errors": tot_errs,
        "per_op": per_op,
    }


def main() -> None:
    def record(name: str, dt: float, extra: dict[str, Any] | None = None) -> None:
        s_mb, c_mb = rss_mb()
        print(f"[P3] {name:34s} | {dt:7.3f}s | rss={s_mb:.1f}/{c_mb:.1f}MB | {extra or ''}", flush=True)

    with tempfile.TemporaryDirectory(prefix="fg_p3_") as tmpdir:
        store_dir = os.path.join(tmpdir, "store")
        init_log = os.path.join(tmpdir, "vectorizer_init.log")

        # ── Phase 1: Define 2,000 examples & 11 core ops/views ────────────────
        t0 = time.perf_counter()
        p = fg.project("ml_notebook_churn", store=store_dir)
        samples = p.table("samples", make_samples(2000, 0), doc="2,000 ML text+numeric training examples.")

        samples["clean_text"] = fg.op(clean_text_v1, name="clean_text")(samples.raw_text)
        samples["num_feat"] = fg.op(impute_and_clip_v1, name="impute_and_clip")(
            samples.num_a, samples.num_b
        )
        samples["text_vec"] = fg.op(
            HashingVectorizerOp,
            init={"n_features": 48, "ngram_max": 2, "init_log": init_log},
        )(samples.clean_text)
        samples["feature_vec"] = fg.op(combine_features_v1, name="combine_features")(
            samples.text_vec, samples.num_feat, samples.category
        )
        samples["label_id"] = fg.op(
            batch_encode_labels, batch=fg.Batch(max_items=128)
        )(samples.label)
        samples["pred_prob"] = fg.op(score_linear_model)(samples.feature_vec)
        samples["pred_label"] = fg.op(pred_class)(samples.pred_prob)

        train_split = p.view(
            "train_split",
            "SELECT _id, label_id, pred_prob, pred_label, num_feat FROM samples WHERE split_bucket < 8",
            doc="80% training split.",
        )
        val_split = p.view(
            "val_split",
            "SELECT _id, label_id, pred_prob, pred_label, num_feat FROM samples WHERE split_bucket >= 8",
            doc="20% validation split.",
        )
        val_acc = fg.op(eval_accuracy)(val_split)
        val_cal = fg.op(eval_calibration_ok, name="eval_calibration")(val_split)
        record("1_define_2k_rows_11_ops", time.perf_counter() - t0, {"rows": 2000})

        def all_stages(prefix: str) -> list[tuple[str, Any]]:
            return [
                (f"{prefix}_clean_text", samples.clean_text),
                (f"{prefix}_num_feat", samples.num_feat),
                (f"{prefix}_text_vec", samples.text_vec),
                (f"{prefix}_feature_vec", samples.feature_vec),
                (f"{prefix}_label_id", samples.label_id),
                (f"{prefix}_pred_prob", samples.pred_prob),
                (f"{prefix}_pred_label", samples.pred_label),
                (f"{prefix}_train_split", train_split),
                (f"{prefix}_val_split", val_split),
                (f"{prefix}_val_acc", val_acc),
                (f"{prefix}_val_cal", val_cal),
            ]

        # ── Phase 2: Cold run v1 ──────────────────────────────────────────────
        t0 = time.perf_counter()
        st_v1 = run_staged(p, all_stages("v1"))
        dt = time.perf_counter() - t0
        # Capture the job that last wrote to `samples` in v1 (pred_label stage, index 6)
        v1_samples_job = st_v1["job_ids"][6]
        acc_v1 = p.get(val_acc) if st_v1["all_ok"] else None
        cal_v1 = p.get(val_cal) if st_v1["all_ok"] else None
        init_pids = open(init_log).read().split() if os.path.exists(init_log) else []
        record("2_cold_run_v1", dt, {
            "all_ok": st_v1["all_ok"],
            "v1_samples_job": v1_samples_job,
            "rows_per_s": round(2000.0 / max(dt, 1e-6), 1),
            "calls": st_v1["calls"],
            "rows_in": st_v1["rows_in"],
            "rows_cached": st_v1["rows_cached"],
            "errors": st_v1["errors"],
            "init_calls": len(init_pids),
            "unique_init_pids": len(set(init_pids)),
            "val_acc": acc_v1,
            "val_cal": cal_v1,
        })

        # ── Phase 2b: Warm no-op rerun ────────────────────────────────────────
        t0 = time.perf_counter()
        st_warm = run_staged(p, all_stages("warm"))
        record("2b_warm_noop_rerun", time.perf_counter() - t0, {
            "all_ok": st_warm["all_ok"],
            "calls": st_warm["calls"],
            "rows_in": st_warm["rows_in"],
            "rows_cached": st_warm["rows_cached"],
            "errors": st_warm["errors"],
        })

        # ── Phase 3: Ad-hoc single-use p.sql(...) exploration ─────────────────
        t0 = time.perf_counter()
        cat_stats = p.sql(
            "SELECT category, count(*) AS n, round(avg(pred_prob), 4) AS avg_p FROM samples GROUP BY category ORDER BY n DESC"
        ).to_pylist()
        split_cnt = p.sql(
            "SELECT (SELECT count(*) FROM train_split) AS n_tr, (SELECT count(*) FROM val_split) AS n_va"
        ).to_pylist()[0]
        record("3_adhoc_sql_v1", time.perf_counter() - t0, {
            "categories": len(cat_stats),
            "train_rows": split_cnt["n_tr"],
            "val_rows": split_cnt["n_va"],
            "sample_cat": cat_stats[0] if cat_stats else None,
        })

        # ── Phase 4: Add 2 throwaway columns -> run -> inspect -> del ─────────
        t0 = time.perf_counter()
        samples["tmp_wc"] = fg.op(tmp_word_count)(samples.clean_text)
        samples["tmp_ratio"] = fg.op(tmp_num_ratio)(samples.num_a, samples.num_b)
        st_tmp = run_staged(p, [("tmp_wc", samples.tmp_wc), ("tmp_ratio", samples.tmp_ratio)])
        dt_tmp = time.perf_counter() - t0
        tmp_summary = p.sql(
            "SELECT round(avg(tmp_wc), 2) AS avg_wc, round(avg(tmp_ratio), 2) AS avg_ratio FROM samples"
        ).to_pylist()[0]
        record("4a_run_2_throwaway_cols", dt_tmp, {
            "all_ok": st_tmp["all_ok"],
            "rows_in": st_tmp["rows_in"],
            "rows_cached": st_tmp["rows_cached"],
            "summary": tmp_summary,
        })

        t0 = time.perf_counter()
        del samples["tmp_wc"]
        del samples["tmp_ratio"]
        record("4b_del_2_throwaway_cols", time.perf_counter() - t0)

        # ── Phase 5: Overwrite op #1 (clean_text v2) -> incremental rerun #1 ──
        t0 = time.perf_counter()
        samples["clean_text"] = fg.op(clean_text_v2, name="clean_text")(samples.raw_text)
        st_ov1 = run_staged(p, all_stages("ov1"))
        dt = time.perf_counter() - t0
        record("5_overwrite1_clean_text", dt, {
            "all_ok": st_ov1["all_ok"],
            "calls": st_ov1["calls"],
            "rows_in": st_ov1["rows_in"],
            "rows_cached": st_ov1["rows_cached"],
            "val_acc": p.get(val_acc),
        })
        print("[P3] Overwrite #1 per-op:", st_ov1["per_op"])

        # ── Phase 6: Overwrite op #2 (impute_and_clip v2) -> rerun #2 ─────────
        t0 = time.perf_counter()
        samples["num_feat"] = fg.op(impute_and_clip_v2, name="impute_and_clip")(
            samples.num_a, samples.num_b
        )
        st_ov2 = run_staged(p, all_stages("ov2"))
        dt = time.perf_counter() - t0
        record("6_overwrite2_impute_clip", dt, {
            "all_ok": st_ov2["all_ok"],
            "calls": st_ov2["calls"],
            "rows_in": st_ov2["rows_in"],
            "rows_cached": st_ov2["rows_cached"],
            "val_acc": p.get(val_acc),
        })
        print("[P3] Overwrite #2 per-op:", st_ov2["per_op"])

        # ── Phase 7: Overwrite op #3 (combine_features v2) -> rerun #3 ────────
        t0 = time.perf_counter()
        samples["feature_vec"] = fg.op(combine_features_v2, name="combine_features")(
            samples.text_vec, samples.num_feat, samples.category
        )
        st_ov3 = run_staged(p, all_stages("ov3"))
        dt = time.perf_counter() - t0
        record("7_overwrite3_combine_feat", dt, {
            "all_ok": st_ov3["all_ok"],
            "calls": st_ov3["calls"],
            "rows_in": st_ov3["rows_in"],
            "rows_cached": st_ov3["rows_cached"],
            "val_acc": p.get(val_acc),
        })
        print("[P3] Overwrite #3 per-op:", st_ov3["per_op"])

        # ── Phase 8: Append 200, Update 50, Delete 30 -> incremental rerun ────
        t0 = time.perf_counter()
        samples.append(make_samples(200, start_idx=2000))
        record("8a_append_200_rows", time.perf_counter() - t0, {"appended": 200})

        t0 = time.perf_counter()
        for i in range(50):
            samples.update(f"ex_{i:04d}", num_a=float(i) * 1.75 + 3.0, raw_text=f"Updated ticket {i}: fast helpful resolved")
        record("8b_update_50_rows", time.perf_counter() - t0, {"updated": 50})

        t0 = time.perf_counter()
        for i in range(100, 130):
            samples.delete(f"ex_{i:04d}")
        record("8c_delete_30_rows", time.perf_counter() - t0, {"deleted": 30})

        t0 = time.perf_counter()
        st_mut = run_staged(p, all_stages("mut"))
        dt = time.perf_counter() - t0
        n_cur = p.sql("SELECT count(*) AS n FROM samples").to_pylist()[0]["n"]
        record("8d_rerun_after_mutations", dt, {
            "all_ok": st_mut["all_ok"],
            "cur_rows": n_cur,
            "expected_rows": 2170,
            "calls": st_mut["calls"],
            "rows_in": st_mut["rows_in"],
            "rows_cached": st_mut["rows_cached"],
            "val_acc": p.get(val_acc),
        })
        print("[P3] After mutations per-op:", st_mut["per_op"])

        # ── Phase 9: Time travel via FOR VERSION AS OF ────────────────────────
        t0 = time.perf_counter()
        versions_before_gc = p.sql(
            "SELECT version, job, rows FROM fg.versions WHERE table_name = 'samples' ORDER BY version"
        ).to_pylist()
        tt_count = p.sql(
            f"SELECT count(*) AS n FROM samples FOR VERSION AS OF '{v1_samples_job}'"
        ).to_pylist()[0]["n"]
        tt_diff = p.sql(
            f"""
            SELECT cur._id, cur.clean_text AS cur_txt, old.clean_text AS v1_txt
            FROM samples cur
            JOIN (SELECT _id, clean_text FROM samples FOR VERSION AS OF '{v1_samples_job}') old
              ON cur._id = old._id
            WHERE cur.clean_text <> old.clean_text
            LIMIT 5
            """
        ).to_pylist()
        record("9_time_travel_for_version_as_of", time.perf_counter() - t0, {
            "versions_count": len(versions_before_gc),
            "v1_row_count": tt_count,
            "cur_row_count": n_cur,
            "diff_sample_count": len(tt_diff),
        })

        # ── Phase 10: Deliberate crash in eval op -> fix -> rerun ─────────────
        t0 = time.perf_counter()
        val_cal_bad = fg.op(eval_calibration_crash, name="eval_calibration", retries=1)(val_split)
        j_bad = p.run(val_cal_bad, name="eval_deliberate_crash").wait(150)
        dt = time.perf_counter() - t0
        bad_errs = p.sql(
            "SELECT op, error_type, message FROM fg.errors WHERE job = :jid", {"jid": j_bad.id}
        ).to_pylist()
        record("10a_deliberate_eval_crash", dt, {
            "status": j_bad.status,
            "errors": bad_errs,
        })

        t0 = time.perf_counter()
        val_cal_fixed = fg.op(eval_calibration_ok, name="eval_calibration")(val_split)
        j_ok = p.run(val_cal_fixed, name="eval_fixed_rerun").wait(150)
        dt = time.perf_counter() - t0
        record("10b_fixed_eval_rerun", dt, {
            "status": j_ok.status,
            "val_cal": p.get(val_cal_fixed) if j_ok.status == "succeeded" else None,
        })

        # ── Phase 11: GC & report ─────────────────────────────────────────────
        t0 = time.perf_counter()
        gc_samples = p.gc("samples")
        dt_gc_s = time.perf_counter() - t0
        record("11a_gc_samples", dt_gc_s, {"gc_report": gc_samples})

        t0 = time.perf_counter()
        gc_all = p.gc()
        dt_gc_a = time.perf_counter() - t0
        versions_after_gc = p.sql(
            "SELECT version, job, rows FROM fg.versions WHERE table_name = 'samples' ORDER BY version"
        ).to_pylist()
        jobs_all = p.sql("SELECT id, name, status FROM fg.jobs ORDER BY submitted").to_pylist()
        record("11b_gc_default_retention", dt_gc_a, {
            "gc_report": gc_all,
            "versions_before": len(versions_before_gc),
            "versions_after": len(versions_after_gc),
            "jobs_total": len(jobs_all),
        })

        t0 = time.perf_counter()
        try:
            n_gone = p.sql(f"SELECT count(*) AS n FROM samples FOR VERSION AS OF '{v1_samples_job}'").to_pylist()
            tt_post_gc = f"STILL_READABLE:{n_gone}"
        except Exception as e:
            tt_post_gc = f"{type(e).__name__}:{e}"
        record("11c_time_travel_after_gc", time.perf_counter() - t0, {"result": tt_post_gc})


if __name__ == "__main__":
    main()
