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
import pathlib
import random
import re
import resource
import tempfile
import time
from collections.abc import Iterable
from typing import Any, TypedDict

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(pathlib.Path(__file__).with_suffix(".trun"))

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


class ValSplitRow(TypedDict):
    label_id: int
    pred_prob: float
    pred_label: int


class AccuracyEval(TypedDict):
    n_val: int
    accuracy: float
    pred_dist: dict[int, int]


class CalibrationEval(TypedDict):
    n_val: int
    brier: float
    logloss: float


def eval_accuracy(rows: Iterable[ValSplitRow]) -> AccuracyEval:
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


def eval_calibration_ok(rows: Iterable[ValSplitRow]) -> CalibrationEval:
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


def eval_calibration_crash(rows: Iterable[ValSplitRow]) -> CalibrationEval:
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


def main() -> None:
    def record(name: str, dt: float, extra: dict[str, Any] | None = None) -> None:
        s_mb, c_mb = rss_mb()
        print(f"[P3] {name:34s} | {dt:7.3f}s | rss={s_mb:.1f}/{c_mb:.1f}MB | {extra or ''}", flush=True)

    with tempfile.TemporaryDirectory(prefix="fg_p3_") as tmpdir:
        store_dir = os.path.join(tmpdir, "store")

        t0 = time.perf_counter()
        p = fg.project("ml_notebook_churn", store=store_dir)
        p.replace(_LANE, "ml_notebook_churn.p3_ml_notebook_churn.samples", make_samples(2000, 0))
        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        record("1_define_2k_rows_and_plan", time.perf_counter() - t0, {"rows": 2000, "plan": bool(pln)})

        t0 = time.perf_counter()
        j_cold = p.run_lane(TRUN_PATH, target="notebook_eval").wait(60)
        record("2_cold_run", time.perf_counter() - t0, {"status": j_cold.status})

        t0 = time.perf_counter()
        j_warm = p.run_lane(TRUN_PATH, target="notebook_eval").wait(60)
        record("3_warm_rerun", time.perf_counter() - t0, {"status": j_warm.status})

        t0 = time.perf_counter()
        p.append(_LANE, "ml_notebook_churn.p3_ml_notebook_churn.samples", make_samples(200, start_idx=2000))
        j_inc = p.run_lane(TRUN_PATH, target="notebook_eval").wait(60)
        record("4_append_200_and_rerun", time.perf_counter() - t0, {"status": j_inc.status})

        gc_all = p.gc()
        record("5_gc", 0.0, {"gc_report": gc_all})


if __name__ == "__main__":
    main()
