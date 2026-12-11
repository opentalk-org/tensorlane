"""End-to-end 3-stage PyTorch checkpoint evolution demo in project `ckpt_evolution`."""

from __future__ import annotations

import importlib
import os
import shutil
from pathlib import Path

import fieldgraph as fg

ROOT = Path(__file__).resolve().parent
OPS_PATH = ROOT / "ops.py"
STORE = os.environ.get("FG_STORE") or str(ROOT / "store")
PROJECT = "ckpt_evolution"

POS_PHRASES = [
    "fast clean reliable pipeline great performance",
    "zero copy arrow streaming super quick cache hit",
    "excellent accuracy clean weights smooth convergence",
    "awesome developer ergonomics crisp ui instant feedback",
    "solid rust coordinator resilient workers zero data loss",
]
NEG_PHRASES = [
    "broken slow crash oom error corrupt state",
    "failed timeout deadlock missing key mismatch bug",
    "terrible latency stale cache duplicate bloat failure",
    "unusable broken build flaky test silent corruption",
    "slow polling race condition leaked memory crash",
]


def _make_rows(start_idx: int, count: int) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = []
    for i in range(start_idx, start_idx + count):
        label = i % 2
        base = POS_PHRASES[i % len(POS_PHRASES)] if label == 1 else NEG_PHRASES[i % len(NEG_PHRASES)]
        split = "val" if (i % 3 == 0) else "train"
        rows.append({"id": f"doc_{i}", "text": f"{base} sample_{i}", "label": label, "split": split})
    return rows


def _tlane_direct() -> str:
    return f"""namespace classifier

from python("{OPS_PATH}") import train_model, eval_model

type EvalMetrics {{
    accuracy: float
    loss: float
    val_samples: int
}}

let dataset $= {{
    id: str
    text: str
    label: int
    split: str
}}

let train_agg = sql`
    SELECT 'exp_1' AS exp_id, array_agg(text) AS train_texts, array_agg(label) AS train_labels
    FROM ${{dataset}} WHERE split = 'train'
`
let val_agg = sql`
    SELECT 'exp_1' AS exp_id, array_agg(text) AS val_texts, array_agg(label) AS val_labels
    FROM ${{dataset}} WHERE split = 'val'
`

let training $= {{
    from sql`
        SELECT tr.exp_id, tr.train_texts, tr.train_labels, va.val_texts, va.val_labels
        FROM ${{train_agg}} tr
        JOIN ${{val_agg}} va ON tr.exp_id = va.exp_id
    `
    checkpoint: bytes $= train_model(training.train_texts, training.train_labels)
    metrics: EvalMetrics $= eval_model(training.checkpoint, training.val_texts, training.val_labels)
}}
"""


def _tlane_with_converter() -> str:
    return f"""namespace classifier

from python("{OPS_PATH}") import train_model, strip_compile_prefix, eval_model

type EvalMetrics {{
    accuracy: float
    loss: float
    val_samples: int
}}

let dataset $= {{
    id: str
    text: str
    label: int
    split: str
}}

let train_agg = sql`
    SELECT 'exp_1' AS exp_id, array_agg(text) AS train_texts, array_agg(label) AS train_labels
    FROM ${{dataset}} WHERE split = 'train'
`
let val_agg = sql`
    SELECT 'exp_1' AS exp_id, array_agg(text) AS val_texts, array_agg(label) AS val_labels
    FROM ${{dataset}} WHERE split = 'val'
`

let training $= {{
    from sql`
        SELECT tr.exp_id, tr.train_texts, tr.train_labels, va.val_texts, va.val_labels
        FROM ${{train_agg}} tr
        JOIN ${{val_agg}} va ON tr.exp_id = va.exp_id
    `
    checkpoint: bytes $= train_model(training.train_texts, training.train_labels)
    clean_checkpoint: bytes $= strip_compile_prefix(training.checkpoint)
    metrics: EvalMetrics $= eval_model(training.clean_checkpoint, training.val_texts, training.val_labels)
}}
"""


def _read_calls(log_path: Path) -> list[str]:
    if not log_path.exists():
        return []
    lines = [x.strip() for x in log_path.read_text().splitlines() if x.strip()]
    log_path.unlink()
    return lines


def main() -> None:
    log_path = ROOT / ".calls.log"
    if log_path.exists():
        log_path.unlink()
    os.environ["FG_CKPT_CALL_LOG"] = str(log_path)

    orig_ops = OPS_PATH.read_text(encoding="utf-8")
    p = fg.project(PROJECT, store=str(STORE))
    try:
        # ── Stage 1: Seed 60 rows, train (with _orig_mod. bug), eval fails ──
        print("=== STAGE 1: Train v1 (with _orig_mod. prefix) + Eval (expected failure) ===")
        s1_path = ROOT / "pipeline.tlane"
        s1_path.write_text(_tlane_direct(), encoding="utf-8")
        # Seed initial 60 rows into `dataset`
        p.append(str(s1_path), "dataset", _make_rows(0, 60))
        try:
            j1 = p.run_lane(
                str(s1_path),
                tag="stage1_train_eval_fails",
                description="Stage 1: Train PyTorch TextClassifier on 60 samples (saves _orig_mod. compile prefix) and evaluate on val split — eval fails on key mismatch while checkpoint stays cached",
            )
            j1.wait()
            print("Stage 1 job:", j1.id, j1.status)
        except Exception as exc:
            print("Stage 1 failed as expected:", str(exc)[:220])
        c1 = _read_calls(log_path)
        print("Stage 1 ops executed:", c1)
        assert "train_model" in c1 and "eval_model" in c1

        # ── Stage 2: Insert ad-hoc strip_compile_prefix (train_model 100% cached!) ──
        print("\n=== STAGE 2: Add strip_compile_prefix converter (0s retraining) ===")
        s1_path.write_text(_tlane_with_converter(), encoding="utf-8")
        j2 = p.run_lane(
            str(s1_path),
            tag="stage2_convert_and_eval",
            description="Stage 2: Strip _orig_mod. prefix from cached v1 checkpoint via strip_compile_prefix and re-run eval_model without retraining",
        )
        j2.wait()
        c2 = _read_calls(log_path)
        print("Stage 2 job:", j2.id, j2.status, "ops executed:", c2)
        assert "train_model" not in c2, f"Expected train_model cache hit, got {c2}"
        assert "strip_compile_prefix" in c2 and "eval_model" in c2

        # ── Stage 3: Append +40 rows, fix train_model in ops.py, remove converter ──
        print("\n=== STAGE 3: More data (+40 rows), fix train_model directly, drop converter ===")
        p.append(str(s1_path), "dataset", _make_rows(60, 40))
        p._conn.close()
        fixed_ops = orig_ops.replace(
            'raw_sd = {f"_orig_mod.{k}": v for k, v in model.state_dict().items()}',
            'raw_sd = {k.removeprefix("_orig_mod."): v for k, v in model.state_dict().items()}',
        )
        assert fixed_ops != orig_ops
        OPS_PATH.write_text(fixed_ops, encoding="utf-8")
        shutil.rmtree(ROOT / "__pycache__", ignore_errors=True)
        importlib.invalidate_caches()
        os.utime(OPS_PATH, (OPS_PATH.stat().st_atime, OPS_PATH.stat().st_mtime + 2))
        s1_path.write_text(_tlane_direct(), encoding="utf-8")
        p = fg.project(PROJECT, store=str(STORE))
        j3 = p.run_lane(
            str(s1_path),
            replace=["training"],
            tag="stage3_retrain_clean",
            description="Stage 3: Append +40 samples (100 total), fix train_model (v2) to save clean state_dict directly, remove strip_compile_prefix converter, and re-evaluate",
        )
        j3.wait()
        c3 = _read_calls(log_path)
        print("Stage 3 job:", j3.id, j3.status, "ops executed:", c3)
        assert j3.status == "succeeded", f"Expected Stage 3 succeeded, got {j3.status}"
        assert "train_model" in c3 and "eval_model" in c3 and "strip_compile_prefix" not in c3
        print("Stage 3 metrics:", p.sql(str(s1_path), "SELECT exp_id, metrics FROM training").to_pylist())
        print("\nALL 3 STAGES COMPLETED SUCCESSFULLY!")
    finally:
        p._conn.close()


if __name__ == "__main__":
    main()
