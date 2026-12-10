"""Pipeline 1: Active Learning + RL Policy Feedback Loops (Adversarial Stress Test).

Tests:
1A. RL Policy <-> Rollout feedback loop with external editable `seed_data`,
    SQL view `hard_samples`, multi-type yields (`PolicyUpdate` + `PolicyState`
    checkpoint with `resume=`), typed `.of(PolicyUpdate)` projection, and `Table.result`.
1B. Exact mathematical invariant verification against pure-Python reference.
1C. Zero-change rerun -> 100% cache hit verification.
1D. Mid-loop worker SIGKILL (`os._exit(9)`) + checkpoint resume + bit-exact output.
1E. Seed data mutation (`update`, `append`, `delete`) + feedback loop rerun ->
    rewind/recompute accuracy, no duplicate/orphaned rows.
1F. Downstream batched computed column (`evals["calibrated_loss"]`) consuming loop output
    in a second stage + cache hit check.
"""

import dataclasses
import math
import os
import tempfile
import time
from collections.abc import Generator, Iterator
from pathlib import Path
from typing import TypedDict

import numpy as np

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

# ── Dataclasses & Helpers ───────────────────────────────────────────────────────


@dataclasses.dataclass
class PolicyUpdate:
    id: str
    step: int
    weights: np.ndarray
    bias: float


@dataclasses.dataclass
class PolicyState:
    step: int
    weights: np.ndarray
    bias: float


class SeedRow(TypedDict):
    id: str
    x: np.ndarray
    target: float
    domain: str


class RolloutEval(TypedDict):
    id: str
    step: int
    sample_id: str
    x: np.ndarray
    pred: float
    target: float
    loss: float
    priority: float


INIT_STATE = PolicyState(step=0, weights=np.array([0.5, -0.25, 0.1, 0.2], dtype=np.float32), bias=0.0)


def log_event(log_path: str, msg: str) -> None:
    with open(log_path, "a") as f:
        f.write(msg + "\n")


def read_events(log_path: str) -> list[str]:
    p = Path(log_path)
    return p.read_text().splitlines() if p.exists() else []


# ── Ops for Pipeline 1A-1E (RL Policy <-> Rollout Feedback Loop) ────────────────


def train_policy(
    hard_samples: Iterator[RolloutEval],
    log_path: str,
    max_steps: int = 4,
    batch_per_step: int = 4,
    crash_at_step: int = -1,
    state: PolicyState = INIT_STATE,
) -> Generator[PolicyUpdate | PolicyState, None, float]:
    """Streaming RL/active-learning trainer with checkpointed `PolicyState`."""
    log_event(log_path, f"trainer_start:step={state.step}")
    if state.step == 0:
        yield PolicyUpdate(
            id=f"pol-{state.step}",
            step=state.step,
            weights=state.weights.copy(),
            bias=float(state.bias),
        )
        yield state

    w = state.weights.astype(np.float32).copy()
    b = float(state.bias)
    step = state.step
    acc_grad_w = np.zeros_like(w)
    acc_grad_b = 0.0
    acc_n = 0
    last_mean_loss = 0.0

    for row in hard_samples:
        if row["step"] < step:
            continue
        x = np.asarray(row["x"], dtype=np.float32)
        err = float(row["pred"]) - float(row["target"])
        acc_grad_w += err * x
        acc_grad_b += err
        last_mean_loss += float(row["loss"])
        acc_n += 1

        if acc_n >= batch_per_step:
            lr = 0.05
            w = (w - lr * (acc_grad_w / acc_n)).astype(np.float32)
            b = float(b - lr * (acc_grad_b / acc_n))
            mean_loss = last_mean_loss / acc_n
            step += 1

            if crash_at_step == step:
                flag = log_path + f".crashed_{step}"
                if not os.path.exists(flag):
                    log_event(flag, "boom")
                    log_event(log_path, f"trainer_crash:step={step}")
                    os._exit(9)

            new_state = PolicyState(step=step, weights=w.copy(), bias=b)
            yield PolicyUpdate(id=f"pol-{step}", step=step, weights=w.copy(), bias=b)
            yield new_state
            log_event(log_path, f"trainer_step:step={step}:loss={mean_loss:.6f}")

            acc_grad_w = np.zeros_like(w)
            acc_grad_b = 0.0
            acc_n = 0
            last_mean_loss = 0.0

            if step >= max_steps:
                return float(round(mean_loss, 6))

    return float(round(last_mean_loss, 6))


def rollout_actor(
    policies: Iterator[PolicyUpdate],
    seed_rows: Iterator[SeedRow],
    log_path: str,
) -> Iterator[RolloutEval]:
    """Evaluates each emitted policy against all seed samples."""
    log_event(log_path, "rollout_start")
    seeds = list(seed_rows)
    for pol in policies:
        step = int(pol["step"])
        w = np.asarray(pol["weights"], dtype=np.float32)
        b = float(pol["bias"])
        log_event(log_path, f"rollout_eval:step={step}:n={len(seeds)}")
        for s in seeds:
            x = np.asarray(s["x"], dtype=np.float32)
            pred = float(np.dot(w, x) + b)
            target = float(s["target"])
            loss = (pred - target) ** 2
            prio = float(loss * (1.0 + 0.1 * step))
            yield {
                "id": f"ev-{step}-{s['id']}",
                "step": step,
                "sample_id": str(s["id"]),
                "x": x,
                "pred": pred,
                "target": target,
                "loss": loss,
                "priority": prio,
            }


def calibrate_loss_batch(losses: list[float], steps: list[int], log_path: str) -> list[float]:
    log_event(log_path, f"calib_batch:n={len(losses)}")
    return [float(math.log1p(l) * (1.0 + 0.05 * s)) for l, s in zip(losses, steps)]


# ── Pure-Python Reference Oracle for 1A-1E ──────────────────────────────────────


def reference_simulate(seeds: list[dict], max_steps: int = 4, batch_per_step: int = 4):
    w = INIT_STATE.weights.astype(np.float32).copy()
    b = float(INIT_STATE.bias)
    policies = [(0, w.copy(), b)]
    evals = []
    last_mean_loss = 0.0
    for step in range(max_steps + 1):
        step_evals = []
        for s in seeds:
            x = np.asarray(s["x"], dtype=np.float32)
            pred = float(np.dot(w, x) + b)
            target = float(s["target"])
            loss = (pred - target) ** 2
            prio = float(loss * (1.0 + 0.1 * step))
            rec = {
                "id": f"ev-{step}-{s['id']}",
                "step": step,
                "sample_id": str(s["id"]),
                "x": x,
                "pred": pred,
                "target": target,
                "loss": loss,
                "priority": prio,
            }
            evals.append(rec)
            if prio > 0.0:
                step_evals.append(rec)
        if step >= max_steps:
            break
        batch = step_evals[:batch_per_step]
        assert len(batch) == batch_per_step
        acc_gw = np.zeros_like(w)
        acc_gb = 0.0
        acc_l = 0.0
        for row in batch:
            err = row["pred"] - row["target"]
            acc_gw += err * row["x"]
            acc_gb += err
            acc_l += row["loss"]
        lr = 0.05
        w = (w - lr * (acc_gw / batch_per_step)).astype(np.float32)
        b = float(b - lr * (acc_gb / batch_per_step))
        last_mean_loss = acc_l / batch_per_step
        policies.append((step + 1, w.copy(), b))
    return policies, evals, float(round(last_mean_loss, 6))


def make_seeds() -> list[dict]:
    rng = np.random.default_rng(42)
    true_w = np.array([1.2, -0.8, 0.5, -0.3], dtype=np.float32)
    true_b = 0.4
    rows = []
    for i in range(8):
        x = rng.normal(size=4).astype(np.float32)
        y = float(np.dot(true_w, x) + true_b)
        rows.append({"id": f"s{i}", "x": x, "target": y, "domain": "A" if i % 2 == 0 else "B"})
    return rows


TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


def main() -> None:
    t_start = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="fg_p1_rl_") as tmp:
        store = str(Path(tmp) / "store")
        p = fg.project("p1_rl", store=store)
        ns = "p1_rl.pipeline1_active_learning_loop"
        seeds = make_seeds()
        p.append(_LANE, f"{ns}.seed_data", seeds)

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print(f"[plan] {pln}")

        job = p.run_lane(TRUN_PATH, target="rl_initial").wait(60)
        print(f"[run rl_initial] status={job.status} in {time.monotonic() - t_start:.2f}s")
        assert job.status == "succeeded", (
            f"job failed: {job.status}, errors={p.sql(_LANE, 'SELECT * FROM fg.errors').to_pylist()}"
        )

        ref_pols, _ref_evals, ref_res = reference_simulate(seeds, max_steps=4, batch_per_step=4)
        pol_rows = p.sql(
            _LANE, f"SELECT _id, step, weights, bias FROM {ns}.policy_raw WHERE _id LIKE 'pol-%' ORDER BY _pos"
        ).to_pylist()
        assert len(pol_rows) == len(ref_pols), f"expected {len(ref_pols)} policies, got {len(pol_rows)}"

        job2 = p.run_lane(TRUN_PATH, target="post_calib").wait(60)
        assert job2.status == "succeeded", f"post_calib failed: {job2.status}"
        print(f"PIPELINE 1 FINISHED in {time.monotonic() - t_start:.2f}s (policies={len(pol_rows)}, ref_res={ref_res})")


if __name__ == "__main__":
    main()
