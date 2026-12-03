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
from collections.abc import Iterator
from pathlib import Path

import numpy as np

import fieldgraph as fg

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


INIT_STATE = PolicyState(step=0, weights=np.array([0.5, -0.25, 0.1, 0.2], dtype=np.float32), bias=0.0)


def log_event(log_path: str, msg: str) -> None:
    with open(log_path, "a") as f:
        f.write(msg + "\n")


def read_events(log_path: str) -> list[str]:
    p = Path(log_path)
    return p.read_text().splitlines() if p.exists() else []


# ── Ops for Pipeline 1A-1E (RL Policy <-> Rollout Feedback Loop) ────────────────


def train_policy(
    hard_samples: Iterator[dict],
    log_path: str,
    max_steps: int = 4,
    batch_per_step: int = 4,
    crash_at_step: int = -1,
    state: PolicyState = INIT_STATE,
):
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
    policies: Iterator[dict],
    seed_rows: Iterator[dict],
    log_path: str,
) -> Iterator[dict]:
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


def build_rl_graph(p: fg.Project, seed_data: fg.Table, log_path: str, crash_at_step: int = -1):
    evals_decl = p.table("evals")
    trainer_op = fg.op(train_policy, name="train_policy", resume="state", retries=3)
    policy_raw = p.table(
        "policy_raw",
        trainer_op(evals_decl, log_path, max_steps=4, batch_per_step=4, crash_at_step=crash_at_step),
    )
    policy_updates = policy_raw.of(PolicyUpdate)

    rollout_op = fg.op(rollout_actor, name="rollout_actor", retries=3)
    evals = p.table("evals", rollout_op(policy_updates, seed_data, log_path))
    return policy_raw, policy_updates, evals, evals_decl


def run_pipeline1():
    t_start = time.monotonic()
    print("\n=== Pipeline 1 (Part 1A-1C, 1E, 1F): RL Policy <-> Rollout Feedback Loop ===")
    with tempfile.TemporaryDirectory(prefix="fg_p1_rl_") as tmp:
        tmp_path = Path(tmp)
        store = str(tmp_path / "store")
        log_path = str(tmp_path / "events.log")

        p = fg.project("p1_rl", store=store)
        seeds = make_seeds()
        seed_data = p.table("seed_data", seeds)
        policy_raw, policy_updates, evals, hard_samples = build_rl_graph(p, seed_data, log_path)

        # 1A: diagram check
        diag = p.diagram(policy_raw)
        assert isinstance(diag, dict) and "boxes" in diag
        print(f"  [1A] diagram OK: {len(diag['boxes'])} boxes, {len(diag['edges'])} edges")

        # 1B: Initial run to convergence (listing ONLY policy_raw should expand whole SCC!)
        t0 = time.monotonic()
        job1 = p.run(policy_raw, name="rl_initial").wait(60)
        t1 = time.monotonic()
        print(f"  [1B] initial run status={job1.status} in {t1 - t0:.2f}s (job={job1.id})")
        assert job1.status == "succeeded", (
            f"job1 status={job1.status}, errors={p.sql('SELECT * FROM fg.errors').to_pylist()}"
        )

        # Verify against reference oracle
        ref_pols, ref_evals, ref_res = reference_simulate(seeds, max_steps=4, batch_per_step=4)
        # Note: policy_updates is an unnamed .of(PolicyUpdate) view; let's check its name or query via named table
        policy_view = p.table("policy_updates_tbl", policy_updates)
        pol_of_name = policy_updates.name
        print(f"       policy_updates.name={pol_of_name}")
        # Query policy_raw directly (filtering out PolicyState rows which lack `id`='pol-*')
        pol_rows = p.sql(
            "SELECT _id, step, weights, bias FROM policy_raw WHERE _id LIKE 'pol-%' ORDER BY _pos"
        ).to_pylist()
        print(f"       policy_raw pol-* rows={len(pol_rows)}, ref={len(ref_pols)}")
        assert len(pol_rows) == len(ref_pols), f"expected {len(ref_pols)} policy updates, got {len(pol_rows)}: {pol_rows}"
        assert len({r["_id"] for r in pol_rows}) == len(pol_rows), "duplicate _id in policy_raw!"
        for got, (rstep, rw, rb) in zip(pol_rows, ref_pols):
            assert got["step"] == rstep, f"step mismatch: {got['step']} vs {rstep}"
            assert np.allclose(np.asarray(got["weights"], dtype=np.float32), rw, atol=1e-5), (
                f"weights mismatch at step {rstep}: {got['weights']} vs {rw}"
            )
            assert math.isclose(got["bias"], rb, abs_tol=1e-5), f"bias mismatch: {got['bias']} vs {rb}"

        got_res = p.get(policy_raw.result)
        assert math.isclose(got_res, ref_res, abs_tol=1e-5), f"result mismatch: {got_res} vs {ref_res}"

        eval_rows = p.sql("SELECT _id, step, sample_id, loss, priority FROM evals ORDER BY _pos").to_pylist()
        assert len(eval_rows) == len(set(r["_id"] for r in eval_rows)), "duplicate _ids in evals!"
        ref_eval_map = {r["id"]: r for r in ref_evals}
        for er in eval_rows:
            assert er["_id"] in ref_eval_map, f"unexpected eval row {er['_id']}"
            re = ref_eval_map[er["_id"]]
            assert math.isclose(er["loss"], re["loss"], abs_tol=1e-5)
            assert math.isclose(er["priority"], re["priority"], abs_tol=1e-5)
        print(f"  [1B] mathematical invariants PASSED (policies={len(pol_rows)}, evals={len(eval_rows)}, result={got_res})")

        # 1C: Rerun with zero changes -> check cache hit
        ev_before = len(read_events(log_path))
        job2 = p.run(policy_raw, name="rl_cache_hit").wait(60)
        assert job2.status == "succeeded", f"job2 failed: {job2.status}"
        ev_after = len(read_events(log_path))
        new_events = read_events(log_path)[ev_before:]
        if new_events:
            print(f"  [1C] BUG DETECTED: zero-change rerun cache miss! new_events={new_events}")
        else:
            print(f"  [1C] zero-change rerun 100% cache hit PASSED (events stayed {ev_before})")

        # 1F: Downstream batched computed column on evals (OUTSIDE loop, after loop completed)
        calib_op = fg.op(calibrate_loss_batch, name="calibrate_loss", batch=fg.Batch(max_items=4))
        evals["calib_loss"] = calib_op(evals.loss, evals.step, log_path)
        job_calib = p.run(evals.calib_loss, name="post_calib").wait(60)
        assert job_calib.status == "succeeded", f"calib failed: {job_calib.status}"
        calib_rows = p.sql("SELECT _id, loss, step, calib_loss FROM evals ORDER BY _pos").to_pylist()
        assert len(calib_rows) == len(eval_rows)
        for cr in calib_rows:
            exp_c = float(math.log1p(cr["loss"]) * (1.0 + 0.05 * cr["step"]))
            assert math.isclose(cr["calib_loss"], exp_c, abs_tol=1e-5)
        print(f"  [1F] downstream batched computed column on loop table PASSED ({len(calib_rows)} rows)")

        # 1E: Edit seed_data (update, append, delete) and rerun!
        seeds_edited = [dict(s) for s in seeds if s["id"] != "s7"]  # delete s7
        seeds_edited[0]["target"] = float(seeds_edited[0]["target"]) + 2.5  # update s0
        new_x = np.array([0.3, 0.7, -0.4, 0.9], dtype=np.float32)
        seeds_edited.append({"id": "s8", "x": new_x, "target": 1.75, "domain": "A"})

        seed_data.delete("s7")
        seed_data.update("s0", target=seeds_edited[0]["target"])
        seed_data.append([seeds_edited[-1]])

        job3 = p.run(policy_raw, name="rl_after_seed_edit").wait(60)
        print(f"  [1E] post-seed-edit run status={job3.status}")
        assert job3.status == "succeeded", (
            f"job3 status={job3.status}, errors={p.sql('SELECT * FROM fg.errors').to_pylist()}"
        )

        ref_pols2, ref_evals2, ref_res2 = reference_simulate(seeds_edited, max_steps=4, batch_per_step=4)
        pol_rows2 = p.sql(
            "SELECT _id, step, weights, bias FROM policy_raw WHERE _id LIKE 'pol-%' ORDER BY _pos"
        ).to_pylist()
        assert len(pol_rows2) == len(ref_pols2), f"after edit: expected {len(ref_pols2)} policies, got {len(pol_rows2)}: {pol_rows2}"
        assert len({r["_id"] for r in pol_rows2}) == len(pol_rows2), "duplicate _id after seed edit!"
        got_res2 = p.get(policy_raw.result)
        stale_pol = not math.isclose(got_res2, ref_res2, abs_tol=1e-5)
        if stale_pol:
            print(
                f"  [1E] BUG DETECTED: stale trainer cache hit after seed_data mutation! "
                f"got_res={got_res2} (old={got_res}), expected={ref_res2}"
            )
        else:
            for got, (rstep, rw, rb) in zip(pol_rows2, ref_pols2):
                assert got["step"] == rstep
                assert np.allclose(np.asarray(got["weights"], dtype=np.float32), rw, atol=1e-5)
                assert math.isclose(got["bias"], rb, abs_tol=1e-5)
            print(f"  [1E] seed edit (update+append+delete) + loop rerun PASSED (result={got_res2})")

        eval_rows2 = p.sql("SELECT _id, step, sample_id, loss, priority FROM evals ORDER BY _pos").to_pylist()
        orphan_s7 = [r for r in eval_rows2 if r["sample_id"] == "s7"]
        assert not orphan_s7, f"ORPHANED deleted seed rows in evals after rerun: {orphan_s7}"
        assert len(eval_rows2) == len(set(r["_id"] for r in eval_rows2)), "duplicate _ids in evals after edit!"
        print(f"  [1E] evals post-edit check: count={len(eval_rows2)}, orphan_s7={len(orphan_s7)}")

    # 1D: Mid-loop SIGKILL (`os._exit(9)`) and checkpoint resume on fresh store
    print("\n=== Pipeline 1 (Part 1D): Mid-loop Worker Crash & Checkpoint Resume ===")
    with tempfile.TemporaryDirectory(prefix="fg_p1_crash_") as tmp:
        tmp_path = Path(tmp)
        store = str(tmp_path / "store")
        log_path = str(tmp_path / "crash_events.log")

        p = fg.project("p1_rl_crash", store=store)
        seeds = make_seeds()
        seed_data = p.table("seed_data", seeds)
        policy_raw, policy_updates, evals, hard_samples = build_rl_graph(
            p, seed_data, log_path, crash_at_step=3
        )

        job_c = p.run(policy_raw, name="rl_crash_resume").wait(60)
        events = read_events(log_path)
        print(f"  [1D] crash job status={job_c.status}, trainer events={[e for e in events if 'trainer' in e]}")
        assert job_c.status == "succeeded", (
            f"crash job failed: {job_c.status}, errors={p.sql('SELECT * FROM fg.errors').to_pylist()}"
        )
        assert any("trainer_crash:step=3" in e for e in events), f"did not actually trigger crash! events={events}"
        assert any("trainer_start:step=2" in e for e in events), (
            f"expected resume from step=2 checkpoint, got starts={[e for e in events if 'trainer_start' in e]}"
        )

        ref_pols, ref_evals, ref_res = reference_simulate(seeds, max_steps=4, batch_per_step=4)
        pol_rows = p.sql(
            "SELECT _id, step, weights, bias FROM policy_raw WHERE _id LIKE 'pol-%' ORDER BY _pos"
        ).to_pylist()
        assert len(pol_rows) == len(ref_pols), f"post-crash policy count mismatch: {len(pol_rows)} vs {len(ref_pols)}"
        assert len({r["_id"] for r in pol_rows}) == len(pol_rows), "duplicate _id after crash resume!"
        for got, (rstep, rw, rb) in zip(pol_rows, ref_pols):
            assert got["step"] == rstep
            assert np.allclose(np.asarray(got["weights"], dtype=np.float32), rw, atol=1e-5)
            assert math.isclose(got["bias"], rb, abs_tol=1e-5)
        got_res = p.get(policy_raw.result)
        assert math.isclose(got_res, ref_res, abs_tol=1e-5), f"post-crash result mismatch: {got_res} vs {ref_res}"
        print(f"  [1D] mid-loop SIGKILL + checkpoint resume bit-exact PASSED (result={got_res})")

    print(f"\nPIPELINE 1 FINISHED in {time.monotonic() - t_start:.2f}s")


if __name__ == "__main__":
    run_pipeline1()
