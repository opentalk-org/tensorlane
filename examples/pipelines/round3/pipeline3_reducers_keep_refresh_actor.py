"""Pipeline 3: Multi-Stage Value Reducers + Feature Normalization + limit= + Partial Failures + keep= + Sliced/Whole refresh= + 1->N Expansion + Stateful Checkpointed Actor.

Adversarially tests:
3A. Multi-stage `Value` reducers (`compute_stats` -> `calibrate_params` using `Value` field projections)
    feeding into per-row ops (`t["norm"] = op(t.x, t.vec, calib, stats.mean)`) AND class op `init={"calib": calib}`.
    Exact mathematical invariants verified via `p.sql()` against NumPy ground truth.
3B. `limit=` sampling isolation + planner refusal when a full run reads an unlisted sampled upstream column +
    subsequent full run reusing cached sampled cells.
3C. Partial row failures (`retries=2`, `status == "partial"`, `fg.errors` audit, downstream refusal to treat
    failed cells as valid `None`, recovery after fixing corrupt rows).
3D. `keep=` across code edit + persistent `keep=` on new appended rows WITHOUT re-passing `keep=` +
    sliced `refresh={op: view}` + whole `refresh=[op]` + 1->N expansion `keep=` & sliced `refresh`
    with SHRINKING child count (obsolete child tail removal!).
3E. Stateful RL `Actor` with `resume="state"`, uncheckpointed `stop()` refusal, checkpoint+stop+restart,
    exception reconstruction, mid-call `os._exit(9)` worker death recovery, and SQL log inspection.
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


def log_event(log_path: str, msg: str) -> None:
    with open(log_path, "a") as f:
        f.write(msg + "\n")


def read_events(log_path: str) -> list[str]:
    p = Path(log_path)
    return p.read_text().splitlines() if p.exists() else []


# ── Part 3A: Multi-stage Value Reducers & Normalization Ops ─────────────────────


@dataclasses.dataclass
class CalibParams:
    center: float
    scale: float
    n: int


def compute_stats(xs: Iterator[float], log_path: str) -> dict:
    log_event(log_path, "compute_stats")
    vals = [float(v) for v in xs]
    arr = np.asarray(vals, dtype=np.float64)
    return {
        "mean": float(arr.mean()),
        "std": float(arr.std()),
        "n": len(arr),
        "min_x": float(arr.min()),
        "max_x": float(arr.max()),
    }


def calibrate_params(mean: float, std: float, n: int, prior: float, log_path: str) -> CalibParams:
    log_event(log_path, "calibrate_params")
    return CalibParams(center=float(mean), scale=float(std + prior), n=int(n))


def normalize_v1(x: float, vec: np.ndarray, calib: CalibParams, raw_mean: float, log_path: str) -> dict:
    log_event(log_path, "norm_v1")
    z = (float(x) - calib.center) / calib.scale
    v_norm = ((np.asarray(vec, dtype=np.float32) - np.float32(raw_mean)) / np.float32(calib.scale)).astype(np.float32)
    return {"z": float(z), "v_norm": v_norm, "ver": "v1"}


def normalize_v2(x: float, vec: np.ndarray, calib: CalibParams, raw_mean: float, log_path: str) -> dict:
    log_event(log_path, "norm_v2")
    z = ((float(x) - calib.center) / calib.scale) + 100.0
    v_norm = ((np.asarray(vec, dtype=np.float32) - np.float32(raw_mean)) / np.float32(calib.scale)).astype(np.float32)
    return {"z": float(z), "v_norm": v_norm, "ver": "v2"}


class CalibratedScorer:
    def __init__(self, calib: CalibParams, log_path: str):
        self.center = calib.center
        self.scale = calib.scale
        log_event(log_path, f"scorer_init:n={calib.n}")

    def __call__(self, x: float) -> float:
        return float((x - self.center) / self.scale)


# ── Part 3B: limit= sampling ops ────────────────────────────────────────────────


def feat_op(x: float, log_path: str) -> float:
    log_event(log_path, f"feat:{x}")
    return float(x * 3.0 + 1.0)


def downstream_op(f: float, log_path: str) -> float:
    log_event(log_path, f"down:{f}")
    return float(f * 2.0)


# ── Part 3C: Partial failure ops ────────────────────────────────────────────────


def clean_sensor(x: float, corrupt: bool, log_path: str) -> float:
    log_event(log_path, f"clean:{x}:{corrupt}")
    if corrupt:
        raise ValueError(f"corrupt sensor reading x={x}")
    return float(x * 2.0)


def use_clean(c: float, log_path: str) -> float:
    log_event(log_path, f"use_clean:{c}")
    return float(c + 10.0)


def sum_clean(cs: Iterator[float]) -> float:
    vals = list(cs)
    return float(sum(vals))


# ── Part 3D: 1->N expansion keep & sliced refresh (shrinking child count) ───────


def expand_v1(doc_id: str, val: int, log_path: str) -> Iterator[dict]:
    log_event(log_path, f"exp_v1:{doc_id}")
    for k in range(4):
        yield {"id": f"{doc_id}-c{k}", "parent_id": doc_id, "idx": k, "score": val * 10 + k, "ver": "v1"}


def expand_v2(doc_id: str, val: int, log_path: str) -> Iterator[dict]:
    log_event(log_path, f"exp_v2:{doc_id}")
    for k in range(2):  # SHRUNK from 4 children to 2 children!
        yield {"id": f"{doc_id}-c{k}", "parent_id": doc_id, "idx": k, "score": val * 100 + k, "ver": "v2"}


# ── Part 3E: Stateful RL Bandit Actor with resume= ──────────────────────────────


@dataclasses.dataclass
class BanditState:
    counts: list[int]
    rewards: np.ndarray
    steps: int


class BanditActor:
    def __init__(self, arms: int, log_path: str, state: BanditState | None = None):
        self.arms = arms
        self.log_path = log_path
        if state is not None:
            self.counts = list(state.counts)
            self.rewards = np.asarray(state.rewards, dtype=np.float64).copy()
            self.steps = int(state.steps)
        else:
            self.counts = [0] * arms
            self.rewards = np.zeros(arms, dtype=np.float64)
            self.steps = 0
        log_event(log_path, f"actor_init:steps={self.steps}")

    def pull(self, arm: int, reward: float) -> dict:
        self.counts[arm] += 1
        self.rewards[arm] += float(reward)
        self.steps += 1
        return {"arm": arm, "count": self.counts[arm], "mean": float(self.rewards[arm] / self.counts[arm]), "steps": self.steps}

    def checkpoint(self) -> BanditState:
        return BanditState(counts=list(self.counts), rewards=self.rewards.copy(), steps=self.steps)

    def score(self, arm: int) -> float:
        return 0.0 if self.counts[arm] == 0 else float(self.rewards[arm] / self.counts[arm])

    def bad_call(self, msg: str) -> int:
        raise ValueError(msg)

    def crash_now(self) -> int:
        log_event(self.log_path, f"actor_crash:steps={self.steps}")
        os._exit(9)


# ── Runners ─────────────────────────────────────────────────────────────────────


def run_part_3a_and_3d():
    print("\n=== Pipeline 3 (Parts 3A & 3D): Multi-Stage Value Reducers + keep= + Sliced/Whole refresh= ===")
    with tempfile.TemporaryDirectory(prefix="fg_p3_ad_") as tmp:
        tmp_path = Path(tmp)
        store = str(tmp_path / "store")
        log_path = str(tmp_path / "events.log")

        p = fg.project("p3_norm", store=store)
        rng = np.random.default_rng(7)
        grps = ["A", "B", "C", "D"]
        rows = [
            {
                "id": f"f{i:03d}",
                "grp": grps[i % 4],
                "x": float(rng.normal(loc=10.0, scale=3.0)),
                "vec": rng.normal(size=4).astype(np.float32),
            }
            for i in range(80)
        ]
        t = p.table("raw_features", rows)
        calib_tbl = p.table("calib_split", rows)

        stats_op = fg.op(compute_stats, name="compute_stats")
        calib_op = fg.op(calibrate_params, name="calibrate_params")
        norm_op_v1 = fg.op(normalize_v1, name="normalize_row")

        stats_val = stats_op(calib_tbl.x, log_path)
        calib_val = calib_op(stats_val.mean, stats_val.std, stats_val.n, 0.1, log_path)
        t["norm"] = norm_op_v1(t.x, t.vec, calib_val, stats_val.mean, log_path)

        j1 = p.run(stats_val, calib_val, t.norm, name="norm_v1").wait(60)
        assert j1.status == "succeeded", f"3A failed: {j1.status}, errs={p.sql('SELECT * FROM fg.errors').to_pylist()}"

        # Verify exact math against NumPy ground truth
        xs_arr = np.array([r["x"] for r in rows], dtype=np.float64)
        exp_mean = float(xs_arr.mean())
        exp_std = float(xs_arr.std())
        exp_scale = exp_std + 0.1

        got_stats = p.get(stats_val)
        got_calib = p.get(calib_val)
        assert math.isclose(got_stats["mean"], exp_mean, abs_tol=1e-9)
        assert math.isclose(got_stats["std"], exp_std, abs_tol=1e-9)
        assert got_stats["n"] == 80
        c_center = got_calib["center"] if isinstance(got_calib, dict) else got_calib.center
        c_scale = got_calib["scale"] if isinstance(got_calib, dict) else got_calib.scale
        if isinstance(got_calib, dict):
            print("  [3A] NOTE/BUG: p.get(Value) of __main__ dataclass returned dict instead of CalibParams!")
        assert math.isclose(c_center, exp_mean, abs_tol=1e-9)
        assert math.isclose(c_scale, exp_scale, abs_tol=1e-9)

        sql_rows = p.sql("SELECT _id, grp, x, norm FROM raw_features ORDER BY _pos").to_pylist()
        assert len(sql_rows) == 80 and len({r["_id"] for r in sql_rows}) == 80
        for r in sql_rows:
            exp_z = (r["x"] - exp_mean) / exp_scale
            assert math.isclose(r["norm"]["z"], exp_z, abs_tol=1e-6), f"norm z mismatch on {r['_id']}"
            assert r["norm"]["ver"] == "v1"
        print("  [3A] 2-stage Value reducers + Value field projection into per-row op PASSED (80 rows exact)")

        # 3D-1: Redefine normalize_row -> v2, run with keep=[norm_op_v2]!
        norm_op_v2 = fg.op(normalize_v2, name="normalize_row")
        t["norm"] = norm_op_v2(t.x, t.vec, calib_val, stats_val.mean, log_path)

        ev_b = len(read_events(log_path))
        j_keep = p.run(t.norm, keep=[norm_op_v2], name="norm_keep").wait(60)
        new_ev = read_events(log_path)[ev_b:]
        assert j_keep.status == "succeeded", f"keep failed: {p.sql('SELECT * FROM fg.errors').to_pylist()}"
        if any("norm_v2" in e for e in new_ev):
            print(f"  [3D-keep] BUG DETECTED: keep=[norm_op_v2] recomputed rows! count={new_ev.count('norm_v2')}")
        else:
            print("  [3D-keep] keep=[norm_op_v2] hit 100% cache (0 v2 executions) PASSED")
        kept_rows = p.sql("SELECT _id, norm FROM raw_features ORDER BY _pos").to_pylist()
        assert all(r["norm"]["ver"] == "v1" for r in kept_rows), "keep= did not preserve v1 values!"

        # 3D-2: Append 10 new rows and re-run WITHOUT keep= (Note: stats_val/calib_val are UNLISTED, so fixed!)
        new_10 = [
            {
                "id": f"f{i:03d}",
                "grp": grps[i % 4],
                "x": float(rng.normal(loc=10.0, scale=3.0)),
                "vec": rng.normal(size=4).astype(np.float32),
            }
            for i in range(80, 90)
        ]
        t.append(new_10)
        ev_b = len(read_events(log_path))
        j_app = p.run(t.norm, name="norm_append_persistent_keep").wait(60)
        new_ev = read_events(log_path)[ev_b:]
        assert j_app.status == "succeeded", f"append after keep failed: {p.sql('SELECT * FROM fg.errors').to_pylist()}"
        v2_runs = new_ev.count("norm_v2")
        app_rows = p.sql("SELECT _id, norm FROM raw_features ORDER BY _pos").to_pylist()
        v1_cnt = sum(1 for r in app_rows if r["norm"]["ver"] == "v1")
        v2_cnt = sum(1 for r in app_rows if r["norm"]["ver"] == "v2")
        print(f"  [3D-keep-persist] v2_runs={v2_runs} (expected 10), v1_cnt={v1_cnt} (exp 80), v2_cnt={v2_cnt} (exp 10)")
        if v2_runs != 10 or v1_cnt != 80 or v2_cnt != 10:
            print("  [3D-keep-persist] BUG DETECTED: persistent keep mapping did not work as expected!")
        else:
            print("  [3D-keep-persist] persistent keep mapping on appended rows PASSED!")

        # 3D-3: Sliced refresh={norm_op_v2: slice_a} (only grp == 'A' -> 23 rows: 20 old + 3 new)
        slice_a = p.view("slice_a", "SELECT _id FROM raw_features WHERE grp = 'A'")
        ev_b = len(read_events(log_path))
        j_slice = p.run(t.norm, refresh={norm_op_v2: slice_a}, name="norm_slice_refresh").wait(60)
        new_ev = read_events(log_path)[ev_b:]
        assert j_slice.status == "succeeded", f"sliced refresh failed: {p.sql('SELECT * FROM fg.errors').to_pylist()}"
        slice_rows = p.sql("SELECT _id, grp, norm FROM raw_features ORDER BY _pos").to_pylist()
        a_v2 = sum(1 for r in slice_rows if r["grp"] == "A" and r["norm"]["ver"] == "v2")
        a_total = sum(1 for r in slice_rows if r["grp"] == "A")
        non_a_old_v1 = sum(1 for r in slice_rows[:80] if r["grp"] != "A" and r["norm"]["ver"] == "v1")
        print(f"  [3D-slice] v2_runs={new_ev.count('norm_v2')} (exp {a_total}), A_v2={a_v2}/{a_total}, non_A_old_v1={non_a_old_v1}/60")
        assert a_v2 == a_total and non_a_old_v1 == 60, "sliced refresh corrupted non-slice or missed slice rows!"
        print("  [3D-slice] 1->1 sliced refresh PASSED")

        # 3D-4: Whole refresh=[norm_op_v2]
        ev_b = len(read_events(log_path))
        j_whole = p.run(t.norm, refresh=[norm_op_v2], name="norm_whole_refresh").wait(60)
        new_ev = read_events(log_path)[ev_b:]
        assert j_whole.status == "succeeded"
        whole_rows = p.sql("SELECT _id, norm FROM raw_features ORDER BY _pos").to_pylist()
        assert all(r["norm"]["ver"] == "v2" for r in whole_rows), "whole refresh missed rows!"
        assert new_ev.count("norm_v2") == 90, f"expected 90 recomputes, got {new_ev.count('norm_v2')}"
        print("  [3D-whole] 1->1 whole refresh=[op] PASSED (90/90 recomputed)")

        # 3D-5: 1->N Expansion keep= + sliced refresh with SHRINKING child count (4 -> 2 children!)
        docs = p.table("docs", [{"id": f"d{i}", "val": i + 1, "even": (i % 2 == 0)} for i in range(10)])
        exp_op_v1 = fg.op(expand_v1, name="expand_docs")
        chunks = p.table("chunks", exp_op_v1(docs.id, docs.val, log_path))
        j_exp1 = p.run(chunks, name="exp_v1").wait(60)
        assert j_exp1.status == "succeeded"
        ch1 = p.sql("SELECT _id, parent_id, idx, ver FROM chunks ORDER BY _pos").to_pylist()
        assert len(ch1) == 40, f"expected 40 chunks, got {len(ch1)}"

        # Redefine expand_docs -> v2 (2 children per parent) + keep=[exp_op_v2]
        exp_op_v2 = fg.op(expand_v2, name="expand_docs")
        chunks = p.table("chunks", exp_op_v2(docs.id, docs.val, log_path))
        ev_b = len(read_events(log_path))
        j_exp_keep = p.run(chunks, keep=[exp_op_v2], name="exp_keep").wait(60)
        new_ev = read_events(log_path)[ev_b:]
        assert j_exp_keep.status == "succeeded", f"1->N keep failed: {p.sql('SELECT * FROM fg.errors').to_pylist()}"
        ch_keep = p.sql("SELECT _id, parent_id, idx, ver FROM chunks ORDER BY _pos").to_pylist()
        print(f"  [3D-1N-keep] new_ev={len(new_ev)} (exp 0), chunks={len(ch_keep)} (exp 40), all_v1={all(r['ver']=='v1' for r in ch_keep)}")

        # Now sliced refresh on EVEN parents (d0, d2, d4, d6, d8) -> MUST shrink their children from 4 to 2!
        slice_even = p.view("slice_even", "SELECT _id FROM docs WHERE even = true")
        ev_b = len(read_events(log_path))
        j_exp_slice = p.run(chunks, refresh={exp_op_v2: slice_even}, name="exp_slice_shrink").wait(60)
        new_ev = read_events(log_path)[ev_b:]
        print(f"  [3D-1N-slice] status={j_exp_slice.status}, new_ev={new_ev}")
        if j_exp_slice.status != "succeeded":
            print(f"  [3D-1N-slice] BUG DETECTED: 1->N sliced refresh failed: {p.sql('SELECT * FROM fg.errors').to_pylist()}")
        else:
            ch_sl = p.sql("SELECT _id, parent_id, idx, ver FROM chunks ORDER BY _pos").to_pylist()
            by_p = {}
            for r in ch_sl:
                by_p.setdefault(r["parent_id"], []).append(r)
            even_counts = {f"d{i}": len(by_p.get(f"d{i}", [])) for i in range(0, 10, 2)}
            odd_counts = {f"d{i}": len(by_p.get(f"d{i}", [])) for i in range(1, 10, 2)}
            even_vers = {r["ver"] for i in range(0, 10, 2) for r in by_p.get(f"d{i}", [])}
            odd_vers = {r["ver"] for i in range(1, 10, 2) for r in by_p.get(f"d{i}", [])}
            print(f"  [3D-1N-slice] total={len(ch_sl)} (exp 30), even={even_counts} {even_vers}, odd={odd_counts} {odd_vers}")
            if len(ch_sl) != 30 or even_vers != {"v2"} or odd_vers != {"v1"}:
                print("  [3D-1N-slice] BUG DETECTED: 1->N sliced refresh did not cleanly shrink/reconcile children!")
            else:
                print("  [3D-1N-slice] 1->N sliced refresh with child tail shrinking PASSED!")


def run_part_3b_limit():
    print("\n=== Pipeline 3 (Part 3B): limit= Sampling Isolation & Full-Run Refusal ===")
    with tempfile.TemporaryDirectory(prefix="fg_p3_limit_") as tmp:
        tmp_path = Path(tmp)
        log_path = str(tmp_path / "events.log")
        p = fg.project("p3_limit", store=str(tmp_path / "store"))
        t = p.table("sampled_tbl", [{"id": f"s{i:02d}", "x": float(i)} for i in range(40)])
        f_op = fg.op(feat_op, name="feat_op")
        d_op = fg.op(downstream_op, name="downstream_op")
        t["feat"] = f_op(t.x, log_path)
        t["down"] = d_op(t.feat, log_path)

        # Limited run: limit=10
        j_lim = p.run(t.feat, limit=10, name="sample_10").wait(60)
        assert j_lim.status == "succeeded", f"limit run failed: {j_lim.status}"
        evs = read_events(log_path)
        assert len(evs) == 10, f"limit=10 ran {len(evs)} rows instead of 10!"
        non_null = p.sql("SELECT COUNT(feat) AS c FROM sampled_tbl").to_pylist()[0]["c"]
        assert non_null == 10, f"expected 10 non-null feat cells, got {non_null}"
        print("  [3B-1] limit=10 computed exact 10 rows PASSED")

        # Full run reading unlisted sampled upstream t.feat -> MUST refuse!
        try:
            p.run(t.down, name="illegal_full_on_sample")
            print("  [3B-2] BUG DETECTED: full run silently consumed sampled t.feat without refusal!")
        except ValueError as ex:
            print(f"  [3B-2] full run refused sampled upstream as required: {ex}")

        # Full run listing BOTH t.feat and t.down -> MUST reuse 10 cached feat cells and compute remaining 30!
        ev_b = len(read_events(log_path))
        j_full = p.run(t.feat, t.down, name="full_after_sample").wait(60)
        new_ev = read_events(log_path)[ev_b:]
        assert j_full.status == "succeeded"
        feat_runs = sum(1 for e in new_ev if e.startswith("feat:"))
        down_runs = sum(1 for e in new_ev if e.startswith("down:"))
        print(f"  [3B-3] full run after limit=10: feat_runs={feat_runs} (exp 30), down_runs={down_runs} (exp 40)")
        assert feat_runs == 30 and down_runs == 40, f"expected 30 feat + 40 down, got {feat_runs}, {down_runs}"
        rows = p.sql("SELECT _id, x, feat, down FROM sampled_tbl ORDER BY _pos").to_pylist()
        assert len(rows) == 40
        for r in rows:
            assert math.isclose(r["feat"], r["x"] * 3.0 + 1.0, abs_tol=1e-9)
            assert math.isclose(r["down"], r["feat"] * 2.0, abs_tol=1e-9)
        print("  [3B-3] full run reused 10 sampled cells + computed remaining 30 exact PASSED")


def run_part_3c_partial_failures():
    print("\n=== Pipeline 3 (Part 3C): Partial Row Failures & Downstream Propagation ===")
    with tempfile.TemporaryDirectory(prefix="fg_p3_fail_") as tmp:
        tmp_path = Path(tmp)
        log_path = str(tmp_path / "events.log")
        p = fg.project("p3_fail", store=str(tmp_path / "store"))
        bad_ids = {"s03", "s11", "s19", "s27", "s35"}
        rows = [{"id": f"s{i:02d}", "x": float(i), "corrupt": (f"s{i:02d}" in bad_ids)} for i in range(40)]
        t = p.table("sensor_data", rows)

        c_op = fg.op(clean_sensor, name="clean_sensor", retries=2)
        u_op = fg.op(use_clean, name="use_clean", retries=1)
        s_op = fg.op(sum_clean, name="sum_clean", retries=1)
        t["clean"] = c_op(t.x, t.corrupt, log_path)
        t["used"] = u_op(t.clean, log_path)
        total_val = s_op(t.clean)

        j1 = p.run(t.clean, t.used, name="partial_run").wait(60)
        print(f"  [3C-1] partial job status={j1.status}")
        assert j1.status == "partial", f"expected partial, got {j1.status}"
        errs = p.sql(f"SELECT op, _id, attempts, error_type, message FROM fg.errors WHERE job = '{j1.id}' ORDER BY _id").to_pylist()
        clean_errs = [e for e in errs if e["op"] == "clean_sensor"]
        assert len(clean_errs) == 5, f"expected 5 clean_sensor errors, got {len(clean_errs)}: {clean_errs}"
        assert all(e["attempts"] == 2 for e in clean_errs), f"expected attempts=2: {clean_errs}"
        assert {e["_id"] for e in clean_errs} == bad_ids

        # Verify downstream `used` computed ONLY the 35 good rows and NOT the 5 failed ones!
        used_rows = p.sql("SELECT _id, x, clean, used FROM sensor_data ORDER BY _pos").to_pylist()
        good_used = [r for r in used_rows if r["_id"] not in bad_ids]
        bad_used = [r for r in used_rows if r["_id"] in bad_ids]
        assert all(math.isclose(r["used"], r["x"] * 2.0 + 10.0, abs_tol=1e-9) for r in good_used)
        assert all(r["clean"] is None and r["used"] is None for r in bad_used), f"bad rows leaked downstream! {bad_used}"
        print("  [3C-1] partial failure (35 ok, 5 failed x 2 attempts, zero bad leak to downstream) PASSED")

        # Test what happens when a stream Value reducer reads t.clean while 5 cells are failed!
        j_red = p.run(total_val, name="reducer_on_partial").wait(60)
        print(f"  [3C-2] reducer reading partially-failed column: status={j_red.status}")
        if j_red.status == "succeeded":
            val_got = p.get(total_val)
            print(f"  [3C-2] WARNING/BUG? reducer succeeded on partially-failed column! val={val_got}")
        else:
            red_errs = p.sql(f"SELECT op, message FROM fg.errors WHERE job='{j_red.id}'").to_pylist()
            print(f"  [3C-2] reducer properly failed/partial on failed input cells: errs={red_errs}")

        # Fix the 5 corrupt rows and rerun!
        for bid in bad_ids:
            t.update(bid, corrupt=False)
        j2 = p.run(t.clean, t.used, total_val, name="recovered_run").wait(60)
        j2_errs = p.sql(f"SELECT * FROM fg.errors WHERE job='{j2.id}'").to_pylist()
        assert j2.status == "succeeded", f"recovered run failed: {j2.status}, errs={j2_errs}"
        all_rows = p.sql("SELECT _id, x, clean, used FROM sensor_data ORDER BY _pos").to_pylist()
        assert len(all_rows) == 40
        for r in all_rows:
            assert math.isclose(r["clean"], r["x"] * 2.0, abs_tol=1e-9)
            assert math.isclose(r["used"], r["x"] * 2.0 + 10.0, abs_tol=1e-9)
        exp_sum = sum(float(i) * 2.0 for i in range(40))
        got_sum = p.get(total_val)
        assert math.isclose(got_sum, exp_sum, abs_tol=1e-9), f"sum mismatch: {got_sum} vs {exp_sum}"
        print(f"  [3C-3] recovery after fixing 5 corrupt rows PASSED (40/40 ok, sum={got_sum})")


def run_part_3e_actor():
    print("\n=== Pipeline 3 (Part 3E): Checkpointed Stateful RL Bandit Actor ===")
    with tempfile.TemporaryDirectory(prefix="fg_p3_actor_") as tmp:
        tmp_path = Path(tmp)
        log_path = str(tmp_path / "actor.log")
        p = fg.project("p3_actor", store=str(tmp_path / "store"))
        bandit_op = fg.op(BanditActor, name="bandit_actor", init={"arms": 3, "log_path": log_path}, resume="state")
        a = p.actor("bandit_log", bandit_op, idle="5m")

        # 1. Send 5 pulls
        futs = [a.pull(i % 3, float(i + 1)) for i in range(5)]
        replies = [f.result(30) for f in futs]
        assert replies[-1]["steps"] == 5

        # 2. Calling stop() BEFORE checkpointing MUST raise (uncheckpointed calls would be lost!)
        try:
            a.stop()
            print("  [3E-1] BUG DETECTED: stop() succeeded despite 5 uncheckpointed calls!")
        except Exception as ex:
            print(f"  [3E-1] stop() properly refused uncheckpointed calls: {type(ex).__name__}: {ex}")

        # 3. Checkpoint -> stop() -> restart -> verify state preserved!
        st = a.checkpoint().result(30)
        assert isinstance(st, BanditState) and st.steps == 5
        a.stop()

        # Calling score() restarts actor from checkpoint!
        s0 = a.score(0).result(30)  # arm 0 had rewards 1.0, 4.0 -> mean 2.5
        s1 = a.score(1).result(30)  # arm 1 had rewards 2.0, 5.0 -> mean 3.5
        s2 = a.score(2).result(30)  # arm 2 had reward 3.0 -> mean 3.0
        assert math.isclose(s0, 2.5, abs_tol=1e-9), f"s0={s0}"
        assert math.isclose(s1, 3.5, abs_tol=1e-9), f"s1={s1}"
        assert math.isclose(s2, 3.0, abs_tol=1e-9), f"s2={s2}"
        print(f"  [3E-2] checkpoint + stop() + restart state restoration PASSED (s0={s0}, s1={s1}, s2={s2})")

        # 4. Remote exception reconstruction
        try:
            a.bad_call("invalid arm").result(30)
            raise AssertionError("expected ValueError from bad_call")
        except ValueError as ex:
            assert "invalid arm" in str(ex)
        print("  [3E-3] actor remote ValueError reconstruction PASSED")

        # 5. Uncheckpointed pull + SIGKILL (`os._exit(9)`) mid-call -> in-flight raises, later call restarts from checkpoint!
        r_tmp = a.pull(2, 100.0).result(30)
        assert r_tmp["steps"] == 6
        try:
            a.crash_now().result(30)
            raise AssertionError("expected error from crash_now()")
        except Exception as ex:
            print(f"  [3E-4] crash_now() raised immediately as expected: {type(ex).__name__}: {ex}")

        # Subsequent call MUST work and reflect last checkpoint (steps=5, arm 2 mean still 3.0, NOT 51.5!)
        s2_after = a.score(2).result(30)
        assert math.isclose(s2_after, 3.0, abs_tol=1e-9), f"expected 3.0 after crash rewind to ckpt, got {s2_after}"
        a.checkpoint().result(30)
        a.stop()
        print(f"  [3E-4] actor SIGKILL crash recovery to last checkpoint PASSED (s2={s2_after})")

        # 6. Inspect actor log table via SQL!
        log_rows = p.sql("SELECT * FROM bandit_log ORDER BY _pos").to_pylist()
        print(f"  [3E-5] actor SQL log table rows={len(log_rows)}, cols={list(log_rows[0].keys()) if log_rows else []}")
        assert len(log_rows) >= 8


if __name__ == "__main__":
    t0 = time.monotonic()
    run_part_3a_and_3d()
    run_part_3b_limit()
    run_part_3c_partial_failures()
    run_part_3e_actor()
    print(f"\nPIPELINE 3 FINISHED in {time.monotonic() - t0:.2f}s")
