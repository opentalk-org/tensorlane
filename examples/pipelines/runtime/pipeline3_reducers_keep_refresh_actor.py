"""Pipeline 3: Multi-Stage Value Reducers + Feature Normalization + limit= + Partial Failures + keep=/refresh= + Actor."""

import dataclasses
import os
import tempfile
import time
from collections.abc import Iterator
from pathlib import Path
from typing import TypedDict

import numpy as np

import fieldgraph as fg

_LANE = __import__("os").path.splitext(__file__)[0] + ".tlane"

TRUN_PATH = str(Path(__file__).with_suffix(".trun"))


def log_event(log_path: str, msg: str) -> None:
    Path(log_path).parent.mkdir(parents=True, exist_ok=True)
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


class FeatureStats(TypedDict):
    mean: float
    std: float
    n: int
    min_x: float
    max_x: float


class NormalizedFeature(TypedDict):
    z: float
    v_norm: np.ndarray
    ver: str


class ExpandedChunk(TypedDict):
    id: str
    parent_id: str
    idx: int
    score: int
    ver: str


class BanditPullResult(TypedDict):
    arm: int
    count: int
    mean: float
    steps: int


def compute_stats(xs: Iterator[float], log_path: str) -> FeatureStats:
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


def normalize_v1(x: float, vec: np.ndarray, calib: CalibParams, raw_mean: float, log_path: str) -> NormalizedFeature:
    log_event(log_path, "norm_v1")
    z = (float(x) - calib.center) / calib.scale
    v_norm = ((np.asarray(vec, dtype=np.float32) - np.float32(raw_mean)) / np.float32(calib.scale)).astype(np.float32)
    return {"z": float(z), "v_norm": v_norm, "ver": "v1"}


def normalize_v2(x: float, vec: np.ndarray, calib: CalibParams, raw_mean: float, log_path: str) -> NormalizedFeature:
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


# ── Part 3D: 1->N expansion keep & sliced refresh ───────────────────────────────


def expand_v1(doc_id: str, val: int, log_path: str) -> Iterator[ExpandedChunk]:
    log_event(log_path, f"exp_v1:{doc_id}")
    for k in range(4):
        yield {"id": f"{doc_id}-c{k}", "parent_id": doc_id, "idx": k, "score": val * 10 + k, "ver": "v1"}


def expand_v2(doc_id: str, val: int, log_path: str) -> Iterator[ExpandedChunk]:
    log_event(log_path, f"exp_v2:{doc_id}")
    for k in range(2):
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

    def __call__(self, arm: int) -> float:
        return self.score(arm)

    def pull(self, arm: int, reward: float) -> BanditPullResult:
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


# ── Seed Helpers ────────────────────────────────────────────────────────────────


def make_feature_rows(n: int = 20) -> list[dict]:
    rng = np.random.default_rng(7)
    grps = ["A", "B", "C", "D"]
    return [
        {
            "id": f"f{i:03d}",
            "grp": grps[i % 4],
            "x": float(rng.normal(loc=10.0, scale=3.0)),
            "vec": rng.normal(size=4).astype(np.float32),
        }
        for i in range(n)
    ]


def main() -> None:
    t0 = time.monotonic()
    for lp in ("/tmp/fg_p3_red_events.log", "/tmp/fg_p3_red_actor.log"):
        if os.path.exists(lp):
            os.unlink(lp)

    with tempfile.TemporaryDirectory(prefix="fg_p3_red_") as tmp:
        p = fg.project("p3_reducers", store=os.path.join(tmp, "store"))
        ns = "p3_reducers.pipeline3_reducers_keep_refresh_actor"
        feat_rows = make_feature_rows(20)
        p.append(_LANE, f"{ns}.calib_split", feat_rows)
        p.append(_LANE, f"{ns}.raw_features", feat_rows)
        p.append(_LANE, f"{ns}.docs", [{"id": f"d{i}", "val": i + 1, "even": i % 2 == 0} for i in range(8)])
        p.append(_LANE, f"{ns}.sampled_tbl", [{"id": f"s{i}", "x": float(i)} for i in range(20)])
        p.append(_LANE, f"{ns}.sensor_data", [{"id": f"sn{i}", "x": float(i + 1), "corrupt": False} for i in range(10)])

        chk = p.check_lane(TRUN_PATH)
        assert chk["ok"], chk
        pln = p.plan_lane(TRUN_PATH)
        print(f"[plan] {pln}")

        for target in ("norm_v1", "exp_v1", "sample_10", "full_after_sample", "recovered_run"):
            job = p.run_lane(TRUN_PATH, target=target).wait(60)
            assert job.status == "succeeded", (
                f"{target} failed: {job.status}, errors={p.sql(_LANE, 'SELECT * FROM fg.errors').to_pylist()}"
            )

        norm_rows = p.sql(_LANE, f"SELECT _id, norm FROM {ns}.raw_features").to_pylist()
        chunk_rows = p.sql(_LANE, f"SELECT _id FROM {ns}.chunks").to_pylist()
        print(
            f"REDUCERS FINISHED in {time.monotonic() - t0:.2f}s "
            f"(norm_rows={len(norm_rows)}, chunks={len(chunk_rows)})"
        )


if __name__ == "__main__":
    main()
