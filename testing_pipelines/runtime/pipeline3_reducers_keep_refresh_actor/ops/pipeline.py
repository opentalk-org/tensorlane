import math
from collections.abc import Iterator

import numpy as np

from ops._types import (
    BanditPull,
    BanditState,
    CalibParams,
    DocItem,
    ExpandedChunk,
    FeatureRow,
    FeatureStats,
    NormalizedFeature,
    SampleItem,
    SensorReading,
)


def make_feature_rows(count: int, seed: int) -> Iterator[FeatureRow]:
    rng = np.random.default_rng(seed)
    for i in range(count):
        yield FeatureRow(
            f"f{i:03d}",
            "ABCD"[i % 4],
            float(rng.normal(loc=10.0, scale=3.0)),
            rng.normal(size=4).astype(np.float32).tolist(),
        )


def compute_stats(xs: Iterator[float]) -> FeatureStats:
    # Welford's recurrence avoids materializing the full stream.
    n = 0
    mean = m2 = 0.0
    low, high = math.inf, -math.inf
    for n, x in enumerate(xs, 1):
        delta = x - mean
        mean += delta / n
        m2 += delta * (x - mean)
        low = min(low, x)
        high = max(high, x)
    if n == 0:
        raise ValueError("calibration requires at least one sample")
    return FeatureStats(mean, math.sqrt(m2 / n), n, low, high)


def calibrate_params(stats: FeatureStats, prior: float) -> CalibParams:
    if stats.std + prior <= 0:
        raise ValueError("scale must be positive")
    return CalibParams(stats.mean, stats.std + prior, stats.n)


class CalibratedScorer:
    def __init__(self, weight: float):
        self.weight = weight

    def __call__(self, x: float, calib: CalibParams) -> float:
        return self.weight * (x - calib.center) / calib.scale


def normalize(
    row: FeatureRow, calib: CalibParams, raw_mean: float, revision: int
) -> NormalizedFeature:
    if revision not in (1, 2):
        raise ValueError(f"unknown revision {revision}")
    z = (row.x - calib.center) / calib.scale
    vec = (np.asarray(row.vec, dtype=np.float32) - np.float32(raw_mean)) / np.float32(calib.scale)
    return NormalizedFeature(
        row.id, row.grp, z if revision == 1 else z + 100, vec.tolist(), f"v{revision}"
    )


def make_docs(count: int) -> Iterator[DocItem]:
    for i in range(count):
        yield DocItem(f"d{i}", i + 1, i % 2 == 0)


def expand(doc: DocItem, revision: int) -> Iterator[ExpandedChunk]:
    width, factor = {1: (4, 10), 2: (2, 100)}[revision]
    for i in range(width):
        yield ExpandedChunk(
            f"{doc.id}-c{i}", doc.even, doc.id, i, doc.val * factor + i, f"v{revision}"
        )


def samples(count: int) -> Iterator[SampleItem]:
    for i in range(count):
        yield SampleItem(f"s{i}", float(i))


def feat_op(x: float) -> float:
    return x * 3 + 1


def downstream_op(feat: float) -> float:
    return 2 * feat


def sensors(count: int, corrupt_index: int) -> Iterator[SensorReading]:
    for i in range(count):
        yield SensorReading(f"sn{i}", float(i + 1), i == corrupt_index)


def clean_sensor(x: float, corrupt: bool) -> float:
    if corrupt:
        raise ValueError(f"corrupt sensor reading x={x}")
    return x * 2


def use_clean(value: float) -> float:
    return value + 10


def sum_clean(values: Iterator[float]) -> float:
    return math.fsum(values)


class BanditActor:
    def __init__(self, arms: int):
        self.counts = [0] * arms
        self.rewards = [0.0] * arms
        self.steps = 0

    def __call__(self, arm: int, reward: float) -> BanditPull:
        if not 0 <= arm < len(self.counts):
            raise ValueError(f"invalid arm {arm}")
        self.counts[arm] += 1
        self.rewards[arm] += reward
        self.steps += 1
        return BanditPull(arm, self.counts[arm], self.score(arm), self.steps)

    def score(self, arm: int) -> float:
        return self.rewards[arm] / self.counts[arm] if self.counts[arm] else 0.0

    def checkpoint(self) -> BanditState:
        return BanditState(self.counts.copy(), self.rewards.copy(), self.steps)

    def restore(self, state: BanditState) -> None:
        if (
            len(state.counts) != len(self.counts)
            or len(state.rewards) != len(self.counts)
            or sum(state.counts) != state.steps
        ):
            raise ValueError("invalid bandit state")
        self.counts = state.counts.copy()
        self.rewards = state.rewards.copy()
        self.steps = state.steps
