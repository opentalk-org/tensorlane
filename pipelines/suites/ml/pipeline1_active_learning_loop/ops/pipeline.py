import math
from collections.abc import Iterator

import numpy as np

from ops._types import PolicyUpdate, RolloutEval, SeedRow


def make_seeds(count: int, seed: int) -> Iterator[SeedRow]:
    rng = np.random.default_rng(seed)
    true_w = np.array([1.2, -0.8, 0.5, -0.3], dtype=np.float32)
    for i in range(count):
        x = rng.normal(size=4).astype(np.float32)
        yield SeedRow(
            f"s{i}", x.tolist(), float(np.dot(true_w, x) + 0.4), "A" if i % 2 == 0 else "B"
        )


def initialize() -> PolicyUpdate:
    return PolicyUpdate(
        "pol-0", 0, np.array([0.5, -0.25, 0.1, 0.2], dtype=np.float32).tolist(), 0.0
    )


def latest_policy(rows: Iterator[PolicyUpdate]) -> PolicyUpdate:
    return max(rows, key=lambda policy: policy.step)


def rollout_actor(policy: PolicyUpdate, seeds: list[SeedRow]) -> Iterator[RolloutEval]:
    weights = np.asarray(policy.weights, dtype=np.float32)
    for seed in seeds:
        pred = float(np.dot(weights, np.asarray(seed.x, dtype=np.float32)) + policy.bias)
        loss = (pred - seed.target) ** 2
        yield RolloutEval(
            f"ev-{policy.step}-{seed.id}",
            policy.step,
            seed.id,
            seed.x,
            pred,
            seed.target,
            loss,
            loss * (1 + 0.1 * policy.step),
        )


def train_policy(
    policies: Iterator[PolicyUpdate],
    hard_samples: Iterator[RolloutEval],
    batch_per_step: int,
    lr: float,
) -> tuple[list[PolicyUpdate], list[float]]:
    # At most four updates survive the bounded loop. The seed is a distinct writer.
    seed = next(policies)
    history = list(policies)
    current = history[-1] if history else seed
    weights = np.asarray(current.weights, dtype=np.float32)
    grad = np.zeros_like(weights)
    bias_grad = loss = 0.0
    selected = 0
    for sample in hard_samples:
        if sample.step != current.step:
            raise ValueError(f"stale evaluation at step {sample.step}")
        if selected < batch_per_step:
            err = sample.pred - sample.target
            grad += err * np.asarray(sample.x, dtype=np.float32)
            bias_grad += err
            loss += sample.loss
            selected += 1
    if selected == 0 or selected != batch_per_step:
        raise ValueError(f"expected {batch_per_step} hard samples, found {selected}")
    step = current.step + 1
    weights -= lr * (grad / selected)
    bias = current.bias - lr * (bias_grad / selected)
    history.append(PolicyUpdate(f"pol-{step}", step, weights.tolist(), bias))
    return history, [round(loss / selected, 6)]


def calibrate_loss_batch(losses: list[float], steps: list[int]) -> list[float]:
    return [math.log1p(loss) * (1 + 0.05 * step) for loss, step in zip(losses, steps, strict=True)]
