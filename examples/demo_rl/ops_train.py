"""SFT, Reward Actor, and online GRPO RL ops for demo_rl (stdlib-only, exact-typed)."""

from __future__ import annotations

import hashlib
import math
from collections.abc import Iterator
from dataclasses import dataclass
from typing import TypedDict

_TARGET_WEIGHTS: tuple[float, float, float, float] = (0.88, 0.76, 0.68, 0.60)


class TrainClipRow(TypedDict):
    id: str
    speaker_id: str
    clean_text: str
    snr_db: float
    cer: float
    embedding: list[float]


class EvalRow(TypedDict):
    id: str
    audio: bytes
    reference: str
    speaker_id: str
    domain: str


class RunRecord(TypedDict):
    id: str
    stage: str
    lr: float
    steps: int
    num_examples: int


class MetricRecord(TypedDict):
    id: str
    stage: str
    step: int
    loss: float
    accuracy: float
    mean_reward: float


class CheckpointRecord(TypedDict):
    id: str
    stage: str
    step: int
    weights: list[float]
    val_loss: float


class RolloutRecord(TypedDict):
    id: str
    prompt_id: str
    prompt: str
    expected_keywords: list[str]
    candidate_idx: int
    response: str
    policy_features: list[float]


class ScoredRolloutRow(TypedDict):
    id: str
    prompt_id: str
    candidate_idx: int
    reward: float
    policy_features: list[float]


@dataclass(frozen=True)
class EvalReport:
    step: int
    win_rate: float
    avg_reward: float
    wer: float


def _hash_unit(key: str) -> float:
    raw = int(hashlib.blake2b(key.encode("utf-8"), digest_size=4).hexdigest(), 16)
    return raw / float(0xFFFFFFFF)


def _mse_loss(weights: list[float], target: tuple[float, float, float, float]) -> float:
    return sum((w - t) ** 2 for w, t in zip(weights, target)) / len(target)


def train_sft(
    clips: Iterator[TrainClipRow],
    lr: float = 0.15,
    steps: int = 12,
) -> Iterator[RunRecord | MetricRecord | CheckpointRecord]:
    """Run mini gradient descent on curated audio clips, streaming runs, metrics & ckpt."""
    rows = list(clips)
    n = max(1, len(rows))
    avg_snr = sum(r["snr_db"] for r in rows) / n if rows else 15.0
    avg_cer = sum(r["cer"] for r in rows) / n if rows else 0.08
    data_scale = min(1.2, max(0.7, (avg_snr / 18.0) * (1.0 - avg_cer)))

    yield RunRecord(id="sft_run_01", stage="sft", lr=lr, steps=steps, num_examples=len(rows))

    weights = [0.15, 0.10, 0.20, 0.12]
    loss = _mse_loss(weights, _TARGET_WEIGHTS)
    for step in range(1, steps + 1):
        grads = [2.0 * (w - t) * data_scale / len(weights) for w, t in zip(weights, _TARGET_WEIGHTS)]
        weights = [round(w - lr * g, 5) for w, g in zip(weights, grads)]
        loss = round(_mse_loss(weights, _TARGET_WEIGHTS), 5)
        acc = round(max(0.0, min(0.99, 1.0 - math.sqrt(loss))), 4)
        yield MetricRecord(
            id=f"sft_m_{step:03d}",
            stage="sft",
            step=step,
            loss=loss,
            accuracy=acc,
            mean_reward=round(0.4 + 0.5 * acc, 4),
        )

    yield CheckpointRecord(
        id=f"sft_ckpt_{steps:03d}",
        stage="sft",
        step=steps,
        weights=weights,
        val_loss=round(loss * 1.04, 5),
    )


def latest_checkpoint(ckpts: Iterator[CheckpointRecord]) -> CheckpointRecord:
    """N->1 Value reducer returning the highest-step checkpoint."""
    best = CheckpointRecord(
        id="init_ckpt_000",
        stage="init",
        step=0,
        weights=[0.20, 0.20, 0.20, 0.20],
        val_loss=0.35,
    )
    for ckpt in ckpts:
        if ckpt["step"] >= best["step"]:
            best = ckpt
    return best


class RewardScorer:
    """Long-lived stateful actor scoring prompt/response rollouts deterministically."""

    def __init__(self, length_weight: float = 0.35, keyword_weight: float = 0.65) -> None:
        self.length_weight = length_weight
        self.keyword_weight = keyword_weight

    def __call__(
        self,
        prompt: str,
        response: str,
        expected_keywords: list[str],
    ) -> float:
        resp_lower = response.lower()
        hits = sum(1 for kw in expected_keywords if kw.lower() in resp_lower)
        kw_score = hits / max(1, len(expected_keywords))
        words = len(response.split())
        len_score = math.exp(-((words - 12.0) ** 2) / 72.0)
        prompt_bonus = 0.05 if prompt.split()[0].lower() in resp_lower else 0.0
        reward = self.keyword_weight * kw_score + self.length_weight * len_score + prompt_bonus
        return round(max(0.0, min(1.0, reward)), 4)


def generate_rollouts(
    prompt_id: str,
    prompt: str,
    expected_keywords: list[str],
    ckpt: CheckpointRecord,
    group_size: int = 4,
) -> Iterator[RolloutRecord]:
    """Sample `group_size` candidate responses per prompt using current checkpoint weights."""
    weights = ckpt["weights"]
    mean_w = sum(weights) / max(1, len(weights))
    for k in range(max(2, group_size)):
        u = _hash_unit(f"{prompt_id}:{ckpt['step']}:{k}")
        # Higher policy weight + favorable sample includes more expected keywords.
        quality = min(1.0, max(0.0, 0.65 * mean_w + 0.35 * u))
        n_kw = max(0, min(len(expected_keywords), round(quality * len(expected_keywords))))
        chosen = expected_keywords[:n_kw]
        body = " ".join(chosen) if chosen else "generic baseline output"
        response = f"Answer for {prompt_id}: {body} verified at step {ckpt['step']}."
        feats = [round(w * (0.7 + 0.6 * quality) - 0.1 * (k % 2), 5) for w in weights]
        yield RolloutRecord(
            id=f"roll_{prompt_id}_{ckpt['step']:03d}_{k}",
            prompt_id=prompt_id,
            prompt=prompt,
            expected_keywords=expected_keywords,
            candidate_idx=k,
            response=response,
            policy_features=feats,
        )


def grpo_step(
    rollouts: Iterator[ScoredRolloutRow],
    ckpt: CheckpointRecord,
    lr: float = 0.12,
) -> Iterator[CheckpointRecord | MetricRecord]:
    """Apply group-relative policy optimization (GRPO) to update checkpoint weights."""
    groups: dict[str, list[ScoredRolloutRow]] = {}
    for row in rollouts:
        groups.setdefault(row["prompt_id"], []).append(row)

    weights = list(ckpt["weights"])
    grad = [0.0] * len(weights)
    total_rewards: list[float] = []
    n_adv = 0

    for rows in groups.values():
        rewards = [r["reward"] for r in rows]
        total_rewards.extend(rewards)
        mean_r = sum(rewards) / max(1, len(rewards))
        var_r = sum((r - mean_r) ** 2 for r in rewards) / max(1, len(rewards))
        std_r = math.sqrt(var_r)
        for row in rows:
            adv = (row["reward"] - mean_r) / (std_r + 1e-6)
            for j, feat in enumerate(row["policy_features"][: len(grad)]):
                grad[j] += adv * feat
            n_adv += 1

    scale = max(1, n_adv)
    # Combine GRPO advantage signal with mild KL pull toward target region for stability.
    new_weights = [
        round(
            max(0.05, min(0.99, w + lr * (g / scale) + 0.08 * (t - w))),
            5,
        )
        for w, g, t in zip(weights, grad, _TARGET_WEIGHTS)
    ]
    next_step = ckpt["step"] + 1
    val_loss = round(_mse_loss(new_weights, _TARGET_WEIGHTS), 5)
    mean_reward = round(sum(total_rewards) / max(1, len(total_rewards)), 4)

    yield MetricRecord(
        id=f"grpo_m_{next_step:03d}",
        stage="grpo",
        step=next_step,
        loss=val_loss,
        accuracy=round(max(0.0, min(0.99, 1.0 - math.sqrt(val_loss))), 4),
        mean_reward=mean_reward,
    )
    yield CheckpointRecord(
        id=f"grpo_ckpt_{next_step:03d}",
        stage="grpo",
        step=next_step,
        weights=new_weights,
        val_loss=val_loss,
    )


def eval_policy(
    eval_rows: Iterator[EvalRow],
    ckpt: CheckpointRecord,
) -> EvalReport:
    """N->1 Value reducer evaluating checkpoint weights against the frozen gold_eval set."""
    rows = list(eval_rows)
    dist = math.sqrt(_mse_loss(ckpt["weights"], _TARGET_WEIGHTS))
    quality = max(0.0, min(1.0, 1.0 - dist))
    if not rows:
        return EvalReport(step=ckpt["step"], win_rate=0.0, avg_reward=0.0, wer=1.0)

    wins = 0
    reward_sum = 0.0
    wer_sum = 0.0
    for row in rows:
        difficulty = 0.15 + 0.35 * _hash_unit(f"{row['id']}:{row['domain']}")
        score = min(1.0, max(0.0, quality * 0.92 + 0.08 * (1.0 - difficulty)))
        if score >= 0.62:
            wins += 1
        reward_sum += score
        wer_sum += max(0.01, round(0.28 * (1.0 - score), 4))

    n = len(rows)
    return EvalReport(
        step=ckpt["step"],
        win_rate=round(wins / n, 4),
        avg_reward=round(reward_sum / n, 4),
        wer=round(wer_sum / n, 4),
    )
