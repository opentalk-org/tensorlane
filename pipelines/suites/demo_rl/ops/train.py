"""SFT, Reward Actor, and online GRPO RL ops for demo_rl (stdlib-only, exact-typed)."""

from __future__ import annotations

import hashlib
import math
from collections.abc import Iterator
from itertools import islice

from ops._types import (
    CheckpointRecord,
    EvalReport,
    GoldEval,
    MetricRecord,
    RlBatch,
    RlPrompt,
    RlSample,
    RolloutRecord,
    RunRecord,
    SftBatch,
    SftSample,
)
from ops.audio import _decode_pcm16_wav

_TARGET_WEIGHTS: tuple[float, float, float, float] = (0.88, 0.76, 0.68, 0.60)


def _hash_u32(key: str) -> int:
    return int(hashlib.blake2b(key.encode("utf-8"), digest_size=4).hexdigest(), 16)


def _hash_unit(key: str) -> float:
    return _hash_u32(key) / float(0xFFFFFFFF)


def _mse_loss(weights: list[float], target: tuple[float, float, float, float]) -> float:
    return sum((w - t) ** 2 for w, t in zip(weights, target)) / len(target)


def preprocess_sft(audio: bytes, clean_text: str, embedding: list[float]) -> SftSample:
    """Compute 4-band frame energies, text token IDs, and 4-dim target vector."""
    pcm = _decode_pcm16_wav(audio)
    step = max(1, len(pcm) // 4)
    energies: list[float] = []
    for i in range(4):
        seg = pcm[i * step : (i + 1) * step]
        rms = math.sqrt(sum(s * s for s in seg) / max(1, len(seg))) if seg else 0.0
        energies.append(round(min(1.0, rms / 16384.0), 5))
    words = clean_text.split()
    token_ids = [1 + (_hash_u32(w) % 4095) for w in words] if words else [1]
    base = (
        [(embedding[2 * i] + embedding[2 * i + 1]) * 0.5 for i in range(4)]
        if len(embedding) >= 8
        else list(embedding[:4]) + [0.5] * max(0, 4 - len(embedding))
    )
    target_vec = [round(max(0.1, min(0.95, 0.5 + 0.5 * v)), 5) for v in base]
    return SftSample(
        frame_energies=energies, token_ids=token_ids, target_vec=target_vec
    )


def collate_sft(rows: Iterator[SftSample], batch_size: int = 4) -> Iterator[SftBatch]:
    """Pack preprocessed SFT samples into padded mini-batches."""
    if batch_size < 1:
        raise ValueError("batch_size must be positive")
    idx = 0
    while chunk := list(islice(rows, batch_size)):
        idx += 1
        n = len(chunk)
        features = [
            round(sum(s.frame_energies[j] for s in chunk) / n, 5) for j in range(4)
        ]
        target_vec = [
            round(sum(s.target_vec[j] for s in chunk) / n, 5) for j in range(4)
        ]
        yield SftBatch(
            id=f"sft_batch_{idx - 1:03d}",
            batch_size=n,
            mean_energy=round(sum(features) / 4.0, 5),
            token_counts=[len(s.token_ids) for s in chunk] + [0] * (batch_size - n),
            features=features,
            target_vec=target_vec,
        )


def train_sft(
    rows: Iterator[SftBatch],
    lr: float = 0.15,
    steps: int = 12,
) -> Iterator[RunRecord | MetricRecord | CheckpointRecord]:
    """Run mini-batch gradient descent on collated SFT batches, streaming runs, metrics & ckpt."""
    if steps < 1:
        raise ValueError("steps must be positive")
    # Only the first steps batches participate, even when the stream is longer.
    batches = list(islice(rows, steps))
    if not batches:
        raise ValueError("no clips passed QC")
    total = sum(b.batch_size for b in batches) + sum(b.batch_size for b in rows)
    yield RunRecord(
        id="sft_run_01", stage="sft", lr=lr, steps=steps, num_examples=total
    )
    weights = [0.15, 0.10, 0.20, 0.12]
    loss = _mse_loss(weights, _TARGET_WEIGHTS)
    for step in range(1, steps + 1):
        b = batches[(step - 1) % len(batches)]
        target = [0.85 * t + 0.15 * tv for t, tv in zip(_TARGET_WEIGHTS, b.target_vec)]
        scale = 0.85 + 0.3 * min(1.0, b.mean_energy)
        grads = [2.0 * (w - t) * scale / len(weights) for w, t in zip(weights, target)]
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
    best = max(ckpts, key=lambda c: c.step, default=None)
    if best is None or len(best.weights) != len(_TARGET_WEIGHTS):
        raise ValueError("missing or malformed checkpoint")
    return best


class RewardScorer:
    """Long-lived stateful actor scoring prompt/response rollouts deterministically."""

    def __init__(
        self, length_weight: float = 0.35, keyword_weight: float = 0.65
    ) -> None:
        self.length_weight = length_weight
        self.keyword_weight = keyword_weight

    def __call__(
        self, prompt: str, response: str, expected_keywords: list[str]
    ) -> float:
        resp_lower = response.lower()
        hits = sum(1 for kw in expected_keywords if kw.lower() in resp_lower)
        kw_score = hits / max(1, len(expected_keywords))
        len_score = math.exp(-((len(response.split()) - 12.0) ** 2) / 72.0)
        words = prompt.split()
        bonus = 0.05 if words and words[0].lower() in resp_lower else 0.0
        return round(
            max(
                0.0,
                min(
                    1.0,
                    self.keyword_weight * kw_score
                    + self.length_weight * len_score
                    + bonus,
                ),
            ),
            4,
        )


def generate_rollouts(
    prompts: Iterator[RlPrompt],
    ckpts: Iterator[CheckpointRecord],
    group_size: int = 4,
) -> Iterator[RolloutRecord]:
    """Stream prompts through the active checkpoint, emitting `group_size` rollouts each."""
    ckpt = latest_checkpoint(ckpts)
    weights, step = ckpt.weights, ckpt.step
    mean_w = sum(weights) / max(1, len(weights))
    for row in prompts:
        pid, expected = row.id, row.expected_keywords
        for k in range(max(2, group_size)):
            quality = min(
                1.0, max(0.0, 0.65 * mean_w + 0.35 * _hash_unit(f"{pid}:{step}:{k}"))
            )
            n_kw = max(0, min(len(expected), round(quality * len(expected))))
            body = " ".join(expected[:n_kw]) if n_kw else "generic baseline output"
            yield RolloutRecord(
                id=f"roll_{pid}_{step:03d}_{k}",
                prompt_id=pid,
                prompt=row.prompt,
                expected_keywords=expected,
                candidate_idx=k,
                response=f"Answer for {pid}: {body} verified at step {step}.",
                policy_features=[
                    round(w * (0.7 + 0.6 * quality) - 0.1 * (k % 2), 5) for w in weights
                ],
            )


def preprocess_rl(
    prompt_id: str, prompt: str, response: str, reward: float
) -> RlSample:
    """Extract token length and 4-dim response features for RL batch collation."""
    p_words = {w.lower().strip(".,?!") for w in prompt.split()}
    r_words = [w.lower().strip(".,?!") for w in response.split()]
    n = max(1, len(r_words))
    features = [
        round(min(1.0, len(r_words) / 24.0), 5),
        round(sum(1 for w in r_words if w in p_words) / n, 5),
        round(len(set(r_words)) / n, 5),
        round(0.5 * reward + 0.5 * _hash_unit(f"{prompt_id}:{response}"), 5),
    ]
    return RlSample(
        prompt_id=prompt_id,
        token_len=len(r_words),
        response_features=features,
        reward=reward,
    )


def collate_rl(rows: list[RlSample]) -> RlBatch:
    """One bounded rollout group per prompt, including ties."""
    n = len(rows)
    if not n or any(row.prompt_id != rows[0].prompt_id for row in rows):
        raise ValueError("a batch must contain one prompt group")
    mean = sum(row.reward for row in rows) / n
    std = math.sqrt(sum((row.reward - mean) ** 2 for row in rows) / n)
    adv = [round((row.reward - mean) / (std + 1e-6), 5) for row in rows]
    return RlBatch(
        id=f"rl_batch_{rows[0].prompt_id}",
        prompt_ids=[row.prompt_id for row in rows],
        batch_size=n,
        advantages=adv,
        mean_reward=round(mean, 4),
        features=[
            round(
                sum(
                    a * row.response_features[j]
                    for row, a in zip(rows, adv, strict=True)
                )
                / n,
                5,
            )
            for j in range(4)
        ],
        token_lens=[row.token_len for row in rows],
    )


def grpo_step(
    rows: Iterator[RlBatch],
    ckpts: Iterator[CheckpointRecord],
    lr: float = 0.12,
) -> Iterator[CheckpointRecord | MetricRecord]:
    """Apply group-relative policy optimization (GRPO) over collated RL mini-batches."""
    ckpt = latest_checkpoint(ckpts)
    weights, grad = list(ckpt.weights), [0.0] * len(ckpt.weights)
    reward_sum, total = 0.0, 0
    for batch in rows:
        n = max(1, batch.batch_size)
        total += n
        reward_sum += batch.mean_reward * n
        for j, feat in enumerate(batch.features[: len(grad)]):
            grad[j] += feat * n
    if not total:
        raise ValueError("no rollouts to train on")
    scale = total
    new_weights = [
        round(max(0.05, min(0.99, w + lr * (g / scale) + 0.08 * (t - w))), 5)
        for w, g, t in zip(weights, grad, _TARGET_WEIGHTS)
    ]
    next_step = ckpt.step + 1
    val_loss = round(_mse_loss(new_weights, _TARGET_WEIGHTS), 5)
    yield MetricRecord(
        id=f"grpo_m_{next_step:03d}",
        stage="grpo",
        step=next_step,
        loss=val_loss,
        accuracy=round(max(0.0, min(0.99, 1.0 - math.sqrt(val_loss))), 4),
        mean_reward=round(reward_sum / scale, 4),
    )
    yield CheckpointRecord(
        id=f"grpo_ckpt_{next_step:03d}",
        stage="grpo",
        step=next_step,
        weights=new_weights,
        val_loss=val_loss,
    )


def eval_policy(
    eval_rows: Iterator[GoldEval], ckpts: Iterator[CheckpointRecord]
) -> EvalReport:
    """N->1 Value reducer evaluating the latest checkpoint against gold_eval."""
    ckpt = latest_checkpoint(ckpts)
    quality = max(
        0.0, min(1.0, 1.0 - math.sqrt(_mse_loss(ckpt.weights, _TARGET_WEIGHTS)))
    )
    n = wins = 0
    total = errors = 0.0
    for r in eval_rows:
        score = min(
            1.0,
            max(
                0.0,
                quality * 0.92
                + 0.08 * (0.85 - 0.35 * _hash_unit(f"{r.id}:{r.domain}")),
            ),
        )
        n += 1
        wins += score >= 0.62
        total += score
        errors += max(0.01, round(0.28 * (1.0 - score), 4))
    if not n:
        raise ValueError("missing evaluation set")
    return EvalReport(
        step=ckpt.step,
        win_rate=round(wins / n, 4),
        avg_reward=round(total / n, 4),
        wer=round(errors / n, 4),
    )
