"""SFT, Reward Actor, and online GRPO RL ops for demo_rl (stdlib-only, exact-typed)."""

from __future__ import annotations

import hashlib
import io
import math
import struct
import wave
from collections.abc import Iterator
from dataclasses import dataclass
from typing import TypedDict

_TARGET_WEIGHTS: tuple[float, float, float, float] = (0.88, 0.76, 0.68, 0.60)


class SftSample(TypedDict):
    frame_energies: list[float]
    token_ids: list[int]
    target_vec: list[float]


class SftBatch(TypedDict):
    id: str
    batch_size: int
    mean_energy: float
    token_counts: list[int]
    features: list[float]
    target_vec: list[float]


class HardPromptRecord(TypedDict):
    id: str
    prompt: str
    expected_keywords: list[str]
    difficulty: float


class EvalRow(TypedDict):
    id: str
    audio: bytes
    reference: str
    speaker_id: str
    domain: str


@dataclass
class RunRecord:
    id: str
    stage: str
    lr: float
    steps: int
    num_examples: int


@dataclass
class MetricRecord:
    id: str
    stage: str
    step: int
    loss: float
    accuracy: float
    mean_reward: float


@dataclass
class CheckpointRecord:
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


class RlSample(TypedDict):
    prompt_id: str
    token_len: int
    response_features: list[float]
    reward: float


class RlBatch(TypedDict):
    id: str
    prompt_ids: list[str]
    batch_size: int
    advantages: list[float]
    mean_reward: float
    features: list[float]
    token_lens: list[int]


@dataclass(frozen=True)
class EvalReport:
    step: int
    win_rate: float
    avg_reward: float
    wer: float


def _hash_u32(key: str) -> int:
    return int(hashlib.blake2b(key.encode("utf-8"), digest_size=4).hexdigest(), 16)


def _hash_unit(key: str) -> float:
    return _hash_u32(key) / float(0xFFFFFFFF)


def _mse_loss(weights: list[float], target: tuple[float, float, float, float]) -> float:
    return sum((w - t) ** 2 for w, t in zip(weights, target)) / len(target)


def preprocess_sft(audio: bytes, clean_text: str, embedding: list[float]) -> SftSample:
    """Compute 4-band frame energies, text token IDs, and 4-dim target vector."""
    with wave.open(io.BytesIO(audio), "rb") as wf:
        raw = wf.readframes(wf.getnframes())
    pcm = struct.unpack(f"<{len(raw) // 2}h", raw)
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
    return SftSample(frame_energies=energies, token_ids=token_ids, target_vec=target_vec)


def collate_sft(rows: Iterator[SftSample], batch_size: int = 4) -> Iterator[SftBatch]:
    """Pack preprocessed SFT samples into padded mini-batches."""
    bs = max(1, batch_size)
    all_rows = list(rows)
    for idx in range(0, len(all_rows), bs):
        chunk = all_rows[idx : idx + bs]
        n = len(chunk)
        features = [round(sum(s["frame_energies"][j] for s in chunk) / n, 5) for j in range(4)]
        target_vec = [round(sum(s["target_vec"][j] for s in chunk) / n, 5) for j in range(4)]
        yield SftBatch(
            id=f"sft_batch_{idx // bs:03d}",
            batch_size=n,
            mean_energy=round(sum(features) / 4.0, 5),
            token_counts=[len(s["token_ids"]) for s in chunk] + [0] * (bs - n),
            features=features,
            target_vec=target_vec,
        )


def train_sft(
    rows: Iterator[SftBatch],
    lr: float = 0.15,
    steps: int = 12,
) -> Iterator[RunRecord | MetricRecord | CheckpointRecord]:
    """Run mini-batch gradient descent on collated SFT batches, streaming runs, metrics & ckpt."""
    batches = list(rows)
    yield RunRecord(
        id="sft_run_01", stage="sft", lr=lr, steps=steps, num_examples=sum(b["batch_size"] for b in batches)
    )
    weights = [0.15, 0.10, 0.20, 0.12]
    loss = _mse_loss(weights, _TARGET_WEIGHTS)
    for step in range(1, steps + 1):
        b = batches[(step - 1) % len(batches)] if batches else None
        target = (
            [0.85 * t + 0.15 * tv for t, tv in zip(_TARGET_WEIGHTS, b["target_vec"])]
            if b
            else list(_TARGET_WEIGHTS)
        )
        scale = 0.85 + 0.3 * min(1.0, b["mean_energy"]) if b else 1.0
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
        id=f"sft_ckpt_{steps:03d}", stage="sft", step=steps, weights=weights, val_loss=round(loss * 1.04, 5)
    )


def latest_checkpoint(ckpts: Iterator[CheckpointRecord]) -> CheckpointRecord:
    """N->1 Value reducer returning the highest-step checkpoint."""
    best: dict = {
        "id": "init_ckpt_000", "stage": "init", "step": 0, "weights": [0.20, 0.20, 0.20, 0.20], "val_loss": 0.35
    }
    for ckpt in ckpts:
        step = ckpt.get("step")
        if step is not None and ckpt.get("weights") and step >= best["step"]:
            best = ckpt
    return best


class RewardScorer:
    """Long-lived stateful actor scoring prompt/response rollouts deterministically."""

    def __init__(self, length_weight: float = 0.35, keyword_weight: float = 0.65) -> None:
        self.length_weight = length_weight
        self.keyword_weight = keyword_weight

    def __call__(self, prompt: str, response: str, expected_keywords: list[str]) -> float:
        resp_lower = response.lower()
        hits = sum(1 for kw in expected_keywords if kw.lower() in resp_lower)
        kw_score = hits / max(1, len(expected_keywords))
        len_score = math.exp(-((len(response.split()) - 12.0) ** 2) / 72.0)
        bonus = 0.05 if prompt.split()[0].lower() in resp_lower else 0.0
        return round(
            max(0.0, min(1.0, self.keyword_weight * kw_score + self.length_weight * len_score + bonus)), 4
        )


def _first_checkpoint(ckpts: Iterator[CheckpointRecord]) -> CheckpointRecord:
    """Read the first valid checkpoint from a live loop stream without blocking for EOF."""
    for ckpt in ckpts:
        step = ckpt.get("step")
        if step is not None and ckpt.get("weights"):
            return ckpt
    return CheckpointRecord(
        id="init_ckpt_000", stage="init", step=0, weights=[0.20, 0.20, 0.20, 0.20], val_loss=0.35
    )


def generate_rollouts(
    prompts: Iterator[HardPromptRecord],
    ckpts: Iterator[CheckpointRecord],
    group_size: int = 4,
) -> Iterator[RolloutRecord]:
    """Stream prompts through the active checkpoint, emitting `group_size` rollouts each."""
    ckpt = _first_checkpoint(ckpts)
    weights, step = ckpt["weights"], ckpt["step"]
    mean_w = sum(weights) / max(1, len(weights))
    for row in prompts:
        pid, expected = row["id"], row["expected_keywords"]
        for k in range(max(2, group_size)):
            quality = min(1.0, max(0.0, 0.65 * mean_w + 0.35 * _hash_unit(f"{pid}:{step}:{k}")))
            n_kw = max(0, min(len(expected), round(quality * len(expected))))
            body = " ".join(expected[:n_kw]) if n_kw else "generic baseline output"
            yield RolloutRecord(
                id=f"roll_{pid}_{step:03d}_{k}",
                prompt_id=pid,
                prompt=row["prompt"],
                expected_keywords=expected,
                candidate_idx=k,
                response=f"Answer for {pid}: {body} verified at step {step}.",
                policy_features=[round(w * (0.7 + 0.6 * quality) - 0.1 * (k % 2), 5) for w in weights],
            )


def preprocess_rl(prompt_id: str, prompt: str, response: str, reward: float) -> RlSample:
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
    return RlSample(prompt_id=prompt_id, token_len=len(r_words), response_features=features, reward=reward)


def collate_rl(rows: Iterator[RlSample], batch_size: int = 4) -> Iterator[RlBatch]:
    """Group rollouts by prompt_id, compute group-relative advantages, and pack RL mini-batches."""
    bs = max(1, batch_size)
    groups: dict[str, list[RlSample]] = {}
    for row in rows:
        groups.setdefault(row["prompt_id"], []).append(row)
    scored: list[tuple[RlSample, float]] = []
    for samples in groups.values():
        rewards = [s["reward"] for s in samples]
        mean_r = sum(rewards) / max(1, len(rewards))
        std_r = math.sqrt(sum((r - mean_r) ** 2 for r in rewards) / max(1, len(rewards)))
        scored.extend((s, round((s["reward"] - mean_r) / (std_r + 1e-6), 5)) for s in samples)
    for idx in range(0, len(scored), bs):
        chunk = scored[idx : idx + bs]
        n, pad = len(chunk), bs - len(chunk)
        yield RlBatch(
            id=f"rl_batch_{idx // bs:03d}",
            prompt_ids=[s["prompt_id"] for s, _ in chunk] + [""] * pad,
            batch_size=n,
            advantages=[adv for _, adv in chunk] + [0.0] * pad,
            mean_reward=round(sum(s["reward"] for s, _ in chunk) / n, 4),
            features=[
                round(sum(adv * s["response_features"][j] for s, adv in chunk) / n, 5) for j in range(4)
            ],
            token_lens=[s["token_len"] for s, _ in chunk] + [0] * pad,
        )


def grpo_step(
    rows: Iterator[RlBatch],
    ckpts: Iterator[CheckpointRecord],
    lr: float = 0.12,
    max_batches: int = 3,
) -> Iterator[CheckpointRecord | MetricRecord]:
    """Apply group-relative policy optimization (GRPO) over collated RL mini-batches."""
    ckpt = _first_checkpoint(ckpts)
    weights, grad = list(ckpt["weights"]), [0.0] * len(ckpt["weights"])
    reward_sum, total, seen_batches = 0.0, 0, 0
    for batch in rows:
        n = max(1, batch["batch_size"])
        total += n
        reward_sum += batch["mean_reward"] * n
        for j, feat in enumerate(batch["features"][: len(grad)]):
            grad[j] += feat * n
        seen_batches += 1
        if max_batches > 0 and seen_batches >= max_batches:
            break
    scale = max(1, total)
    new_weights = [
        round(max(0.05, min(0.99, w + lr * (g / scale) + 0.08 * (t - w))), 5)
        for w, g, t in zip(weights, grad, _TARGET_WEIGHTS)
    ]
    next_step = ckpt["step"] + 1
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
        id=f"grpo_ckpt_{next_step:03d}", stage="grpo", step=next_step, weights=new_weights, val_loss=val_loss
    )


def eval_policy(eval_rows: Iterator[EvalRow], ckpts: Iterator[CheckpointRecord]) -> EvalReport:
    """N->1 Value reducer evaluating the latest checkpoint against gold_eval."""
    ckpt = latest_checkpoint(ckpts)
    rows = list(eval_rows)
    quality = max(0.0, min(1.0, 1.0 - math.sqrt(_mse_loss(ckpt["weights"], _TARGET_WEIGHTS))))
    if not rows:
        return EvalReport(step=ckpt["step"], win_rate=0.0, avg_reward=0.0, wer=1.0)
    scores = [
        min(1.0, max(0.0, quality * 0.92 + 0.08 * (0.85 - 0.35 * _hash_unit(f"{r['id']}:{r['domain']}"))))
        for r in rows
    ]
    n = len(scores)
    return EvalReport(
        step=ckpt["step"],
        win_rate=round(sum(s >= 0.62 for s in scores) / n, 4),
        avg_reward=round(sum(scores) / n, 4),
        wer=round(sum(max(0.01, round(0.28 * (1.0 - s), 4)) for s in scores) / n, 4),
    )
