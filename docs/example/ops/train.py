# /// script
# requires-python = ">=3.12"
# dependencies = []
# ///
"""Strictly typed Python leaf ops for `docs/example` (uses generated `ops._types`, zero `dict`/`Any`)."""

from collections import Counter
from pathlib import Path
from typing import Iterator

from ops._types import (
    AudioClip,
    CheckpointRecord,
    ClipConfig,
    CuratedClip,
    GoldEval,
    MetricRecord,
    Order,
    PositionSummary,
    QcSummary,
    RolloutPrompt,
    RolloutRow,
    RolloutStats,
    SeedDoc,
    VocabTable,
    WordCount,
    WordRow,
)


class EmbedModel:
    def __init__(self, model: str, normalize: bool = True) -> None:
        self.model = model
        self.normalize = normalize

    def __call__(self, text: str) -> list[float]:
        scale = 1.0 if self.normalize else 0.5
        return [float(len(text)) * scale, 0.25, 0.75]


class TrainOp:
    def __init__(self, lr: float) -> None:
        self.lr = lr

    def __call__(
        self, batches: Iterator[str], steps: int
    ) -> Iterator[MetricRecord | CheckpointRecord]:
        count = sum(1 for _ in batches)
        for step in range(steps):
            yield MetricRecord(
                step=step,
                loss=1.0 / (step + 1 + count * 0.0),
                accuracy=0.8,
                passed=True,
            )
        yield CheckpointRecord(
            step=steps,
            weights=Path("ckpt.bin"),
            val_loss=0.1,
            summary_vec=[0.0] * 1024,
        )


class RewardScorer:
    def __init__(self, length_weight: float, keyword_weight: float) -> None:
        self.length_weight = length_weight
        self.keyword_weight = keyword_weight

    def __call__(self, text: str, response: str) -> float:
        return self.length_weight * float(len(response) + len(text)) + self.keyword_weight


def crawl_docs(seed: str, limit: int) -> Iterator[SeedDoc]:
    _ = seed
    for i in range(min(limit, 2)):
        yield SeedDoc(id=f"doc_{i}", title=f"Doc {i}", body="sample corpus text")


def decode_pcm(audio: Path) -> bytes:
    with audio.open("rb") as fh:
        return fh.read(4096)


def words(body: str) -> Iterator[WordRow]:
    for token in body.split():
        yield WordRow(word=token)


def shout(word: str) -> str:
    return word.upper()


def compute_snr(pcm_16k: bytes) -> float:
    return 18.0 if pcm_16k else 0.0


def transcribe(pcm_16k: bytes, speaker: str, api_key: str) -> tuple[str, float]:
    _ = api_key
    return (f"{speaker}: {len(pcm_16k)} bytes", 0.05)


def score_clip(clip: AudioClip, cfg: ClipConfig) -> float:
    _ = (clip.speaker, cfg.max_mem, cfg.timeout_s, cfg.note)
    return 0.95


def build_vocab(texts: Iterator[str]) -> VocabTable:
    tokens = sorted({tok for t in texts for tok in t.split()})
    return VocabTable(table=tokens)


def tokenize(text: str, vocab: list[str]) -> list[int]:
    return [vocab.index(w) if w in vocab else -1 for w in text.split()]


def count_total(word_stream: Iterator[str]) -> WordCount:
    return WordCount(total_words=sum(1 for _ in word_stream))


def speaker_quota_dedup(
    rows: Iterator[CuratedClip], max_per_speaker: int
) -> Iterator[CuratedClip]:
    counts: Counter[str] = Counter()
    for row in rows:
        if counts[row.speaker] < max_per_speaker:
            counts[row.speaker] += 1
            yield row


def pack_batch(texts: Iterator[str]) -> Iterator[str]:
    joined = " | ".join(texts)
    if joined:
        yield joined


def summarize_qc(rows: Iterator[AudioClip]) -> QcSummary:
    return QcSummary(total_clips=sum(1 for _ in rows))


def eval_embeddings(vecs: Iterator[list[float]]) -> MetricRecord:
    n = sum(1 for _ in vecs)
    return MetricRecord(step=0, loss=0.0 if n else 1.0, accuracy=1.0, passed=n > 0)


def summarize_rewards(rewards: Iterator[float]) -> RolloutStats:
    vals = list(rewards)
    mean = sum(vals) / len(vals) if vals else 0.0
    return RolloutStats(mean_reward=mean)


def generate_rollouts(
    prompts: Iterator[RolloutPrompt],
    ckpts: Iterator[CheckpointRecord],
    group_size: int,
) -> Iterator[RolloutRow]:
    _ = (list(ckpts), group_size)
    for prompt in prompts:
        yield RolloutRow(text=prompt.text, response="ok")


def grpo_step(
    rollouts: Iterator[RolloutRow],
    ckpts: Iterator[CheckpointRecord],
    lr: float,
) -> Iterator[MetricRecord | CheckpointRecord]:
    _ = (list(rollouts), list(ckpts), lr)
    yield MetricRecord(step=1, loss=0.05, accuracy=0.95, passed=True)
    yield CheckpointRecord(
        step=1,
        weights=Path("grpo.bin"),
        val_loss=0.05,
        summary_vec=[0.2] * 1024,
    )


def eval_policy(
    eval_rows: Iterator[GoldEval], ckpts: Iterator[CheckpointRecord]
) -> MetricRecord:
    _ = (list(eval_rows), list(ckpts))
    return MetricRecord(step=1, loss=0.04, accuracy=0.96, passed=True)


def compute_fees(qty: int, price_cents: int) -> int:
    return max(1, (qty * price_cents) // 1000)


def track_positions(orders: Iterator[Order]) -> Iterator[PositionSummary]:
    totals: Counter[str] = Counter()
    for order in orders:
        totals[order.account] += order.qty
    for account, total_qty in sorted(totals.items()):
        yield PositionSummary(account=account, total_qty=total_qty)
