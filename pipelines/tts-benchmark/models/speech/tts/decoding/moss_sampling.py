"""Per-utterance sampling and repetition penalties for MOSS-TTS-Nano."""

from __future__ import annotations


def _sampler(takes: list[tuple[int, int]], chunk_order: list[int], steps: int, device):
    """Per-row deterministic `torch.multinomial` replacement in float32 clamped away from 0/1."""
    import torch

    per_chunk = torch.cat(
        [
            torch.rand(
                (rows, steps),
                dtype=torch.float32,
                generator=torch.Generator().manual_seed(row_seed),
            )
            for row_seed, rows in takes
        ],
        dim=0,
    )
    order_t = torch.tensor(chunk_order, dtype=torch.long)
    uniform = per_chunk[order_t].clamp(1e-6, 1.0 - 1e-6).to(device)
    step = iter(range(steps))

    def multinomial(probabilities, num_samples=1, **_kwargs):
        if num_samples != 1:
            raise ValueError(f"MossTTSNano sampler only supports num_samples=1, got {num_samples}")
        cumulative = probabilities.float().cumsum(dim=-1)
        target = uniform[:, next(step), None] * cumulative[:, -1:].clamp_min(1e-12)
        return torch.searchsorted(cumulative, target, right=True).clamp(max=probabilities.shape[-1] - 1)

    return multinomial


def _repetition_penalty(logits, previous_token_ids, repetition_penalty):
    """Vectorized repetition penalty across the full batch on GPU."""
    import torch

    if repetition_penalty == 1.0 or previous_token_ids is None:
        return logits
    rows, vocabulary = logits.shape
    seen = torch.zeros((rows, vocabulary + 1), dtype=torch.bool, device=logits.device)
    history = previous_token_ids.reshape(rows, -1)
    seen.scatter_(1, history.where((history >= 0) & (history < vocabulary), vocabulary), True)
    penalized = torch.where(logits < 0, logits * repetition_penalty, logits / repetition_penalty)
    return torch.where(seen[:, :vocabulary], penalized, logits)
