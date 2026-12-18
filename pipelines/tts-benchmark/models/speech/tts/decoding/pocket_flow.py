"""Noise streams and flow solvers for the released Pocket TTS model."""

from __future__ import annotations

from functools import partial


def _sample_per_row_noise(
    ldim: int,
    std: float,
    noise_clamp: float | None,
    generators: list,
    device,
):
    """Sample `[B, ldim]` float32 noise using isolated per-row `torch.Generator`s."""
    import torch

    rows = []
    for gen in generators:
        row = torch.empty((1, ldim), dtype=torch.float32, device=device)
        if noise_clamp is None:
            row.normal_(mean=0.0, std=std, generator=gen)
        else:
            torch.nn.init.trunc_normal_(row, mean=0.0, std=std, a=-noise_clamp, b=noise_clamp, generator=gen)
        rows.append(row)
    return torch.cat(rows, dim=0)


def _decode_flow_batch(flow_lm, cond, noise, num_steps: int):
    """Run Pocket TTS flow decoding on `[B, ldim]`."""
    from pocket_tts.models.flow_lm import (
        drifting_decode,
        lsd_decode,
        ot_decode,
        pointwise_decode,
    )

    flow_dtype = next(flow_lm.flow_net.parameters()).dtype
    conditioned = partial(flow_lm.flow_net, cond.to(flow_dtype))
    x0 = noise.to(flow_dtype)
    flow_type = getattr(flow_lm, "flow_type", "lsd")
    if flow_type == "lsd":
        out = lsd_decode(conditioned, x0, num_steps)
    elif flow_type == "flow_matching":
        out = ot_decode(conditioned, x0, num_steps)
    elif flow_type == "drifting":
        out = drifting_decode(conditioned, x0, num_steps)
    elif flow_type == "pointwise":
        out = pointwise_decode(conditioned, x0, num_steps)
    else:
        raise ValueError(f"Unsupported Pocket TTS flow_type {flow_type!r}")
    return out.float()
