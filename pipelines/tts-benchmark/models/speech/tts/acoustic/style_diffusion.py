"""Per-row ADPM2 samplers for the LibriTTS and Polish StyleTTS 2 checkpoints."""

from __future__ import annotations

import math

from ....common.runtime import autocast_ctx


def _sample_style_diffusion_batch(engine, bert_dur, ref_s, generators: list):
    """Batched ADPM2 style diffusion with per-row ``torch.Generator`` noise."""
    import torch

    assert engine._parts is not None and engine._sigma_schedule is not None and engine._device is not None
    device = engine._device
    denoise_fn = engine._parts["diffusion"].diffusion.denoise_fn
    sigmas = engine._sigma_schedule(engine.diffusion_steps, device)

    def _per_row_randn():
        return torch.stack(
            [torch.randn((1, 256), generator=g, device=device, dtype=torch.float32) for g in generators],
            dim=0,
        )

    x = sigmas[0] * _per_row_randn()
    for step_i in range(engine.diffusion_steps - 1):
        sigma = float(sigmas[step_i].item())
        sigma_next = float(sigmas[step_i + 1].item())
        sigma_up = math.sqrt(sigma_next**2 * (sigma**2 - sigma_next**2) / sigma**2)
        sigma_down = math.sqrt(sigma_next**2 - sigma_up**2)
        sigma_mid = 0.5 * (sigma + sigma_down)

        with autocast_ctx(device, engine._dtype):
            denoised = denoise_fn(
                x,
                sigma=sigma,
                embedding=bert_dur,
                embedding_scale=engine.embedding_scale,
                features=ref_s,
            ).float()
        d = (x - denoised) / sigma
        x_mid = x + d * (sigma_mid - sigma)
        with autocast_ctx(device, engine._dtype):
            denoised_mid = denoise_fn(
                x_mid,
                sigma=sigma_mid,
                embedding=bert_dur,
                embedding_scale=engine.embedding_scale,
                features=ref_s,
            ).float()
        d_mid = (x_mid - denoised_mid) / sigma_mid
        x = x + d_mid * (sigma_down - sigma)
        if sigma_up > 0.0:
            x = x + _per_row_randn() * sigma_up
    return x.squeeze(1)


def _sample_adpm2_batched(engine, embedding, features, generators):
    """Batch-invariant ADPM2 diffusion sampler using per-row `torch.Generator` noise."""
    import math

    import torch

    device = engine._device
    dim = engine._style_dim
    denoise_fn = engine._parts.diffusion.diffusion.denoise_fn
    sigmas = engine._karras_schedule(engine.diffusion_steps, device)
    noise = torch.stack(
        [
            torch.randn((1, 2 * dim), generator=gen, device=device, dtype=torch.float32)
            for gen in generators
        ],
        dim=0,
    )
    x = sigmas[0] * noise
    batch_size = x.shape[0]
    for step_idx in range(len(sigmas) - 1):
        sigma = float(sigmas[step_idx].item())
        sigma_next = float(sigmas[step_idx + 1].item())
        sigma_up = math.sqrt(sigma_next**2 * (sigma**2 - sigma_next**2) / (sigma**2))
        sigma_down = math.sqrt(sigma_next**2 - sigma_up**2)
        sigma_mid = 0.5 * (sigma + sigma_down)

        denoised = denoise_fn(
            x,
            sigma=sigmas[step_idx].expand(batch_size),
            embedding=embedding,
            embedding_scale=engine.embedding_scale,
            features=features,
        )
        d = (x - denoised) / sigma
        if sigma_down == 0.0:
            x = x + d * (sigma_down - sigma)
            continue
        x_mid = x + d * (sigma_mid - sigma)
        sigma_mid_t = torch.full((batch_size,), sigma_mid, device=device, dtype=sigmas.dtype)
        denoised_mid = denoise_fn(
            x_mid,
            sigma=sigma_mid_t,
            embedding=embedding,
            embedding_scale=engine.embedding_scale,
            features=features,
        )
        d_mid = (x_mid - denoised_mid) / sigma_mid
        x = x + d_mid * (sigma_down - sigma)
        if sigma_up > 0.0:
            step_noise = torch.stack(
                [
                    torch.randn(
                        (1, 2 * dim),
                        generator=gen,
                        device=device,
                        dtype=torch.float32,
                    )
                    for gen in generators
                ],
                dim=0,
            )
            x = x + step_noise * sigma_up
    return x.squeeze(1)
