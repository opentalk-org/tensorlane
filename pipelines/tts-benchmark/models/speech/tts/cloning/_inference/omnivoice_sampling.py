"""Per-row seeded token and position sampling for OmniVoice."""

from __future__ import annotations


def _gumbel_sample_seeded(logits, temperature: float, generator):
    """Add float32-clamped Gumbel noise from a per-row `torch.Generator`."""
    import torch

    logits_f32 = logits.float()
    u = torch.empty(logits_f32.shape, dtype=torch.float32, device=logits_f32.device).uniform_(
        generator=generator
    )
    u.clamp_(1e-6, 1.0 - 1e-6)
    gumbel_noise = -torch.log(-torch.log(u))
    return logits_f32 / float(temperature) + gumbel_noise


def _predict_tokens_seeded(model, c_logits, u_logits, gen_config, generator):
    """Compute CFG log-probs and sample/argmax tokens in float32 using a per-row generator."""
    import torch.nn.functional as F
    from omnivoice.models.omnivoice import _filter_top_k

    c_f32 = c_logits.float()
    if gen_config.guidance_scale != 0:
        c_log_probs = F.log_softmax(c_f32, dim=-1)
        u_log_probs = F.log_softmax(u_logits.float(), dim=-1)
        log_probs = F.log_softmax(
            c_log_probs + gen_config.guidance_scale * (c_log_probs - u_log_probs),
            dim=-1,
        )
    else:
        log_probs = F.log_softmax(c_f32, dim=-1)

    log_probs[..., model.config.audio_mask_id] = -float("inf")

    if gen_config.class_temperature > 0.0:
        filtered = _filter_top_k(log_probs, ratio=0.1)
        pred_tokens = _gumbel_sample_seeded(filtered, gen_config.class_temperature, generator).argmax(dim=-1)
    else:
        pred_tokens = log_probs.argmax(dim=-1)

    confidence_scores = log_probs.max(dim=-1)[0]
    return pred_tokens, confidence_scores
