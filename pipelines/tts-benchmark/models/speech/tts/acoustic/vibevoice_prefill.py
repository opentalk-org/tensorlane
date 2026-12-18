from __future__ import annotations

import copy
import math

from ....common.runtime import (
    Precision,
)


def _load_kwargs(precision: Precision, device, dtype) -> dict[str, object]:
    if device.type != "cuda":
        return {"torch_dtype": dtype, "device_map": str(device)}
    if precision == "int8":
        from transformers import BitsAndBytesConfig

        return {
            "quantization_config": BitsAndBytesConfig(load_in_8bit=True),
            "device_map": str(device),
        }
    return {"torch_dtype": dtype, "device_map": str(device)}


def _stateless_randn_gpu(seeds_i64, steps_i64, dim: int, device):
    """Deterministic per-row Gaussian noise on GPU (zero CPU sync, batch-invariant)."""
    import torch

    idx = torch.arange(dim, device=device, dtype=torch.int64).unsqueeze(0)
    base = (seeds_i64.unsqueeze(1) * 6364136223846793005) ^ (steps_i64.unsqueeze(1) * 1442695040888963407)
    h1 = base ^ (idx * 2685821657736338717)
    h1 = ((h1 ^ (h1 >> 30)) * (-4658895280553007687)) & 0x7FFFFFFFFFFFFFFF
    h2 = base ^ ((idx + dim) * 2685821657736338717)
    h2 = ((h2 ^ (h2 >> 30)) * (-4658895280553007687)) & 0x7FFFFFFFFFFFFFFF
    u1 = (h1.to(torch.float64) / float(1 << 63)).to(torch.float32).clamp(1e-6, 1.0 - 1e-6)
    u2 = (h2.to(torch.float64) / float(1 << 63)).to(torch.float32).clamp(1e-6, 1.0 - 1e-6)
    return torch.sqrt(-2.0 * torch.log(u1)) * torch.cos(2.0 * math.pi * u2)


def _expand_tensor(tensor, batch_size: int, device, dtype=None):
    if tensor.is_floating_point() and dtype is not None:
        tensor = tensor.to(dtype=dtype)
    if tensor.ndim == 0:
        return tensor.to(device)
    if tensor.shape[0] == 1 and batch_size > 1:
        repeats = (batch_size,) + (1,) * (tensor.ndim - 1)
        return tensor.to(device).repeat(*repeats).contiguous()
    return tensor.to(device).clone()


def _expand_prefilled_tree(obj, batch_size: int, device, dtype=None):
    """Deep-copy a CPU voice preset output tree and repeat batch dim 1 -> `batch_size` on `device`."""
    import torch

    if torch.is_tensor(obj):
        return _expand_tensor(obj, batch_size, device, dtype)
    if hasattr(obj, "last_hidden_state") or hasattr(obj, "past_key_values"):
        cloned = copy.copy(obj)
        for attr in ("last_hidden_state", "past_key_values", "logits"):
            if hasattr(cloned, attr):
                val = getattr(cloned, attr)
                if val is not None:
                    setattr(
                        cloned,
                        attr,
                        _expand_prefilled_tree(val, batch_size, device, dtype),
                    )
        return cloned
    if isinstance(obj, dict):
        return {k: _expand_prefilled_tree(v, batch_size, device, dtype) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_expand_prefilled_tree(v, batch_size, device, dtype) for v in obj]
    if isinstance(obj, tuple):
        return tuple(_expand_prefilled_tree(v, batch_size, device, dtype) for v in obj)
    if hasattr(obj, "key_cache") and hasattr(obj, "value_cache"):
        cloned = copy.copy(obj)
        cloned.key_cache = [_expand_tensor(t, batch_size, device, dtype) for t in obj.key_cache]
        cloned.value_cache = [_expand_tensor(t, batch_size, device, dtype) for t in obj.value_cache]
        return cloned
    if hasattr(obj, "layers") and isinstance(obj.layers, list):
        cloned = copy.copy(obj)
        new_layers = []
        for layer in obj.layers:
            layer_copy = copy.copy(layer)
            if hasattr(layer_copy, "keys") and torch.is_tensor(layer_copy.keys):
                layer_copy.keys = _expand_tensor(layer_copy.keys, batch_size, device, dtype)
            if hasattr(layer_copy, "values") and torch.is_tensor(layer_copy.values):
                layer_copy.values = _expand_tensor(layer_copy.values, batch_size, device, dtype)
            new_layers.append(layer_copy)
        cloned.layers = new_layers
        return cloned
    return copy.deepcopy(obj)


def _sample_speech_tokens_batched(model, condition, neg_condition, cfg_scale: float, row_seeds, row_steps):
    """Batched CFG diffusion sampling with zero-sync GPU per-row deterministic noise."""
    import torch

    scheduler = model.model.noise_scheduler
    head = model.model.prediction_head
    scheduler.set_timesteps(model.ddpm_inference_steps)
    cond = torch.cat([condition, neg_condition], dim=0).to(head.device)
    noise = _stateless_randn_gpu(row_seeds, row_steps, model.config.acoustic_vae_dim, cond.device)
    speech = torch.cat([noise, noise], dim=0).to(cond)
    for step in scheduler.timesteps:
        half = speech[: len(speech) // 2]
        combined = torch.cat([half, half], dim=0)
        eps = head(combined, step.repeat(combined.shape[0]).to(combined), condition=cond)
        cond_eps, uncond_eps = torch.split(eps, len(eps) // 2, dim=0)
        half_eps = uncond_eps + cfg_scale * (cond_eps - uncond_eps)
        speech = scheduler.step(torch.cat([half_eps, half_eps], dim=0), step, speech).prev_sample
    return speech[: len(speech) // 2]
