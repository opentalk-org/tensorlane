from __future__ import annotations

from ....common.runtime import (
    GenerationLimitError,
)

STOP_CHECK_INTERVAL = 8


def _apply_rotary_batched(x, cos, sin):
    """Apply per-row RoPE ``cos, sin`` of shape ``[B, T, D/2]`` to ``x`` ``[B, H, T, D]``."""
    import torch

    half = x.shape[-1] // 2
    x1, x2 = x[..., :half], x[..., half:]
    c = cos[..., :half].unsqueeze(1)
    s = sin[..., :half].unsqueeze(1)
    return torch.cat([(x1 * c) - (x2 * s), (x2 * c) + (x1 * s)], dim=-1)


def _ar_forward_batch(ar_prior, emb, cache, pos_ids, attn_mask):
    """True batched CausalSelfAttention + SwiGLU forward with per-row RoPE positions."""
    import torch.nn.functional as F

    bsz, t, _ = emb.shape
    start = cache.length
    cos = cache.cos[pos_ids]  # [B, t, D/2]
    sin = cache.sin[pos_ids]
    h = emb
    for layer_idx, layer in enumerate(ar_prior.temporal.layers):
        attn = layer.attn
        normed = layer.attn_norm(h)
        q = attn.q_proj(normed).view(bsz, t, attn.num_heads, attn.head_dim).transpose(1, 2)
        k = attn.k_proj(normed).view(bsz, t, attn.num_kv_heads, attn.head_dim).transpose(1, 2)
        v = attn.v_proj(normed).view(bsz, t, attn.num_kv_heads, attn.head_dim).transpose(1, 2)
        if attn.qk_rms_norm:
            q = attn.q_norm(q)
            k = attn.k_norm(k)
        q = _apply_rotary_batched(q, cos, sin)
        k = _apply_rotary_batched(k, cos, sin)
        cache.k[layer_idx][:, :, start : start + t] = k
        cache.v[layer_idx][:, :, start : start + t] = v
        keys = cache.k[layer_idx][:, :, : start + t]
        values = cache.v[layer_idx][:, :, : start + t]
        if attn.num_kv_groups > 1:
            keys = keys.repeat_interleave(attn.num_kv_groups, dim=1)
            values = values.repeat_interleave(attn.num_kv_groups, dim=1)
        y = F.scaled_dot_product_attention(q, keys, values, attn_mask=attn_mask)
        y = attn.out_proj(y.transpose(1, 2).contiguous().view(bsz, t, attn.model_dim))
        h = h + layer.attn_scale(y)
        h = h + layer.ffn_scale(layer.ffn(layer.ffn_norm(h)))
    cache.length += t
    return ar_prior.token_head(ar_prior.out_norm(h[:, -1:, :]))[:, 0]


def _sample_semantic_batch(
    logits,
    generators: list,
    temperature: float,
    top_p: float,
    top_k: int,
    bos_id: int,
    eos_id: int,
    allow_eos: bool,
):
    """Per-row float32 semantic token sampling (top-k, top-p, Gumbel-max clamped away from 0/1)."""
    import torch
    import torch.nn.functional as F

    scores = logits.float().clone()
    scores[:, bos_id] = float("-inf")
    if not allow_eos:
        scores[:, eos_id] = float("-inf")

    if temperature <= 0.0:
        return scores.argmax(dim=-1)

    scores = scores / temperature
    vocab = scores.shape[-1]
    if 0 < top_k < vocab:
        kth = torch.topk(scores, top_k, dim=-1).values[:, -1:]
        scores = scores.masked_fill(scores < kth, float("-inf"))

    if top_p < 1.0:
        sorted_logits, sorted_indices = torch.sort(scores, descending=True, dim=-1)
        sorted_probs = F.softmax(sorted_logits, dim=-1)
        cum_probs = torch.cumsum(sorted_probs, dim=-1)
        remove = cum_probs > top_p
        remove[:, 1:] = remove[:, :-1].clone()
        remove[:, 0] = False
        sorted_logits = sorted_logits.masked_fill(remove, float("-inf"))
        scores = torch.full_like(scores, float("-inf")).scatter_(1, sorted_indices, sorted_logits)

    log_probs = F.log_softmax(scores, dim=-1)
    u = torch.empty_like(log_probs, dtype=torch.float32)
    for i, gen in enumerate(generators):
        u[i].uniform_(1e-6, 1.0 - 1e-6, generator=gen)
    gumbel = -torch.log(-torch.log(u))
    return (log_probs + gumbel).argmax(dim=-1)


def _generate_semantic_batch(
    sopro_model,
    device,
    dtype,
    temperature: float,
    top_p: float,
    top_k: int,
    prefixes: list,
    generators: list,
    max_steps: int,
    min_steps: int,
) -> list:
    import torch

    ar_prior = sopro_model.ar_prior
    bsz = len(prefixes)
    pref_lens = [int(p.shape[1]) for p in prefixes]
    max_pref = max(pref_lens)
    dim = int(prefixes[0].shape[2])

    padded_pref = torch.zeros((bsz, max_pref, dim), device=device, dtype=dtype)
    pad_lens = torch.tensor([max_pref - length for length in pref_lens], device=device, dtype=torch.long)
    for i, pref in enumerate(prefixes):
        padded_pref[i, max_pref - pref_lens[i] :] = pref[0].to(dtype=dtype)

    cache = ar_prior.new_cache(bsz, max_pref + max_steps, device, dtype)
    pos_grid = torch.arange(max_pref, device=device).unsqueeze(0)
    pref_pos_ids = (pos_grid - pad_lens.unsqueeze(1)).clamp_min(0)
    q_pos = torch.arange(max_pref, device=device).view(1, max_pref, 1)
    k_pos = torch.arange(max_pref, device=device).view(1, 1, max_pref)
    valid_k = k_pos >= pad_lens.view(bsz, 1, 1)
    causal = k_pos <= q_pos
    # Ensure padded query positions attend to themselves so SDPA never returns NaN.
    pref_mask = ((valid_k & causal) | (q_pos == k_pos)).unsqueeze(1)

    logits = _ar_forward_batch(ar_prior, padded_pref, cache, pref_pos_ids, pref_mask)
    bos_id = int(sopro_model.cfg.semantic_bos_id)
    eos_id = int(sopro_model.cfg.semantic_eos_id)
    vocab_max = int(sopro_model.cfg.semantic_vocab_size) - 1

    out_tokens = torch.zeros((bsz, max_steps), device=device, dtype=torch.long)
    lengths = torch.zeros(bsz, device=device, dtype=torch.long)
    finished = torch.zeros(bsz, device=device, dtype=torch.bool)
    row_idx = torch.arange(bsz, device=device)

    for step in range(max_steps):
        allow_eos = (step + 1) >= max(1, min_steps)
        tok = _sample_semantic_batch(
            logits,
            generators,
            temperature,
            top_p,
            top_k,
            bos_id,
            eos_id,
            allow_eos,
        )
        just_ended = (tok == eos_id) & allow_eos
        keep = (~finished) & (~just_ended)
        clamped = tok.clamp(0, vocab_max)
        write_pos = lengths.clamp(max=max_steps - 1)
        prev = out_tokens[row_idx, write_pos]
        out_tokens[row_idx, write_pos] = torch.where(keep, clamped, prev)
        lengths = lengths + keep.long()
        finished = finished | just_ended
        if ((step + 1) % STOP_CHECK_INTERVAL == 0 or step + 1 == max_steps) and bool(finished.all().item()):
            break
        if step + 1 >= max_steps:
            break

        step_emb = sopro_model.embed_semantic(clamped.unsqueeze(1)).to(dtype=dtype)
        step_pos = (cache.length - pad_lens).clamp_min(0).unsqueeze(1)
        k_all = torch.arange(cache.length + 1, device=device).unsqueeze(0)
        step_mask = (k_all >= pad_lens.unsqueeze(1)).unsqueeze(1).unsqueeze(2)
        logits = _ar_forward_batch(ar_prior, step_emb, cache, step_pos, step_mask)

    if not bool(finished.all().item()):
        raise GenerationLimitError("Sopro reached its generation limit")

    len_list = lengths.tolist()
    return [out_tokens[i : i + 1, : len_list[i]] for i in range(bsz)]
