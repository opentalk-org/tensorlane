def _sample_ras_batched(
    logits,
    recent_tokens,
    generators: list,
    top_k: int,
    top_p: float,
    tau_r: float,
):
    """Vectorized float32 top-p / top-k + repetition-aware sampling with per-row RNG."""
    import torch

    logits_f = logits.float()
    probs = torch.softmax(logits_f, dim=-1)
    top_vals, top_idx = torch.topk(probs, k=min(top_k, probs.shape[-1]), dim=-1)
    cum = top_vals.cumsum(dim=-1)
    keep = (cum - top_vals) < top_p
    keep[:, 0] = True
    filtered = top_vals.masked_fill(~keep, 0.0)
    filtered = filtered / filtered.sum(dim=-1, keepdim=True).clamp(min=1e-12)

    u_main = torch.stack(
        [torch.rand((), dtype=torch.float32, device=logits.device, generator=g) for g in generators]
    ).clamp(1e-7, 1.0 - 1e-7)
    cdf = filtered.cumsum(dim=-1)
    pick = torch.searchsorted(cdf, u_main.unsqueeze(-1), right=True).clamp(max=filtered.shape[-1] - 1)
    tok = top_idx.gather(-1, pick).squeeze(-1)

    # Always draw fallback uniform for every row every step (zero GPU sync, batch-invariant RNG).
    u_fb = torch.stack(
        [torch.rand((), dtype=torch.float32, device=logits.device, generator=g) for g in generators]
    ).clamp(1e-7, 1.0 - 1e-7)
    if recent_tokens is not None and recent_tokens.shape[1] > 0:
        rep_count = (recent_tokens == tok.unsqueeze(-1)).sum(dim=-1)
        repeated = rep_count >= max(1, int(recent_tokens.shape[1] * tau_r))
        full_cdf = probs.cumsum(dim=-1)
        fb_tok = (
            torch.searchsorted(full_cdf, u_fb.unsqueeze(-1), right=True)
            .clamp(max=probs.shape[-1] - 1)
            .squeeze(-1)
        )
        tok = torch.where(repeated, fb_tok, tok)
    return tok
