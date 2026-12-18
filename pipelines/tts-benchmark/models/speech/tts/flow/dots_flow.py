def _build_fm_causal_mask(valid_lens: list[int], total_len: int, device, dtype):
    """Build (B, 1, total_len, total_len) additive causal mask for left-padded FM seqs.

    Padded query positions attend to themselves so no softmax row is ever all -inf (NaN).
    """
    import torch

    b = len(valid_lens)
    starts = torch.tensor([total_len - v for v in valid_lens], device=device)
    pos = torch.arange(total_len, device=device)
    valid = pos[None, :] >= starts[:, None]  # (B, L)
    causal = pos[:, None] >= pos[None, :]  # (L, L)
    allow = causal[None, :, :] & valid[:, None, :] & valid[:, :, None]
    allow = allow | torch.eye(total_len, dtype=torch.bool, device=device)[None]
    mask = torch.zeros((b, 1, total_len, total_len), device=device, dtype=dtype)
    mask.masked_fill_(~allow.unsqueeze(1), float("-inf"))
    return mask


def _solve_fm_step_batched(
    core,
    device,
    dtype,
    num_steps: int,
    guidance_scale: float,
    fm_seqs: list,
    fm_cfg_seqs: list,
    g_cond_batch,
    generators: list,
    solver_mode: str,
):
    import torch

    b = len(fm_seqs)
    patch_size = int(core.latent_patch_size)
    hidden_size = int(core.hidden_patch_size)

    # Left-pad FM sequences and reserve trailing `patch_size` slots for the noise patch.
    hist_lens = [int(s.shape[0]) for s in fm_seqs]
    max_hist = max(hist_lens)
    total_len = max_hist + patch_size
    dim = int(fm_seqs[0].shape[1])

    in_seq = torch.zeros((b, total_len, dim), dtype=dtype, device=device)
    cfg_seq = torch.zeros((b, total_len, dim), dtype=dtype, device=device)
    valid_lens = [h + patch_size for h in hist_lens]
    for i, (seq_c, seq_u, hlen) in enumerate(zip(fm_seqs, fm_cfg_seqs, hist_lens, strict=True)):
        start = max_hist - hlen
        in_seq[i, start:max_hist] = seq_c
        cfg_seq[i, start:max_hist] = seq_u

    attn_mask = _build_fm_causal_mask(valid_lens, total_len, device, dtype)
    pos_ids = torch.arange(total_len, device=device).unsqueeze(0).expand(b, -1)

    z = torch.stack(
        [
            torch.randn(
                (patch_size, core.latent_dim),
                device=device,
                dtype=dtype,
                generator=g,
            )
            for g in generators
        ]
    )

    latent_start = total_len - patch_size
    if solver_mode == "meanflow":
        times = torch.linspace(0.0, 1.0, num_steps + 1, device=device, dtype=dtype)
        for s in range(num_steps):
            t = times[s].expand(b)
            dt = (times[s + 1] - times[s]).expand(b)
            z_c = in_seq.clone()
            z_c[:, latent_start:] = core.coordinate_proj(z)
            vt = core.velocity_field_predictor(
                x=z_c,
                timesteps=t,
                duration=dt,
                attn_mask=attn_mask,
                pos_ids=pos_ids,
                g_cond=g_cond_batch,
            )
            z = z + vt[:, latent_start:] * dt.view(-1, 1, 1)
        return z

    # Fixed-step Euler CFG ODE solver over the active batch.
    dt_val = 1.0 / num_steps
    attn_mask_2b = torch.cat([attn_mask, attn_mask], dim=0)
    pos_ids_2b = torch.cat([pos_ids, pos_ids], dim=0)
    g_cond_2b = (
        torch.cat([g_cond_batch, torch.zeros_like(g_cond_batch)], dim=0) if g_cond_batch is not None else None
    )
    for s in range(num_steps):
        t_val = s * dt_val
        z_proj = core.coordinate_proj(z)
        z_c = in_seq.clone()
        z_c[:, latent_start:] = z_proj
        z_u = cfg_seq.clone()
        z_u[:, latent_start:] = z_proj
        z_2b = torch.cat([z_c, z_u], dim=0)
        t_2b = torch.full((2 * b,), t_val, device=device, dtype=dtype)
        vt = core.velocity_field_predictor(
            x=z_2b,
            timesteps=t_2b,
            attn_mask=attn_mask_2b,
            pos_ids=pos_ids_2b,
            g_cond=g_cond_2b,
            hidden_size=patch_size * 2 + hidden_size,
            patch_size=patch_size + 1,
        )[:, latent_start:]
        vt_c, vt_u = vt[:b], vt[b:]
        vel = vt_c + guidance_scale * (vt_c - vt_u)
        z = z + vel * dt_val
    return z
