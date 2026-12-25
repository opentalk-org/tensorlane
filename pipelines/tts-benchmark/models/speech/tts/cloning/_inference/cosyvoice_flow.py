"""CosyVoice 3 flow matching and length-bucketed CausalHiFT vocoding."""

import math

from .....common.runtime import autocast_ctx


def _flow_and_hift_batched(engine, token_lists: list[list[int]], items: list[dict]) -> list[object]:
    import torch
    import torch.nn.functional as F

    assert engine._flow is not None and engine._hift is not None
    flow = engine._flow
    hift = engine._hift
    device, dtype = engine._device, engine._dtype
    b = len(token_lists)
    ratio = int(flow.token_mel_ratio)

    # Build batched [prompt_token, gen_token] and prompt_feat tensors.
    comb_tokens = []
    prompt_mel_lens: list[int] = []
    total_mel_lens: list[int] = []
    spks_list = []
    for toks, item in zip(token_lists, items, strict=True):
        p_tok = item["flow_prompt_speech_token"].to(device=device, dtype=torch.long)[0]
        g_tok = torch.tensor(toks, dtype=torch.long, device=device)
        comb = torch.cat([p_tok, g_tok], dim=0)
        comb_tokens.append(comb)
        # Align prompt mel length strictly to len(p_tok) * ratio so conds and mu never misalign.
        p_mel_len = int(p_tok.shape[0]) * ratio
        prompt_mel_lens.append(p_mel_len)
        total_mel_lens.append(int(comb.shape[0]) * ratio)
        spks_list.append(item["flow_embedding"].to(device=device, dtype=dtype))

    max_tok = max(c.shape[0] for c in comb_tokens)
    max_mel = max_tok * ratio
    tok_batch = torch.zeros((b, max_tok), dtype=torch.long, device=device)
    tok_mask = torch.zeros((b, max_tok, 1), dtype=dtype, device=device)
    conds = torch.zeros((b, max_mel, flow.output_size), dtype=dtype, device=device)
    mel_mask = torch.zeros((b, 1, max_mel), dtype=dtype, device=device)
    for i, (comb, item, p_mlen, t_mlen) in enumerate(
        zip(comb_tokens, items, prompt_mel_lens, total_mel_lens, strict=True)
    ):
        tok_batch[i, : comb.shape[0]] = comb
        tok_mask[i, : comb.shape[0], 0] = 1.0
        p_feat = item["prompt_speech_feat"][0].to(device=device, dtype=dtype)
        take = min(int(p_feat.shape[0]), p_mlen)
        if take > 0:
            conds[i, :take] = p_feat[:take]
        mel_mask[i, 0, :t_mlen] = 1.0

    with autocast_ctx(device, dtype):
        spks = F.normalize(torch.cat(spks_list, dim=0), dim=1)
        spks = flow.spk_embed_affine_layer(spks)
        tok_emb = flow.input_embedding(tok_batch.clamp(min=0)) * tok_mask
        h = flow.pre_lookahead_layer(tok_emb).repeat_interleave(ratio, dim=1)
        mu = h.transpose(1, 2).contiguous()
        conds_t = conds.transpose(1, 2).contiguous()

        decoder = flow.decoder
        x = decoder.rand_noise[:, :, :max_mel].to(device=device, dtype=dtype).expand(b, -1, -1).clone()
        t_span = torch.linspace(0.0, 1.0, engine.flow_steps + 1, device=device, dtype=dtype)
        if decoder.t_scheduler == "cosine":
            t_span = 1.0 - torch.cos(t_span * 0.5 * math.pi)

        cfg_rate = float(decoder.inference_cfg_rate)
        zeros_mu = torch.zeros_like(mu)
        zeros_spks = torch.zeros_like(spks)
        zeros_cond = torch.zeros_like(conds_t)
        mask_in = torch.cat([mel_mask, mel_mask], dim=0)
        mu_in = torch.cat([mu, zeros_mu], dim=0)
        spks_in = torch.cat([spks, zeros_spks], dim=0)
        cond_in = torch.cat([conds_t, zeros_cond], dim=0)

        for step in range(engine.flow_steps):
            t_val = t_span[step]
            dt = t_span[step + 1] - t_val
            x_in = torch.cat([x, x], dim=0)
            t_in = t_val.expand(2 * b)
            dphi = decoder.forward_estimator(
                x_in, mask_in, mu_in, t_in, spks_in, cond_in, streaming=False
            )
            d_cond, d_uncond = dphi.chunk(2, dim=0)
            x = x + dt * ((1.0 + cfg_rate) * d_cond - cfg_rate * d_uncond)

    # Slice generated mels (removing prompt prefix), apply optional speed scaling, batch HiFT.
    gen_mels = []
    gen_mel_lens: list[int] = []
    for i, (p_mlen, t_mlen) in enumerate(zip(prompt_mel_lens, total_mel_lens, strict=True)):
        mel = x[i : i + 1, :, p_mlen:t_mlen].float()
        if engine.speed != 1.0 and mel.shape[2] > 0:
            mel = F.interpolate(mel, size=max(1, int(mel.shape[2] / engine.speed)), mode="linear")
        gen_mels.append(mel)
        gen_mel_lens.append(int(mel.shape[2]))

    # Bucket generated mels by exact length so CausalHiFT never sees zero-padded frames.
    hop = math.prod(int(u) for u in hift.upsample_rates) * int(hift.istft_params["hop_len"])
    buckets: dict[int, list[int]] = {}
    for i, mlen in enumerate(gen_mel_lens):
        if mlen > 0:
            buckets.setdefault(mlen, []).append(i)

    wav_out: list[object] = [torch.empty(0, dtype=torch.float32) for _ in range(b)]
    for mlen, indices in buckets.items():
        bucket_mels = torch.cat([gen_mels[i] for i in indices], dim=0).to(device=device)
        wav_batch, _ = hift.inference(speech_feat=bucket_mels, finalize=True)
        expected = min(mlen * hop, wav_batch.shape[1])
        for pos, orig_idx in enumerate(indices):
            wav_out[orig_idx] = wav_batch[pos, :expected].float().cpu()
    return wav_out
