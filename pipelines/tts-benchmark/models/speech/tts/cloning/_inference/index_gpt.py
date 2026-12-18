"""Batched GPT token generation and latent extraction for IndexTTS."""

from __future__ import annotations

from types import SimpleNamespace

from .....common.runtime import autocast_ctx


def _batched_gpt_generate(
    gpt,
    latents,
    texts,
    seeds: list[int],
    *,
    device,
    dtype,
    max_mel_tokens: int,
    top_p: float,
    top_k: int,
    temperature: float,
    num_beams: int,
    repetition_penalty: float,
    langs=None,
) -> list:
    """Run batched `UnifiedVoice` GPT generation with per-row `torch.Generator` float32 sampling."""
    import torch

    from ...inference import torch_override

    decoder = gpt.inference_model
    generators = [torch.Generator(device=device).manual_seed(int(s)) for s in seeds]

    def draw(probabilities, num_samples, *args, **kwargs):
        probs = probabilities.float()
        probs = torch.nan_to_num(probs, nan=0.0, posinf=0.0, neginf=0.0).clamp(min=0.0)
        row_sums = probs.sum(dim=-1, keepdim=True)
        probs = torch.where(
            row_sums > 0.0,
            probs / row_sums.clamp(min=1e-12),
            torch.full_like(probs, 1.0 / probs.shape[-1]),
        )
        return torch.stack(
            [
                torch.multinomial(row, num_samples, *args, generator=gen, **kwargs)
                for row, gen in zip(probs, generators, strict=True)
            ]
        )

    with torch_override(torch.multinomial, draw), autocast_ctx(device, dtype):
        if langs is not None:
            input_ids, embeds, mask = gpt.prepare_gpt_inputs(latents, texts, langs)
        else:
            input_ids, embeds, mask = gpt.prepare_gpt_inputs(latents, texts)
        decoder.store_mel_emb(embeds)
        codes = decoder.generate(
            input_ids,
            bos_token_id=gpt.start_mel_token,
            pad_token_id=gpt.stop_mel_token,
            eos_token_id=gpt.stop_mel_token,
            attention_mask=mask,
            max_length=input_ids.shape[1] + max_mel_tokens,
            num_return_sequences=1,
            do_sample=True,
            length_penalty=0.0,
            top_p=top_p,
            top_k=top_k,
            temperature=temperature,
            num_beams=num_beams,
            repetition_penalty=repetition_penalty,
        )[:, input_ids.shape[1] :]

    rows = []
    for row in codes:
        stops = (row == gpt.stop_mel_token).nonzero()
        rows.append(row[: int(stops[0])] if len(stops) else None)
    return rows


def _gpt_latents_batch(engine, voices: list[SimpleNamespace], tokens: list[list[int]], codes: list):
    """Batched masked `UnifiedVoice` latent extraction without cross-row padding leakage."""
    import torch
    import torch.nn.functional as F

    gpt = engine._model.gpt
    device = engine._device
    batch_size = len(tokens)
    text_lens = [len(row) for row in tokens]
    mel_lens = [int(row.numel()) for row in codes]
    max_text = max(text_lens)
    max_mel = max(mel_lens)

    text_inputs = torch.full((batch_size, max_text), gpt.stop_text_token, dtype=torch.long, device=device)
    mel_codes = torch.full((batch_size, max_mel), gpt.stop_mel_token, dtype=torch.long, device=device)
    for b, (tok, code) in enumerate(zip(tokens, codes, strict=True)):
        text_inputs[b, : len(tok)] = torch.tensor(tok, dtype=torch.long, device=device)
        mel_codes[b, : code.numel()] = code

    with autocast_ctx(device, engine._dtype):
        zeros = torch.zeros(batch_size, dtype=torch.long, device=device)
        latents = torch.cat(
            [voice.conditioning + voice.vector.unsqueeze(1) for voice in voices],
            dim=0,
        )
        conds = torch.cat(
            [
                latents,
                gpt.speed_emb(zeros + 1).unsqueeze(1),
                gpt.speed_emb(zeros).unsqueeze(1),
            ],
            dim=1,
        )
        text_padded = F.pad(text_inputs, (0, 1), value=gpt.stop_text_token)
        text_aligned, _ = gpt.build_aligned_inputs_and_targets(
            text_padded, gpt.start_text_token, gpt.stop_text_token
        )
        text_emb = gpt.text_embedding(text_aligned) + gpt.text_pos_embedding(text_aligned)

        mel_padded = F.pad(mel_codes, (0, 1), value=gpt.stop_mel_token)
        mel_aligned, _ = gpt.build_aligned_inputs_and_targets(
            mel_padded, gpt.start_mel_token, gpt.stop_mel_token
        )
        mel_emb = gpt.mel_embedding(mel_aligned) + gpt.mel_pos_embedding(mel_aligned)

        cond_len = conds.size(1)
        text_seq_len = text_emb.size(1)
        mel_seq_len = mel_emb.size(1)
        attn_mask = torch.zeros(
            (batch_size, cond_len + text_seq_len + mel_seq_len),
            dtype=torch.long,
            device=device,
        )
        attn_mask[:, :cond_len] = 1
        for b, (t_len, m_len) in enumerate(zip(text_lens, mel_lens, strict=True)):
            attn_mask[b, cond_len : cond_len + t_len + 2] = 1
            attn_mask[b, cond_len + text_seq_len : cond_len + text_seq_len + m_len + 2] = 1

        emb = torch.cat([conds, text_emb, mel_emb], dim=1)
        gpt_out = gpt.gpt(inputs_embeds=emb, attention_mask=attn_mask, return_dict=True)
        enc = gpt.final_norm(gpt_out.last_hidden_state[:, cond_len:])
        return enc[:, -mel_seq_len:][:, :-2]
