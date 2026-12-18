from __future__ import annotations

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    autocast_ctx,
)
from ..provider_batches import complete

_STOP_CHECK_INTERVAL = 8


def _sample_logits_per_row(
    logits,
    do_sample: bool,
    temperature: float,
    top_k: int,
    top_p: float,
    generators: list,
):
    """Sample one token per row from `[B, V]` in float32 using isolated per-row generators."""
    import torch

    scores = logits.float()
    if not do_sample:
        return torch.argmax(scores, dim=-1)
    if temperature != 1.0:
        scores = scores / temperature
    if top_k > 0 and top_k < scores.shape[-1]:
        kth = torch.topk(scores, top_k, dim=-1).values[:, -1:]
        scores = scores.masked_fill(scores < kth, -torch.inf)
    if top_p < 1.0:
        sorted_logits, sorted_idx = torch.sort(scores, descending=True, dim=-1)
        probs_sorted = torch.softmax(sorted_logits, dim=-1)
        remove = (probs_sorted.cumsum(dim=-1) - probs_sorted) >= top_p
        remove[:, 0] = False
        sorted_logits = sorted_logits.masked_fill(remove, -torch.inf)
        scores = torch.full_like(scores, -torch.inf).scatter(1, sorted_idx, sorted_logits)

    # Independent random streams, followed by a single batched categorical draw.
    # Gumbel-max keeps logits in log space and never samples masked tokens.
    noise = torch.stack([torch.empty_like(scores[0]).exponential_(generator=gen) for gen in generators])
    return (scores - noise.clamp_min_(torch.finfo(scores.dtype).tiny).log_()).argmax(dim=-1)


def _apply_repetition_penalty_gpu(logits, seen_mask, penalty: float):
    """Apply HuggingFace-style repetition penalty on GPU with zero CPU syncs."""
    import torch

    scores = logits.float()
    if penalty == 1.0:
        return scores
    penalized = torch.where(scores < 0, scores * penalty, scores / penalty)
    return torch.where(seen_mask, penalized, scores)


def _build_qwen_prompt_embeds(
    model,
    processor,
    texts: list[str],
    languages: list[str],
    speakers: list[str | None],
    ref_codes: list[object | None],
    ref_spk_embeds: list[object | None],
    ref_texts: list[str | None],
    non_streaming_mode: bool,
    device,
    dtype,
):
    """Build per-row `(talker_input_embed, trailing_text_hidden, tts_pad_embed)` tensors."""
    import torch

    talker = model.talker
    talker_cfg = model.config.talker_config
    text_emb_fn = talker.get_text_embeddings()
    codec_emb_fn = talker.get_input_embeddings()

    rows = list(
        zip(
            texts,
            languages,
            speakers,
            ref_codes,
            ref_spk_embeds,
            ref_texts,
            strict=True,
        )
    )
    text_ids = []
    code_ids = [[talker_cfg.codec_pad_id, talker_cfg.codec_bos_id]]
    text_ids.append(
        [
            model.config.tts_bos_token_id,
            model.config.tts_eos_token_id,
            model.config.tts_pad_token_id,
        ]
    )
    icl_codes = {}

    def tokenize(prompt):
        return processor(text=prompt, return_tensors="pt", padding=False)["input_ids"].reshape(-1).tolist()

    for i, (text, lang, speaker, code, speaker_embedding, transcript) in enumerate(rows):
        ids = tokenize(f"<|im_start|>assistant\n{text}<|im_end|>\n<|im_start|>assistant\n")
        if len(ids) <= 8:
            raise ValueError(f"Empty Qwen speech prompt at row {i}")
        if code is not None and transcript:
            ref_ids = tokenize(f"<|im_start|>assistant\n{transcript}<|im_end|>\n")
            ids = ids[:3] + ref_ids[3:-2] + ids[3:]
            icl_codes[i] = code
        text_ids.append(ids[:-5])
        speaker_key = speaker.lower() if speaker and speaker_embedding is None else None
        lang_key = lang.lower()
        if speaker_key and lang_key in ("auto", "chinese") and talker_cfg.spk_is_dialect.get(speaker_key):
            lang_key = talker_cfg.spk_is_dialect[speaker_key]
        if lang_key == "auto":
            prefix = [talker_cfg.codec_nothink_id, talker_cfg.codec_think_bos_id]
        else:
            if lang_key not in talker_cfg.codec_language_id:
                raise ValueError(f"Unsupported Qwen language {lang!r}")
            prefix = [
                talker_cfg.codec_think_id,
                talker_cfg.codec_think_bos_id,
                talker_cfg.codec_language_id[lang_key],
            ]
        prefix.append(talker_cfg.codec_think_eos_id)
        if speaker_key:
            if speaker_key not in talker_cfg.spk_id:
                raise ValueError(f"Unsupported Qwen speaker {speaker!r}")
            prefix.append(talker_cfg.spk_id[speaker_key])
        code_ids.append(prefix)

    def packed(sequences, layer):
        lengths = [len(seq) for seq in sequences]
        ids = torch.tensor([i for seq in sequences for i in seq], dtype=torch.long, device=device)
        return layer(ids.unsqueeze(0)).split(lengths, dim=1)

    special, *projected = packed(text_ids, lambda ids: talker.text_projection(text_emb_fn(ids)))
    tts_bos_embed, tts_eos_embed, tts_pad_embed = special.split(1, dim=1)
    codec_special, *prefixes = packed(code_ids, codec_emb_fn)
    codec_pad, codec_bos = codec_special.split(1, dim=1)
    reference_embeds = {}
    if icl_codes:
        codes = torch.cat(list(icl_codes.values())).to(device)
        tables = [codec_emb_fn, *talker.code_predictor.get_input_embeddings()]
        if codes.shape[1] != len(tables):
            raise ValueError("Incompatible reference codebook count")
        combined = torch.stack([table(codes[:, j]) for j, table in enumerate(tables)]).sum(0)
        reference_embeds = dict(
            zip(
                icl_codes,
                combined.split([len(c) for c in icl_codes.values()]),
                strict=True,
            )
        )
    talker_embeds = []
    trailing_hiddens = []
    for i, (text_embed, prefix, ref_spk) in enumerate(zip(projected, prefixes, ref_spk_embeds, strict=True)):
        if ref_spk is not None:
            prefix = torch.cat([prefix, ref_spk.to(prefix).reshape(1, 1, -1)], dim=1)
        role = text_embed[:, :3]
        mid = torch.cat([prefix + tts_pad_embed, codec_pad + tts_bos_embed], dim=1)
        body = torch.cat([text_embed[:, 3:], tts_eos_embed], dim=1)
        voice = codec_bos
        if i in reference_embeds:
            voice = torch.cat([voice, reference_embeds[i][None]], dim=1)
        if non_streaming_mode:
            prompt = torch.cat([role, mid, body + codec_pad, voice + tts_pad_embed], dim=1)
            trailing = tts_pad_embed
        else:
            extra = max(0, voice.shape[1] - body.shape[1])
            aligned = torch.cat([body, tts_pad_embed.expand(1, extra, -1)], dim=1)
            prompt = torch.cat([role, mid, aligned[:, : voice.shape[1]] + voice], dim=1)
            trailing = body[:, voice.shape[1] :] if body.shape[1] > voice.shape[1] else tts_pad_embed
        talker_embeds.append(prompt.to(dtype))
        trailing_hiddens.append(trailing.to(dtype))

    return talker_embeds, trailing_hiddens, tts_pad_embed.to(dtype=dtype)


def batched_generate_qwen3_tts(
    model,
    processor,
    texts: list[str],
    languages: list[str],
    speakers: list[str | None],
    ref_codes: list[object | None],
    ref_spk_embeds: list[object | None],
    ref_texts: list[str | None],
    seeds: list[int],
    *,
    do_sample: bool,
    top_k: int,
    top_p: float,
    temperature: float,
    repetition_penalty: float,
    max_new_tokens: int,
    non_streaming_mode: bool,
    device,
    dtype,
    model_label: str,
) -> list[bytes]:
    """Run true batched left-padded Qwen3-TTS inference with per-row deterministic seeds."""
    import torch

    n = len(texts)
    talker = model.talker
    talker_cfg = model.config.talker_config
    code_predictor = talker.code_predictor
    eos_id = int(talker_cfg.codec_eos_token_id)
    num_code_groups = int(talker_cfg.num_code_groups)
    vocab_size = int(talker_cfg.vocab_size)
    # Explicit __init__ sampling args always take precedence over generation_config.json.
    sub_do_sample = bool(do_sample)
    sub_top_k = int(top_k)
    sub_top_p = float(top_p)
    sub_temp = float(temperature)
    # A neighbouring request must never change this row's generation budget.
    batch_max_new_tokens = int(max_new_tokens)

    raw_embeds, raw_trailing, tts_pad_embed = _build_qwen_prompt_embeds(
        model,
        processor,
        texts,
        languages,
        speakers,
        ref_codes,
        ref_spk_embeds,
        ref_texts,
        non_streaming_mode,
        device,
        dtype,
    )

    # Sort by prompt length to minimize left-padding waste; restore original order at return.
    ordered = sorted(range(n), key=lambda i: int(raw_embeds[i].shape[1]))
    sorted_embeds = [raw_embeds[i][0] for i in ordered]
    sorted_trailing = [raw_trailing[i][0] for i in ordered]
    sorted_seeds = [int(seeds[i]) for i in ordered]
    sorted_ref_codes = [ref_codes[i] for i in ordered]
    sorted_icl = [ref_codes[i] is not None and bool(ref_texts[i]) for i in ordered]

    orig_lens = torch.tensor([e.shape[0] for e in sorted_embeds], dtype=torch.long, device=device)
    max_p = int(orig_lens.max().item())
    dim = int(sorted_embeds[0].shape[1])
    padded_embeds = torch.zeros((n, max_p, dim), dtype=dtype, device=device)
    for b, emb in enumerate(sorted_embeds):
        padded_embeds[b, max_p - emb.shape[0] :, :] = emb

    num_pads = max_p - orig_lens
    attention_mask = (torch.arange(max_p, device=device).unsqueeze(0) >= num_pads.unsqueeze(1)).long()

    max_t = max(t.shape[0] for t in sorted_trailing)
    padded_trailing = tts_pad_embed.view(1, 1, -1).expand(n, max_t, -1).clone()
    for b, tr in enumerate(sorted_trailing):
        padded_trailing[b, : tr.shape[0], :] = tr

    suppress_ids = [i for i in range(vocab_size - 1024, vocab_size) if i != eos_id]
    suppress_tensor = torch.tensor(suppress_ids, dtype=torch.long, device=device)
    generators = [torch.Generator(device=device).manual_seed(s) for s in sorted_seeds]

    with autocast_ctx(device, dtype):
        pos_ids, _ = talker.get_rope_index(attention_mask)
        prefill_out = talker.model(
            input_ids=None,
            attention_mask=attention_mask,
            position_ids=pos_ids,
            inputs_embeds=padded_embeds,
            use_cache=True,
        )
        past_key_values = prefill_out.past_key_values
        past_hidden = prefill_out.last_hidden_state[:, -1:, :]
        logits = talker.codec_head(past_hidden)[:, 0, :]

    finished = torch.zeros(n, dtype=torch.bool, device=device)
    finish_step = torch.full((n,), -1, dtype=torch.long, device=device)
    eos_fill = torch.full((n,), eos_id, dtype=torch.long, device=device)
    seen_mask = torch.zeros((n, vocab_size), dtype=torch.bool, device=device)
    generated_frames: list[torch.Tensor] = []
    codec_emb_fn = talker.get_input_embeddings()
    sub_emb_fns = code_predictor.get_input_embeddings()

    for step in range(batch_max_new_tokens):
        step_scores = _apply_repetition_penalty_gpu(logits, seen_mask, repetition_penalty)
        step_scores[:, suppress_tensor] = -torch.inf
        if step < 2:
            step_scores[:, eos_id] = -torch.inf

        cb0 = _sample_logits_per_row(step_scores, do_sample, temperature, top_k, top_p, generators)
        newly_done = (cb0 == eos_id) & (~finished)
        finish_step = torch.where(newly_done, torch.full_like(finish_step, step), finish_step)
        finished = finished | newly_done
        cb0 = torch.where(finished, eos_fill, cb0)
        if (step + 1) % _STOP_CHECK_INTERVAL == 0 and bool(finished.all()):
            break

        active_col = (~finished).unsqueeze(1)
        prev_seen = seen_mask.gather(1, cb0.unsqueeze(1))
        seen_mask.scatter_(1, cb0.unsqueeze(1), prev_seen | active_col)

        # True batched code_predictor decoding for codebooks 1..num_code_groups-1.
        with autocast_ctx(device, dtype):
            last_id_hidden = codec_emb_fn(cb0.unsqueeze(1))
            pred_past = None
            sub_tokens: list[torch.Tensor] = []
            prev_sub = None
            for cb_idx in range(num_code_groups - 1):
                if cb_idx == 0:
                    pred_out = code_predictor(
                        inputs_embeds=torch.cat([past_hidden, last_id_hidden], dim=1),
                        past_key_values=None,
                        use_cache=True,
                    )
                else:
                    pred_out = code_predictor(
                        input_ids=prev_sub.unsqueeze(1),
                        past_key_values=pred_past,
                        use_cache=True,
                        generation_steps=cb_idx,
                    )
                pred_past = pred_out.past_key_values
                sub_logits = pred_out.logits[:, -1, :]
                prev_sub = _sample_logits_per_row(
                    sub_logits,
                    sub_do_sample,
                    sub_temp,
                    sub_top_k,
                    sub_top_p,
                    generators,
                )
                sub_tokens.append(prev_sub)

            frame_codes = torch.stack([cb0, *sub_tokens], dim=-1)  # [B, Q]
            generated_frames.append(frame_codes)

            codec_hiddens = [last_id_hidden] + [
                sub_emb_fns[i](sub_tokens[i].unsqueeze(1)) for i in range(num_code_groups - 1)
            ]
            step_embeds = torch.cat(codec_hiddens, dim=1).sum(dim=1, keepdim=True)
            if step < padded_trailing.shape[1]:
                step_embeds = step_embeds + padded_trailing[:, step : step + 1, :]
            else:
                step_embeds = step_embeds + tts_pad_embed

            attention_mask = torch.cat(
                [
                    attention_mask,
                    torch.ones((n, 1), dtype=attention_mask.dtype, device=device),
                ],
                dim=1,
            )
            # Each row's valid prefill positions are 0..orig_lens-1, so step `step` sits at orig_lens + step.
            step_pos = (orig_lens[:, None] + step).unsqueeze(0).expand(3, -1, -1)
            step_out = talker.model(
                input_ids=None,
                attention_mask=attention_mask,
                position_ids=step_pos,
                past_key_values=past_key_values,
                inputs_embeds=step_embeds,
                use_cache=True,
            )
            past_key_values = step_out.past_key_values
            past_hidden = step_out.last_hidden_state[:, -1:, :]
            logits = talker.codec_head(past_hidden)[:, 0, :]

    if not bool(finished.all()):
        raise GenerationLimitError(
            f"{model_label} reached its generation limit of {batch_max_new_tokens} tokens"
        )

    if not generated_frames:
        raise RuntimeError(f"{model_label} returned no audio")

    all_codes = torch.stack(generated_frames, dim=1)  # [B, S, Q]
    lengths = finish_step.tolist()
    codes_for_decode = []
    ref_lens: list[int] = []
    for b, length in enumerate(lengths):
        if length <= 0:
            raise RuntimeError(f"{model_label} returned no audio")
        row_codes = all_codes[b, :length, :]
        if sorted_icl[b] and sorted_ref_codes[b] is not None:
            rc = sorted_ref_codes[b].to(device)
            codes_for_decode.append(torch.cat([rc, row_codes], dim=0))
            ref_lens.append(int(rc.shape[0]))
        else:
            codes_for_decode.append(row_codes)
            ref_lens.append(0)

    wavs_all, sample_rate = model.speech_tokenizer.decode([{"audio_codes": c} for c in codes_for_decode])
    outputs: list[bytes | None] = [None] * n
    for b, (wav, ref_len, total_codes) in enumerate(zip(wavs_all, ref_lens, codes_for_decode, strict=True)):
        if ref_len > 0:
            cut = int(ref_len / max(int(total_codes.shape[0]), 1) * wav.shape[0])
            wav = wav[cut:]
        if len(wav) <= 1:
            raise RuntimeError(f"{model_label} returned no audio")
        outputs[ordered[b]] = encode_wav_bytes(wav, int(sample_rate))

    return complete(outputs)
