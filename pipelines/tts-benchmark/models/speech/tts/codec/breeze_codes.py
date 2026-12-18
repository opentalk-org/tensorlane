from ....common.runtime import GenerationLimitError

_CHECK = 8
_AUDIO_TAG = "<|AUDIO|>"
_AUDIO_EOS = "<|audio_eos|>"
_INSTRUCTION_BOS = "<ins_bos>"
_INSTRUCTION_EOS = "<ins_eos>"


def _prepare_prompt_item(
    tokenizer,
    ref_codes,
    ref_text: str,
    text: str,
    instruction: str | None,
):
    """Build tokenized prompt + audio-code tensors in memory (zero temp files)."""
    import torch

    segments = [
        ("text", f"[S0]{ref_text}"),
        ("audio", ref_codes),
        (
            "text",
            f"[S0]{_INSTRUCTION_BOS}{instruction}{_INSTRUCTION_EOS}{text}"
            if instruction is not None
            else f"[S0]{text}",
        ),
    ]
    rendered: list[tuple[str, str]] = []
    for seg_type, payload in segments:
        if seg_type == "text":
            encoded = tokenizer(payload, add_special_tokens=True)
            rendered.append(
                (
                    "text",
                    tokenizer.decode(encoded["input_ids"], skip_special_tokens=False),
                )
            )
        else:
            placeholders = _AUDIO_TAG * int(payload.shape[0]) + _AUDIO_EOS
            rendered.append(("audio", placeholders))

    final_text = "".join(val for _, val in rendered)
    encoded = tokenizer(final_text, add_special_tokens=False, return_tensors="pt")
    text_ids_mask: list[bool] = []
    text_ids_len: list[int] = []
    for seg_type, val in rendered:
        seg_len = len(tokenizer(val, add_special_tokens=False)["input_ids"])
        if seg_type == "text":
            text_ids_mask.extend([True] * seg_len)
            text_ids_len.append(seg_len)
        else:
            text_ids_mask.extend([False] * seg_len)

    return {
        "input_ids": encoded["input_ids"],
        "attention_mask": encoded["attention_mask"],
        "audio_tokens": ref_codes.unsqueeze(0),
        "text_ids_mask": torch.tensor([text_ids_mask], dtype=torch.bool),
        "text_ids_len": torch.tensor(text_ids_len, dtype=torch.long),
    }


def _collate_left_padded(tokenizer, items: list[dict], device):
    """Left-pad a batch of Breeze prompt dicts onto `device`."""
    import torch
    import torch.nn.functional as F

    pad_id = tokenizer.pad_token_id
    if pad_id is None:
        pad_id = tokenizer.eos_token_id
    if pad_id is None:
        raise ValueError("Tokenizer has no pad_token_id or eos_token_id")

    audio_tokens = torch.cat([item["audio_tokens"] for item in items], dim=1)
    max_len = max(item["input_ids"].shape[1] for item in items)
    input_ids_list = []
    attention_mask_list = []
    text_ids_mask_list = []
    for item in items:
        pad_len = max_len - item["input_ids"].shape[1]
        if pad_len > 0:
            input_ids_list.append(F.pad(item["input_ids"], (pad_len, 0), value=pad_id))
            attention_mask_list.append(F.pad(item["attention_mask"], (pad_len, 0), value=0))
            text_ids_mask_list.append(F.pad(item["text_ids_mask"], (pad_len, 0), value=False))
        else:
            input_ids_list.append(item["input_ids"])
            attention_mask_list.append(item["attention_mask"])
            text_ids_mask_list.append(item["text_ids_mask"])

    return {
        "input_ids": torch.cat(input_ids_list, dim=0).to(device),
        "attention_mask": torch.cat(attention_mask_list, dim=0).to(device),
        "text_ids_mask": torch.cat(text_ids_mask_list, dim=0).to(device),
        "text_ids_len": torch.cat([item["text_ids_len"] for item in items], dim=0).to(device),
        "input_values": audio_tokens.to(device) if audio_tokens.shape[1] > 0 else None,
    }


def _sample_with_generators(
    logits, do_sample: bool, temperature: float, top_k: int, top_p: float, generators
):
    """Per-row sampling over `[B, V]` using isolated per-row `torch.Generator`s."""
    import torch

    if not do_sample:
        return torch.argmax(logits, dim=-1)
    scores = logits.float()
    if temperature > 0 and temperature != 1.0:
        scores = scores / temperature
    if top_k > 0 and top_k < scores.shape[-1]:
        kth = torch.topk(scores, top_k, dim=-1).values[:, -1:]
        scores = scores.masked_fill(scores < kth, -torch.inf)
    if top_p < 1.0:
        sorted_logits, sorted_idx = torch.sort(scores, descending=True, dim=-1)
        probs = torch.softmax(sorted_logits, dim=-1)
        remove = (probs.cumsum(dim=-1) - probs) >= top_p
        remove[:, 0] = False
        sorted_logits = sorted_logits.masked_fill(remove, -torch.inf)
        scores = torch.full_like(scores, -torch.inf).scatter(1, sorted_idx, sorted_logits)
    probs = torch.softmax(scores, dim=-1)
    return torch.stack(
        [torch.multinomial(probs[row], 1, generator=gen)[0] for row, gen in enumerate(generators)]
    )


def _generate_depth_frames(
    model,
    first_tokens,
    cond_hidden,
    uncond_hidden,
    guidance_scale: float,
    generators,
):
    """Run batched depth decoder over codebooks 1..num_codebooks-1 with per-row generators."""
    import torch

    depth = model.depth_decoder
    gcfg = depth.generation_config
    num_codebooks = int(model.config.num_codebooks)
    codebook_size = int(model.config.codec_config.codebook_size)
    do_sample = bool(getattr(gcfg, "do_sample", True))
    temperature = float(getattr(gcfg, "temperature", 1.0) or 1.0)
    top_k = int(getattr(gcfg, "top_k", 0) or 0)
    top_p = float(getattr(gcfg, "top_p", 1.0) or 1.0)
    use_cfg = guidance_scale != 1.0 and uncond_hidden is not None

    # Position 0 is placeholder 0, position 1 is the backbone's first codebook token.
    seq = torch.stack([torch.zeros_like(first_tokens), first_tokens], dim=1)
    past_cond = None
    past_uncond = None
    try:
        for step in range(num_codebooks - 1):
            step_ids = seq if step == 0 else seq[:, -1:]
            out_c = depth(
                input_ids=step_ids,
                backbone_last_hidden_state=cond_hidden if step == 0 else None,
                past_key_values=past_cond,
                use_cache=True,
            )
            past_cond = out_c.past_key_values
            logits = out_c.logits[:, -1, :].float()
            if use_cfg:
                out_u = depth(
                    input_ids=step_ids,
                    backbone_last_hidden_state=uncond_hidden if step == 0 else None,
                    past_key_values=past_uncond,
                    use_cache=True,
                )
                past_uncond = out_u.past_key_values
                uncond_logits = out_u.logits[:, -1, :].float()
                logits = uncond_logits + guidance_scale * (logits - uncond_logits)
            logits[:, codebook_size:] = -torch.inf
            nxt = _sample_with_generators(logits, do_sample, temperature, top_k, top_p, generators)
            seq = torch.cat([seq, nxt[:, None]], dim=1)
        return seq[:, 1:]
    finally:
        past_cond = None
        past_uncond = None


def _compact_kv_cache(past_key_values, keep_idx):
    """Select active batch rows from a Hugging Face `Cache` or tuple KV cache."""
    if past_key_values is None:
        return None
    if hasattr(past_key_values, "batch_select_indices"):
        past_key_values.batch_select_indices(keep_idx)
        return past_key_values
    return tuple(tuple(t.index_select(0, keep_idx) for t in layer) for layer in past_key_values)


def _generate_codes_batched(
    model,
    pos_inputs: dict,
    neg_inputs: dict | None,
    seeds: list[int],
    max_new_tokens: int,
    guidance_scale: float,
    repetition_penalty: float,
):
    """Batched Breeze backbone + depth-decoder loop with per-row `torch.Generator` sampling
    and periodic slot compaction."""
    import torch
    from transformers.generation.logits_process import RepetitionPenaltyLogitsProcessor

    device = pos_inputs["input_ids"].device
    n = len(seeds)
    num_codebooks = int(model.config.num_codebooks)
    eos_id = int(model.config.vocab_size)
    gcfg = model.generation_config
    do_sample = bool(getattr(gcfg, "do_sample", True))
    temperature = float(getattr(gcfg, "temperature", 1.0) or 1.0)
    top_k = int(getattr(gcfg, "top_k", 0) or 0)
    top_p = float(getattr(gcfg, "top_p", 1.0) or 1.0)
    rep_proc = (
        RepetitionPenaltyLogitsProcessor(penalty=float(repetition_penalty))
        if repetition_penalty != 1.0
        else None
    )
    use_cfg = neg_inputs is not None and guidance_scale != 1.0
    active_gens = [torch.Generator(device=device).manual_seed(row_seed) for row_seed in seeds]
    active_rows = torch.arange(n, dtype=torch.long, device=device)

    history_c0 = torch.empty((n, max_new_tokens), dtype=torch.long, device=device)
    frames_out = torch.zeros((n, max_new_tokens, num_codebooks), dtype=torch.long, device=device)
    lengths = torch.full((n,), -1, dtype=torch.long, device=device)
    ended = torch.zeros(n, dtype=torch.bool, device=device)

    pos_mask = pos_inputs["attention_mask"]
    neg_mask = neg_inputs["attention_mask"] if use_cfg else None
    past_pos = None
    past_neg = None
    next_frame = None
    try:
        for step in range(max_new_tokens):
            cur_n = len(active_rows)
            if step == 0:
                out_pos = model(
                    input_ids=pos_inputs["input_ids"],
                    attention_mask=pos_mask,
                    input_values=pos_inputs["input_values"],
                    text_ids_mask=pos_inputs["text_ids_mask"],
                    text_ids_len=pos_inputs["text_ids_len"],
                    use_cache=True,
                    output_hidden_states=True,
                )
            else:
                pos_mask = torch.cat(
                    [
                        pos_mask,
                        torch.ones((cur_n, 1), dtype=pos_mask.dtype, device=device),
                    ],
                    dim=1,
                )
                out_pos = model(
                    input_ids=next_frame[:, None, :],
                    attention_mask=pos_mask,
                    past_key_values=past_pos,
                    use_cache=True,
                    output_hidden_states=True,
                )
            past_pos = out_pos.past_key_values
            logits = out_pos.logits[:, -1, :].float()
            cond_hidden = out_pos.hidden_states[-1][:, -1, :]
            uncond_hidden = None

            if use_cfg:
                if step == 0:
                    out_neg = model(
                        input_ids=neg_inputs["input_ids"],
                        attention_mask=neg_mask,
                        input_values=neg_inputs["input_values"],
                        text_ids_mask=neg_inputs["text_ids_mask"],
                        text_ids_len=neg_inputs["text_ids_len"],
                        use_cache=True,
                        output_hidden_states=True,
                    )
                else:
                    assert neg_mask is not None
                    neg_mask = torch.cat(
                        [
                            neg_mask,
                            torch.ones((cur_n, 1), dtype=neg_mask.dtype, device=device),
                        ],
                        dim=1,
                    )
                    out_neg = model(
                        input_ids=next_frame[:, None, :],
                        attention_mask=neg_mask,
                        past_key_values=past_neg,
                        use_cache=True,
                        output_hidden_states=True,
                    )
                past_neg = out_neg.past_key_values
                neg_logits = out_neg.logits[:, -1, :].float()
                logits = neg_logits + guidance_scale * (logits - neg_logits)
                uncond_hidden = out_neg.hidden_states[-1][:, -1, :]

            if rep_proc is not None and step > 0:
                logits = rep_proc(history_c0[:, :step], logits)
            model._mask_reserved_codec_logits(logits)
            c0 = _sample_with_generators(logits, do_sample, temperature, top_k, top_p, active_gens)
            history_c0[:, step] = c0

            just_ended = (c0 == eos_id) & ~ended
            lengths[active_rows] = torch.where(just_ended, step, lengths[active_rows])
            ended = ended | just_ended
            if step == max_new_tokens - 1:
                break
            if (step + 1) % _CHECK == 0:
                keep = ~ended
                running = int(keep.sum())
                if running == 0:
                    break
                if running < cur_n:
                    keep_idx = keep.nonzero(as_tuple=False)[:, 0]
                    keep_list = keep.tolist()
                    active_rows = active_rows[keep_idx]
                    active_gens = [gen for gen, kept in zip(active_gens, keep_list, strict=True) if kept]
                    history_c0 = history_c0[keep_idx]
                    ended = ended[keep_idx]
                    pos_mask = pos_mask[keep_idx]
                    past_pos = _compact_kv_cache(past_pos, keep_idx)
                    c0 = c0[keep_idx]
                    cond_hidden = cond_hidden[keep_idx]
                    if use_cfg:
                        assert neg_mask is not None
                        neg_mask = neg_mask[keep_idx]
                        past_neg = _compact_kv_cache(past_neg, keep_idx)
                        uncond_hidden = uncond_hidden[keep_idx] if uncond_hidden is not None else None

            c0_safe = torch.where(ended, 0, c0)
            next_frame = _generate_depth_frames(
                model,
                c0_safe,
                cond_hidden,
                uncond_hidden,
                guidance_scale,
                active_gens,
            )
            frames_out[active_rows, step] = next_frame

        out_codes = []
        for row in range(n):
            row_len = int(lengths[row].item())
            if row_len < 0:
                raise GenerationLimitError("Breeze TTS 2 reached its generation limit")
            out_codes.append(frames_out[row, :row_len].contiguous())
        return out_codes
    finally:
        past_pos = None
        past_neg = None
