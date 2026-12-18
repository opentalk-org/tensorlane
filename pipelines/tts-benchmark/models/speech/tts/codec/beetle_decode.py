import itertools


def _guided_batch(logits, scales):
    """Nested CFG over `[N, 4, C]` -> `[N, C]`."""
    full, styleless, textless, none = (
        logits[:, 0],
        logits[:, 1],
        logits[:, 2],
        logits[:, 3],
    )
    return (
        none
        + scales["voice"] * (textless - none)
        + scales["text"] * (styleless - textless)
        + scales["style"] * (full - styleless)
    )


def _sample_rows(logits, temperature: float, top_p: float, generators, ended: list[bool]):
    """Per-row top-p sampling on GPU over `[N, C]` using isolated `torch.Generator`s; skips
    ended rows so their generators are never advanced extra times."""
    import torch

    probs = torch.softmax(logits.float() / temperature, dim=-1)
    ordered, order = probs.sort(dim=-1, descending=True)
    before = ordered.cumsum(-1) - ordered
    ordered = torch.where(before < top_p, ordered, 0.0)
    zero = torch.zeros((), dtype=torch.long, device=logits.device)
    picks = [
        zero if ended[row] else torch.multinomial(ordered[row], 1, generator=gen)[0]
        for row, gen in enumerate(generators)
    ]
    return order.gather(-1, torch.stack(picks).unsqueeze(1))[:, 0]


def _collate_prompt_batch(lexed_list, ref_list, model, device):
    """Collate `N` utterances (4 guidance branches each -> `B = 4 * N`) into one prefill batch."""
    import torch
    from traintts.modules.tts import context_mask, prompt_hidden
    from traintts.prompt import GROUP_NAMES
    from traintts.synthesize import GUIDANCE_DROPS

    cfg = model.config["tts"]
    n = len(lexed_list)
    g = len(GUIDANCE_DROPS)
    b = n * g
    p_max = max(len(lexed["ids"]) for lexed in lexed_list)
    u_max = max(len(lexed["units"]) for lexed in lexed_list)
    r_lat_max = max(len(ref["latents"]) for ref in ref_list)
    r_total = 1 + r_lat_max
    levels = cfg["levels"]
    speaker_dim = cfg["speaker_dim"]
    latent_dim = cfg["latent_dim"]

    base_drop = torch.tensor(
        [[group in drops for group in GROUP_NAMES] for drops in GUIDANCE_DROPS],
        dtype=torch.bool,
    )
    condition_drop = base_drop.repeat(n, 1)
    text_drop = condition_drop[:, GROUP_NAMES.index("text")]

    ids = torch.zeros(b, p_max, dtype=torch.long)
    mask = torch.zeros(b, p_max, dtype=torch.bool)
    group = torch.zeros(b, p_max, dtype=torch.long)
    frame = torch.zeros(b, p_max, dtype=torch.bool)
    emb_mask = torch.zeros(b, p_max, dtype=torch.bool)
    codes = torch.full((b, p_max, levels), -1, dtype=torch.long)
    register = torch.zeros(b, p_max, cfg["register_dim"])
    unit_weights = torch.zeros(b, u_max, p_max)
    voice_speakers = torch.zeros(b, 1, speaker_dim)
    reference = torch.zeros(b, r_lat_max, latent_dim)
    reference_voice = torch.zeros(b, r_total, dtype=torch.long)
    words: list[list[int]] = []
    spans: list[tuple[int, int, int]] = []
    span_positions: list[int] = []

    for utt_idx, (lexed, ref) in enumerate(zip(lexed_list, ref_list, strict=True)):
        p_len = len(lexed["ids"])
        ref_lat = ref["latents"]
        ref_len = len(ref_lat)
        for branch in range(g):
            row = utt_idx * g + branch
            ids[row, :p_len] = torch.tensor(lexed["ids"], dtype=torch.long)
            mask[row, :p_len] = True
            group[row, :p_len] = torch.tensor(lexed["groups"], dtype=torch.long)
            for first, count, _, _ in lexed["audio_slots"]:
                frame[row, first : first + count] = True
                codes[row, first : first + count] = ref["codes"][:count]
            for position, _label in lexed["emb_slots"]:
                emb_mask[row, position] = True
                register[row, position] = ref["register"]
            base = len(words)
            words.extend(lexed["speller_words"])
            for position, (word, first, end) in enumerate(lexed["speller_spans"]):
                if word >= 0:
                    spans.append((base + word, first, end))
                    span_positions.append(row * p_max + position)
            for unit, positions in enumerate(lexed["units"]):
                unit_weights[row, unit, positions] = (not text_drop[row]) / len(positions)
            voice_speakers[row, 0] = ref["speaker"]
            reference_voice[row, 0] = 1
            if ref_len > 0:
                reference[row, :ref_len] = ref_lat
                reference_voice[row, 1 : 1 + ref_len] = 1

    symbols = max([len(word) for word in words] + [1])
    speller_ids = torch.zeros(max(1, len(words)), symbols, dtype=torch.long)
    speller_mask = torch.zeros_like(speller_ids, dtype=torch.bool)
    for index, word in enumerate(words):
        speller_ids[index, : len(word)] = torch.tensor(word, dtype=torch.long)
        speller_mask[index, : len(word)] = True

    prefix_lengths = mask.sum(1)
    batch = {
        "prompt_ids": ids,
        "prompt_mask": mask,
        "prompt_frame": frame,
        "prompt_emb": emb_mask,
        "prompt_codes": codes,
        "prompt_register": register,
        "speller_ids": speller_ids,
        "speller_mask": speller_mask,
        "speller_spans": torch.tensor(spans, dtype=torch.long).view(-1, 3),
        "speller_positions": torch.tensor(span_positions, dtype=torch.long),
        "voice_speakers": voice_speakers,
        "reference": reference,
        "reference_voice": reference_voice,
        "context_positions": torch.cat(
            [
                torch.arange(p_max)[None].expand(b, -1),
                prefix_lengths[:, None] + torch.arange(r_total)[None],
            ],
            dim=1,
        ),
        "context_mask": context_mask(
            prefix_lengths,
            reference_voice,
            torch.zeros(b, dtype=torch.long),
            p_max,
            r_total,
            0,
        ),
        "unit_weights": unit_weights,
        "prefix_lengths": prefix_lengths,
        "prompt_group": group,
        "condition_drop": condition_drop,
        "prefix_keys": mask
        & ~prompt_hidden({"prompt_group": group, "condition_drop": condition_drop})
        & ~condition_drop.all(1)[:, None],
    }
    dtype = next(model.parameters()).dtype
    return {
        name: value.to(device, dtype if value.is_floating_point() else value.dtype)
        for name, value in batch.items()
    }


def _render_nar_batched(
    model,
    batch,
    cond_cache,
    codes_all,
    states_all,
    frame_units_all,
    unit_speakers,
    generated_counts,
    settings,
    generators,
):
    """Render NAR flow-matching latents in batched passes across active utterances."""
    import torch
    from traintts.modules.tts import PRE, SLICE, nar_mask
    from traintts.prompt import VOICE_GROUP
    from traintts.synthesize import guided_velocity

    device = next(model.parameters()).device
    dtype = next(model.parameters()).dtype
    latent_dim = model.config["tts"]["latent_dim"]
    n = len(generated_counts)
    p_len = batch["prompt_mask"].shape[1]
    r_len = batch["reference_voice"].shape[1]
    t_total = cond_cache[0][0].shape[2] - p_len - r_len
    sizes = settings["slice_sizes"]
    times = settings["times"]
    scales = settings["nar_guidance"]
    interval = settings["nar_guidance_interval"]
    pre_cap = settings["pre"]
    lookahead = settings["lookahead"]

    prefix_lengths = batch["prefix_lengths"][0::4]
    ref_voice = batch["reference_voice"][0::4]
    prompt_voice = batch["prompt_group"][0::4] == VOICE_GROUP
    frame_lengths = torch.tensor(generated_counts, dtype=torch.long, device=device)

    latents_out: list[list[torch.Tensor]] = [[] for _ in range(n)]
    slice_starts = [0] * n
    slice_index = 0
    while any(slice_starts[k] < generated_counts[k] for k in range(n)):
        size = sizes[min(slice_index, len(sizes) - 1)]
        active = [k for k in range(n) if slice_starts[k] < generated_counts[k]]
        a = len(active)
        counts = [min(size, generated_counts[k] - slice_starts[k]) for k in active]
        pres = [min(pre_cap, slice_starts[k]) for k in active]
        n_lens = [pres[j] + counts[j] for j in range(a)]
        n_max = max(n_lens)

        z = torch.zeros(a, n_max, latent_dim, device=device, dtype=dtype)
        role = torch.full((a, n_max), PRE, dtype=torch.long, device=device)
        valid = torch.zeros(a, n_max, dtype=torch.bool, device=device)
        labels = torch.zeros(a, n_max, dtype=torch.long, device=device)
        reach = torch.zeros(a, n_max, dtype=torch.long, device=device)
        positions = torch.zeros(a, n_max, dtype=torch.long, device=device)
        state_t = torch.zeros(a, n_max, model.width, device=device, dtype=dtype)
        codes_t = torch.zeros(a, n_max, model.config["tts"]["levels"], dtype=torch.long, device=device)

        for j, k in enumerate(active):
            start, pre_j, cnt = slice_starts[k], pres[j], counts[j]
            frames = list(range(start - pre_j, start + cnt))
            noise = torch.randn(cnt, latent_dim, generator=generators[k]).to(device, dtype)
            if pre_j > 0:
                clean = torch.stack([latents_out[k][f] for f in frames[:pre_j]]).to(device, dtype)
                z[j, :pre_j] = clean
            z[j, pre_j : pre_j + cnt] = noise
            role[j, pre_j : pre_j + cnt] = SLICE
            valid[j, : pre_j + cnt] = True
            reach[j, : pre_j + cnt] = min(start + cnt - 1 + lookahead, generated_counts[k] - 1)
            row_labels = [unit_speakers[k][frame_units_all[k][max(f, 0)]] for f in frames]
            labels[j, : pre_j + cnt] = torch.tensor(row_labels, dtype=torch.long, device=device)
            positions[j, : pre_j + cnt] = (
                prefix_lengths[k] + r_len + torch.tensor(frames, dtype=torch.long, device=device)
            )
            state_t[j, : pre_j + cnt] = torch.stack([states_all[k][max(f, 0)] for f in frames])
            codes_t[j, : pre_j + cnt] = torch.stack([codes_all[k][max(f, 0)] for f in frames])

        active_t = torch.tensor(active, dtype=torch.long, device=device)
        slice_mask = (role == SLICE) & valid
        no, yes = torch.zeros_like(valid), torch.ones_like(valid)
        win_id = torch.zeros_like(role)
        masks = [
            nar_mask(
                prefix_lengths[active_t],
                ref_voice[active_t],
                frame_lengths[active_t],
                p_len,
                r_len,
                t_total,
                role,
                labels,
                win_id,
                valid,
                reach,
                dropped,
                voiceless,
                prompt_voice[active_t],
            )
            for dropped, voiceless in ((no, no), (no, yes), (yes, no))
        ]
        win_pos = torch.arange(n_max, device=device)[None].expand(a, -1)
        nar_base = {
            "drop": no,
            "state": state_t,
            "codes": codes_t,
            "role": role,
            "window_position": win_pos,
            "positions": positions,
            "mask": masks[0],
        }
        branches = [
            nar_base,
            dict(nar_base, mask=masks[1]),
            dict(nar_base, drop=yes, mask=masks[2]),
        ]
        batched_nar = {name: torch.cat([br[name] for br in branches], dim=0) for name in nar_base}
        tripled_cache = [
            (k[active_t].repeat(3, 1, 1, 1), v[active_t].repeat(3, 1, 1, 1)) for k, v in cond_cache
        ]
        for high, low in itertools.pairwise(times):
            t_in = torch.where(slice_mask, high, 0.0).to(dtype)
            x = model.nar_inputs(z.repeat(3, 1, 1), t_in.repeat(3, 1), batched_nar)
            v_cond, v_voiceless, v_null = model.nar_v(x, tripled_cache, batched_nar).chunk(3, dim=0)
            vel = guided_velocity(v_cond, v_voiceless, v_null, scales, high, interval)
            z = torch.where(slice_mask[..., None], z - (high - low) * vel, z)

        for j, k in enumerate(active):
            pre_j, cnt = pres[j], counts[j]
            latents_out[k].extend(z[j, pre_j : pre_j + cnt].float().unbind(0))
            slice_starts[k] += cnt
        slice_index += 1

    return [torch.stack(row) for row in latents_out]
