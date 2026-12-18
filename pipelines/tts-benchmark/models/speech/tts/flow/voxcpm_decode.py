from __future__ import annotations

# Positions by which the attention caches grow.
WINDOW = 256
# Patches between two looks at which takes have ended.
CHECK = 4


def _decode_audio_batch(core, contexts, patches_list):
    """Batched AudioVAE decode grouped by exact latent length for zero padding distortion."""
    import torch

    groups: dict[int, list[int]] = {}
    for idx, (ctx, p) in enumerate(zip(contexts, patches_list, strict=True)):
        groups.setdefault(len(ctx) + len(p), []).append(idx)

    results: list[object | None] = [None] * len(patches_list)
    stride = int(core.patch_size) * int(core._decode_chunk_size)
    for idxs in groups.values():
        latents = torch.stack(
            [
                torch.cat([contexts[i].to(patches_list[i]), patches_list[i]]).permute(2, 0, 1).flatten(1)
                for i in idxs
            ],
            dim=0,
        )
        wav_batch = core.audio_vae.decode(latents.to(torch.float32)).squeeze(1).detach().cpu().numpy()
        for pos, row_i in enumerate(idxs):
            offset = len(contexts[row_i]) * stride
            results[row_i] = wav_batch[pos, offset:]
    return results


def _patches(
    core,
    prompts,
    generators,
    limits: list[int],
    cfg_value: float,
    inference_timesteps: int,
    min_len: int = 2,
    use_cuda_graph: bool = True,
):
    """Batched `VoxCPM2Model._inference` with per-row RNG and OOM-safe cleanup."""
    import torch

    steps = Steps(core, prompts, cfg_value, inference_timesteps, use_cuda_graph=use_cuda_graph)
    try:
        device, count = steps.hidden.device, len(prompts)
        caps = torch.tensor(limits, device=device)
        made = torch.zeros(
            count,
            max(limits),
            *steps.cond.shape[1:],
            dtype=steps.cond.dtype,
            device=device,
        )
        lengths = torch.zeros(count, dtype=torch.long, device=device)
        rows = torch.arange(count, device=device)
        for step in range(max(limits)):
            noise = torch.stack(
                [
                    torch.randn(
                        steps.cond.shape[2],
                        steps.cond.shape[1],
                        generator=generator,
                        **steps.kind,
                    )
                    for generator in generators
                ]
            )
            patch, stop = steps.step(noise)
            made[rows, step] = patch
            ended = ((stop == 1) & (step > min_len)) | (step + 1 >= caps[rows])
            lengths[rows] = torch.where(ended & (lengths[rows] == 0), step + 1, lengths[rows])
            if (step + 1) % CHECK == 0:
                keep = lengths[rows] == 0
                running = int(keep.sum())
                if not running:
                    break
                if running <= len(rows) // 2:
                    rows = rows[keep]
                    generators = [
                        generator for generator, kept in zip(generators, keep.tolist(), strict=True) if kept
                    ]
                    steps.keep(keep)
        return [row[:length] for row, length in zip(made, lengths.tolist(), strict=True)]
    finally:
        steps.reset()


class Steps:
    """One VoxCPM2 patch step for a batch, optionally captured as a CUDA graph."""

    def __init__(
        self,
        core,
        prompts,
        cfg_value: float,
        inference_timesteps: int,
        use_cuda_graph: bool = True,
    ):
        import torch

        self.core, self.cfg_value = core, cfg_value
        self.use_cuda_graph = use_cuda_graph
        device, dtype = core.base_lm.norm.weight.device, core.base_lm.norm.weight.dtype
        self.kind = {"device": device, "dtype": dtype}
        sizes = [len(prompt[0]) for prompt in prompts]
        self.at = max(sizes)
        self.position = torch.tensor([self.at], device=device)
        self.starts = torch.tensor([self.at - size for size in sizes], device=device)
        self.places = torch.tensor(sizes, device=device)
        times = torch.linspace(1, 0, inference_timesteps + 1, **self.kind)
        self.times = times + torch.cos(torch.pi / 2 * times) - 1 + times
        scale = core.config.lm_config.scale_emb if core.config.lm_config.use_mup else 1.0
        batch_size = len(prompts)
        patch_shape = prompts[0][1].shape[1:]

        # Right-pad prompts to `self.at` for a single batched causal prefill (causal attention
        # ensures positions 0..size-1 are bit-identical to unpadded prefill).
        tokens_b = torch.zeros((batch_size, self.at), dtype=torch.long, device=device)
        patches_b = torch.zeros((batch_size, self.at, *patch_shape), **self.kind)
        text_b = torch.zeros((batch_size, self.at, 1), dtype=torch.bool, device=device)
        spoken_b = torch.zeros((batch_size, self.at, 1), dtype=torch.bool, device=device)
        for i, ((tokens, patches, text_mask, spoken_mask, _), size) in enumerate(
            zip(prompts, sizes, strict=True)
        ):
            tokens_b[i, :size] = tokens.to(device)
            patches_b[i, :size] = patches.to(**self.kind)
            text_b[i, :size, 0] = text_mask.to(device)
            spoken_b[i, :size, 0] = spoken_mask.to(device)

        heard_b = core.enc_to_lm_proj(core.feat_encoder(patches_b)) * spoken_b
        read_b = core.base_lm.embed_tokens(tokens_b) * scale * text_b
        states_b, base_all = core.base_lm(inputs_embeds=read_b + heard_b, is_causal=True)
        states_b = core.fsq_layer(states_b) * spoken_b + states_b * text_b
        states_rest_b, rest_all = core.residual_lm(
            inputs_embeds=core.fusion_concat_proj(torch.cat((states_b, heard_b), dim=-1)),
            is_causal=True,
        )

        # Left-align each row's valid KV slice `[:size]` to `self.at` for batched decode.
        self.base = []
        self.rest = []
        for target, filled in ((self.base, base_all), (self.rest, rest_all)):
            for key_b, val_b in filled:
                keys_aligned = key_b.new_zeros(key_b.shape)
                vals_aligned = val_b.new_zeros(val_b.shape)
                for i, size in enumerate(sizes):
                    pad = self.at - size
                    keys_aligned[i, :, pad:] = key_b[i, :, :size]
                    vals_aligned[i, :, pad:] = val_b[i, :, :size]
                target.append([keys_aligned, vals_aligned])

        row_idx = torch.arange(batch_size, device=device)
        last_idx = self.places - 1
        self.hidden = states_b[row_idx, last_idx].contiguous()
        self.residual = states_rest_b[row_idx, last_idx].contiguous()
        self.cond = patches_b[row_idx, last_idx].contiguous()
        self.graph = None
        self.noise = None
        self.made = None
        self._fit()

    def reset(self) -> None:
        """Release KV caches and CUDA graph handles on exit or OOM."""
        self.graph = None
        self.noise = None
        self.made = None
        self.base = []
        self.rest = []

    def _fit(self, keep=None):
        width = (self.at // WINDOW + 1) * WINDOW
        for memory in (self.base, self.rest):
            for pair in memory:
                for side, cached in enumerate(pair):
                    if keep is not None:
                        cached = cached[keep]
                    wider = cached.new_zeros(*cached.shape[:2], width, cached.shape[3])
                    wider[:, :, : cached.shape[2]] = cached
                    pair[side] = wider
        self.graph = None

    def keep(self, rows):
        self.starts, self.places = self.starts[rows], self.places[rows]
        self.hidden, self.residual, self.cond = (
            self.hidden[rows],
            self.residual[rows],
            self.cond[rows],
        )
        self._fit(rows)

    def step(self, noise):
        import torch

        if self.at == self.base[0][0].shape[2]:
            self._fit()
        if not self.use_cuda_graph or noise.device.type != "cuda":
            self.noise = noise
            patch, stop = self._patch()
        else:
            if self.graph is None:
                self.noise = noise.clone()
                before = self.hidden.clone(), self.residual.clone(), self.cond.clone()
                self._patch()
                for state, kept in zip((self.hidden, self.residual, self.cond), before, strict=True):
                    state.copy_(kept)
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self.made = self._patch()
            else:
                self.noise.copy_(noise)
            self.graph.replay()
            patch, stop = self.made
        self.position += 1
        self.places += 1
        self.at += 1
        return patch, stop

    def _patch(self):
        import torch

        core = self.core
        mu = torch.cat(
            (core.lm_to_dit_proj(self.hidden), core.res_to_dit_proj(self.residual)),
            dim=-1,
        )
        patch = core.feat_decoder.solve_euler(
            x=self.noise,
            t_span=self.times,
            mu=mu,
            cond=self.cond.transpose(1, 2).contiguous(),
            cfg_value=self.cfg_value,
            use_cfg_zero_star=True,
        ).transpose(1, 2)
        stop = core.stop_head(core.stop_actn(core.stop_proj(self.hidden))).argmax(dim=-1)
        heard = core.enc_to_lm_proj(core.feat_encoder(patch[:, None]))[:, 0]
        positions = torch.arange(self.base[0][0].shape[2], device=heard.device)
        mask = (positions >= self.starts[:, None]) & (positions <= self.position)
        mask = mask[:, None, None, :]
        hidden = core.fsq_layer(self._state(core.base_lm, self.base, heard, mask))
        residual = self._state(
            core.residual_lm,
            self.rest,
            core.fusion_concat_proj(torch.cat((hidden, heard), dim=-1)),
            mask,
        )
        self.hidden.copy_(hidden)
        self.residual.copy_(residual)
        self.cond.copy_(patch)
        return patch, stop

    def _state(self, model, memory, x, mask):
        import torch

        turn = None
        if model.rope_emb is not None:
            turn = (
                model.rope_emb.cos_cached.index_select(0, self.places)[:, None, None],
                model.rope_emb.sin_cached.index_select(0, self.places)[:, None, None],
            )
        for layer, (keys, values) in zip(model.layers, memory, strict=True):
            attention = layer.self_attn
            scale = layer.scale_depth / layer.num_hidden_layers**0.5 if layer.use_mup else 1.0
            normed = layer.input_layernorm(x)
            query, key, value = (
                projection(normed).view(len(x), 1, heads, attention.head_dim).transpose(1, 2)
                for projection, heads in (
                    (attention.q_proj, attention.num_heads),
                    (attention.k_proj, attention.num_key_value_heads),
                    (attention.v_proj, attention.num_key_value_heads),
                )
            )
            if turn is not None:
                query, key = _turned(query, *turn), _turned(key, *turn)
            keys.index_copy_(2, self.position, key)
            values.index_copy_(2, self.position, value)
            attended = torch.nn.functional.scaled_dot_product_attention(
                query, keys, values, attn_mask=mask, enable_gqa=True
            )
            x = x + attention.o_proj(attended.transpose(1, 2).reshape(len(x), -1)) * scale
            x = x + layer.mlp(layer.post_attention_layernorm(x)) * scale
        return model.norm(x)


def _turned(x, cos, sin):
    import torch

    wide = x.float()
    half = wide.shape[-1] // 2
    return (wide * cos + torch.cat((-wide[..., half:], wide[..., :half]), dim=-1) * sin).to(x.dtype)
