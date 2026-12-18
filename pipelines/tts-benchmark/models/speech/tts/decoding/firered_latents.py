"""FireRedTTS3 latent generation over the active rows of a batch."""

from ....common.runtime import autocast_ctx

# Patches of 160 ms after which the model's loop gives a sentence up, and before which it lets none end.
MOST, LEAST = 400, 6
# Steps between two looks at which sentences have ended.
CHECK = 4


def _latents(
    core,
    prompts,
    tokens,
    seeds,
    stop_threshold: float,
    n_timesteps: int,
    inference_cfg: float,
    amp_dtype,
    use_cuda_graph: bool,
):
    """Batched `FireRedTTS3BaseCore.generate` with per-row RNG and dynamic batch shrinking."""
    import torch

    device = core.device
    embeds = [
        torch.cat(
            [
                core.spk_proj_llm(speaker).unsqueeze(1),
                core.backbone_llm.embed_tokens(tok),
                patches,
            ],
            dim=1,
        )[0]
        for (_, speaker, patches, _), tok in zip(prompts, tokens, strict=True)
    ]
    width = max(len(embed) for embed in embeds)
    mask = torch.stack(
        [(torch.arange(width, device=device) >= width - len(embed)).long() for embed in embeds]
    )
    position_ids = (mask.long().cumsum(-1) - 1).clamp(min=0)
    next_pos = position_ids[:, -1:] + 1
    embeds_t = torch.stack(
        [torch.nn.functional.pad(embed, (0, 0, width - len(embed), 0)) for embed in embeds]
    )
    with autocast_ctx(device, amp_dtype):
        output = core.backbone_llm(
            inputs_embeds=embeds_t,
            attention_mask=mask,
            position_ids=position_ids,
            use_cache=True,
        )
    memory, hidden = output.past_key_values, output.last_hidden_state
    recent = hidden[:, -1 - core.history_patches :].float()
    for row, (_, _, patches, _) in enumerate(prompts):
        recent[row, : max(0, recent.shape[1] - patches.shape[1])] = 0
    history = torch.cat(
        [
            torch.nn.functional.pad(latents, (0, 0, core.history_length, 0))[:, -core.history_length :]
            for latents, _, _, _ in prompts
        ]
    )
    flow = _Flow(
        core,
        torch.cat([speaker for _, speaker, _, _ in prompts]),
        n_timesteps,
        inference_cfg,
        amp_dtype=amp_dtype,
        use_cuda_graph=use_cuda_graph,
    )
    generators = [torch.Generator(device).manual_seed(row_seed) for row_seed in seeds]
    made = torch.zeros(len(seeds), MOST * core.patch_size, core.redae_dim, device=device)
    lengths = torch.full((len(seeds),), -1, device=device)
    rows = torch.arange(len(seeds), device=device)
    for step in range(MOST + 1):
        if step >= LEAST:
            stop_prob = torch.sigmoid(core.stop_head(hidden[:, -1].float()).squeeze(-1).float())
            ending = (stop_prob >= stop_threshold) & (lengths[rows] < 0)
            lengths[rows] = torch.where(ending, step, lengths[rows])
            if step % CHECK == 0 or step == MOST:
                keep = lengths[rows] < 0
                running = int(keep.sum())
                if not running or step == MOST:
                    break
                if running <= len(rows) // 2:
                    rows, mask, next_pos, recent, history = (
                        rows[keep],
                        mask[keep],
                        next_pos[keep],
                        recent[keep],
                        history[keep],
                    )
                    generators = [
                        generator for generator, kept in zip(generators, keep.tolist(), strict=True) if kept
                    ]
                    memory.batch_select_indices(keep.nonzero()[:, 0])
                    flow.keep(keep)
        noise = torch.stack(
            [
                torch.randn(core.patch_size, core.redae_dim, generator=generator, device=device)
                for generator in generators
            ]
        )
        patch, step_embeds = flow.step(history, recent, noise)
        made[rows, step * core.patch_size : (step + 1) * core.patch_size] = patch
        history = torch.cat([history[:, core.patch_size :], patch], dim=1)
        mask = torch.cat([mask, mask.new_ones(len(mask), 1)], dim=1)
        with autocast_ctx(device, amp_dtype):
            output = core.backbone_llm(
                inputs_embeds=step_embeds,
                attention_mask=mask,
                position_ids=next_pos,
                past_key_values=memory,
                use_cache=True,
            )
        next_pos = next_pos + 1
        memory, hidden = output.past_key_values, output.last_hidden_state
        recent = torch.cat([recent[:, 1:], hidden[:, -1:].to(recent.dtype)], dim=1)
    return [
        None if length < 0 else latents[: length * core.patch_size]
        for latents, length in zip(made, lengths.tolist(), strict=True)
    ]


class _Flow:
    """Flow-matching head + patch encoder for batched sentences, with opt-in CUDA graph."""

    def __init__(
        self,
        core,
        speakers,
        n_timesteps: int,
        inference_cfg: float,
        amp_dtype,
        use_cuda_graph: bool,
    ):
        import torch

        self.core = core
        self.inference_cfg = inference_cfg
        self.amp_dtype = amp_dtype
        self.use_cuda_graph = use_cuda_graph
        self.speakers = core.spk_proj_dit(speakers)
        times = torch.linspace(0, 1, n_timesteps + 1, device=speakers.device)
        self.times = 1 - torch.cos(times * 0.5 * torch.pi)
        self.graph = None
        self.inputs = None
        self.outputs = None

    def keep(self, rows):
        self.speakers = self.speakers[rows]
        self.graph = None

    def step(self, history, recent, noise):
        import torch

        if not self.use_cuda_graph or noise.device.type != "cuda":
            self.inputs = (history, recent, noise)
            return self._patch()
        if self.graph is None:
            self.inputs = (history.clone(), recent.clone(), noise.clone())
            self._patch()
            self.graph = torch.cuda.CUDAGraph()
            with torch.cuda.graph(self.graph):
                self.outputs = self._patch()
        else:
            for held, value in zip(self.inputs, (history, recent, noise), strict=True):
                held.copy_(value)
        self.graph.replay()
        return tuple(output.clone() for output in self.outputs)

    def _patch(self):
        import torch

        core = self.core
        history, recent, noise = self.inputs
        size = core.patch_size
        patches = torch.cat([history, noise], dim=1)
        condition = torch.cat(
            [
                core.dit_head(recent).repeat_interleave(size, dim=1),
                self.speakers.unsqueeze(1).repeat(1, patches.shape[1], 1),
            ],
            dim=-1,
        )
        for time, after in zip(self.times[:-1], self.times[1:], strict=True):
            inputs = torch.cat([patches, condition], dim=2)
            if self.inference_cfg > 0:
                inputs = torch.cat([inputs, torch.cat([patches, condition * 0], dim=2)])
            with autocast_ctx(inputs.device, self.amp_dtype):
                speed = core.dit(x=inputs, t=time.expand(len(inputs)))
            speed = speed.float()
            if self.inference_cfg > 0:
                guided, free = speed.chunk(2)
                speed = (1.0 + self.inference_cfg) * guided - self.inference_cfg * free
            patches = torch.cat(
                [
                    patches[:, :-size],
                    patches[:, -size:] + (after - time) * speed[:, -size:],
                ],
                dim=1,
            )
        patch = patches[:, -size:]
        return patch, core.patch_encoder(patch.reshape(1, -1, patch.shape[-1])).transpose(0, 1)
