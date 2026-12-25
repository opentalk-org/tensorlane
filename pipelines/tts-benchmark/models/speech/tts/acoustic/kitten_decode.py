from __future__ import annotations

WINDOW = 512
CHECK = 16
DROP = 8


def _rotate(x, cos, sin):
    import torch

    half = x.shape[-1] // 2
    return x * cos + torch.cat([-x[..., half:], x[..., :half]], dim=-1) * sin


class _Steps:
    """Batched autoregressive decoder + float32 sampling loop with fixed-width KV cache."""

    def __init__(
        self,
        llm,
        token_map,
        prompts,
        speakers,
        uniform,
        temperature: float,
        top_k: int | None,
        top_p: float,
        min_p: float | None,
        repetition_penalty: float,
        repetition_window: int | None,
        token_run_penalty: float | None,
        token_run_grace: int,
        use_cuda_graph: bool = False,
    ) -> None:
        import torch

        if temperature <= 0:
            raise ValueError(f"KittenTTS2 temperature must be positive, got {temperature!r}")
        core, config, device = llm.model, llm.config, llm.device
        self.llm = llm
        self.uniform = uniform
        self.use_cuda_graph = use_cuda_graph
        self.temperature = float(temperature)
        self.top_p = float(top_p)
        self.min_p = float(min_p or 0.0)
        self.top_k = min(top_k or config.vocab_size, config.vocab_size)
        self.penalty = float(repetition_penalty)
        self.run_penalty = float(token_run_penalty or 0.0)
        self.grace = int(token_run_grace)
        self.low = token_map.audio_id_base
        self.high = token_map.audio_id_end
        self.ends = (token_map.speech_end_id, token_map.stop_id)
        self.exempt = torch.tensor(self.ends, device=device)

        batch_size = len(prompts)
        sizes = [len(prompt) for prompt in prompts]
        self.base = max(sizes) - 1
        self.clock = 0
        self.time = torch.zeros(1, dtype=torch.long, device=device)
        starts_list = [self.base + 1 - size for size in sizes]
        self.starts = torch.tensor(starts_list, device=device)
        self.ids = torch.tensor([prompt[-1] for prompt in prompts], device=device)
        self.run = torch.ones(batch_size, dtype=torch.long, device=device)
        if repetition_window:
            seen = [[self.ends[0]] * repetition_window for _ in prompts]
        else:
            width = max(sizes) + uniform.shape[1] + CHECK
            seen = [
                [self.ends[0]] * (width - size) + list(prompt)
                for prompt, size in zip(prompts, sizes, strict=True)
            ]
        self.seen = torch.tensor(seen, device=device)
        self.tokens = torch.zeros((batch_size, uniform.shape[1] + CHECK), dtype=torch.long, device=device)
        self.ended = torch.zeros(batch_size, dtype=torch.bool, device=device)
        kv_heads = config.num_key_value_heads
        head_dim = config.head_dim
        shape = (batch_size, kv_heads, self.base, head_dim)
        self.keys = [torch.zeros(shape, dtype=llm.dtype, device=device) for _ in core.layers]
        self.values = [torch.zeros(shape, dtype=llm.dtype, device=device) for _ in core.layers]
        self.graph = None
        self._fit()

        # Single left-padded batched prefill over all prompts in the batch.
        prefill_ids = torch.zeros((batch_size, self.base), dtype=torch.long, device=device)
        prefill_mask = torch.zeros((batch_size, self.base), dtype=torch.long, device=device)
        for row, (prompt, start) in enumerate(zip(prompts, starts_list, strict=True)):
            if start < self.base:
                prefill_ids[row, start:] = torch.tensor(prompt[:-1], dtype=torch.long, device=device)
                prefill_mask[row, start:] = 1
        prefill_embeds = core.embed_tokens(prefill_ids)
        spk_stack = torch.cat(speakers, dim=0).to(device=device, dtype=prefill_embeds.dtype)
        projected_spk = llm.spk_proj(spk_stack)
        for row, start in enumerate(starts_list):
            if start < self.base:
                prefill_embeds[row, start] = projected_spk[row]
        prefill_pos = torch.arange(self.base, device=device).unsqueeze(0).expand(batch_size, -1)

        made: list = []
        hooks = [
            module.register_forward_hook(lambda _module, _inputs, output: made.append(output))
            for layer in core.layers
            for module in (layer.self_attn.k_norm, layer.self_attn.v_proj)
        ]
        try:
            core(
                inputs_embeds=prefill_embeds,
                attention_mask=prefill_mask,
                position_ids=prefill_pos,
                use_cache=False,
            )
            cos_pre = self.cos[: self.base]
            sin_pre = self.sin[: self.base]
            for layer in range(len(core.layers)):
                key, value = made[2 * layer : 2 * layer + 2]
                # key: (B, base, kv_heads, head_dim) or (B, kv_heads, base, head_dim)
                if key.shape[1] == self.base and key.shape[2] == kv_heads:
                    key_bhld = key.transpose(1, 2)
                else:
                    key_bhld = key
                self.keys[layer][:, :, : self.base] = _rotate(key_bhld, cos_pre, sin_pre)
                self.values[layer][:, :, : self.base] = value.view(
                    batch_size, self.base, kv_heads, head_dim
                ).transpose(1, 2)
        finally:
            for hook in hooks:
                hook.remove()

    def _fit(self, keep=None) -> None:
        import torch

        width = ((self.base + self.clock) // WINDOW + 1) * WINDOW
        for memories in (self.keys, self.values):
            for layer, memory in enumerate(memories):
                if keep is not None:
                    memory = memory[keep]
                wider = memory.new_zeros(*memory.shape[:2], width, memory.shape[3])
                wider[:, :, : memory.shape[2]] = memory
                memories[layer] = wider
        core = self.llm.model
        cos, sin = core.rotary_emb(
            core.embed_tokens.weight, torch.arange(width, device=self.llm.device)[None]
        )
        self.cos, self.sin = cos[0], sin[0]
        self.graph = None

    def keep(self, rows: list[bool]) -> None:
        import torch

        mask = torch.tensor(rows, device=self.llm.device)
        self.starts = self.starts[mask]
        self.ids = self.ids[mask]
        self.run = self.run[mask]
        self.seen = self.seen[mask]
        self.tokens = self.tokens[mask]
        self.ended = self.ended[mask]
        self.uniform = self.uniform[mask]
        self._fit(mask)

    def step(self) -> None:
        import torch

        if self.base + self.clock == self.keys[0].shape[2]:
            self._fit()
        if self.ids.device.type != "cuda" or not self.use_cuda_graph:
            token = self._step()
        else:
            if self.graph is None:
                saved_ended = self.ended.clone()
                warmup_stream = torch.cuda.Stream()
                warmup_stream.wait_stream(torch.cuda.current_stream())
                with torch.cuda.stream(warmup_stream):
                    self._step()
                torch.cuda.current_stream().wait_stream(warmup_stream)
                self.ended.copy_(saved_ended)
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self.token = self._step()
                self.ended.copy_(saved_ended)
            self.graph.replay()
            token = self.token
        self.run.copy_(torch.where(token == self.ids, self.run + 1, 1))
        self.seen.index_copy_(1, self.time % self.seen.shape[1], token[:, None])
        self.ids.copy_(token)
        self.time += 1
        self.clock += 1

    def _step(self):
        import torch

        llm, core = self.llm, self.llm.model
        position = self.time + self.base
        x = core.embed_tokens(self.ids)[:, None]
        rows, width = len(x), self.keys[0].shape[2]
        positions = torch.arange(width, device=x.device)
        mask = torch.where(
            (positions >= self.starts[:, None]) & (positions <= position),
            0.0,
            -torch.inf,
        )[:, None, :, None]
        cos = self.cos.index_select(0, position)
        sin = self.sin.index_select(0, position)
        for layer, keys, values in zip(core.layers, self.keys, self.values, strict=True):
            attention = layer.self_attn
            key_heads, size = keys.shape[1], keys.shape[3]
            hidden = layer.input_layernorm(x)
            query = attention.q_norm(attention.q_proj(hidden).view(rows, -1, size))
            key = attention.k_norm(attention.k_proj(hidden).view(rows, -1, size))
            keys.index_copy_(2, position, _rotate(key, cos, sin)[:, :, None])
            values.index_copy_(2, position, attention.v_proj(hidden).view(rows, key_heads, 1, size))
            query = _rotate(query, cos, sin).reshape(rows, key_heads, -1, size)
            scores = torch.matmul(keys, query.transpose(-1, -2)).float() / size**0.5 + mask
            weights = torch.softmax(scores, dim=-2).to(values.dtype)
            attended = torch.matmul(weights.transpose(-1, -2), values)
            x = x + attention.o_proj(attended.reshape(rows, 1, -1))
            x = x + layer.mlp(layer.post_attention_layernorm(x))

        logits = llm.lm_head(core.norm(x))[:, 0].float()
        held = (self.ids >= self.low) & (self.ids < self.high) & (self.run >= self.grace)
        push = torch.where(held, (self.run - self.grace + 1) * self.run_penalty, 0.0)
        logits.scatter_add_(1, self.ids[:, None], -push[:, None].to(logits.dtype))
        seen = logits.gather(1, self.seen)
        ends = logits.index_select(1, self.exempt)
        logits.scatter_(
            1,
            self.seen,
            torch.where(seen < 0, seen * self.penalty, seen / self.penalty),
        )
        logits.index_copy_(1, self.exempt, ends)

        top, ids = (logits / self.temperature).topk(self.top_k)
        tail = top.softmax(-1).flip(-1).cumsum(-1).flip(-1)
        top[:, 1:] = top[:, 1:].masked_fill(tail[:, 1:] <= 1.0 - self.top_p, -torch.inf)
        likely = top.softmax(-1)
        top[:, 1:] = top[:, 1:].masked_fill(likely[:, 1:] < self.min_p * likely[:, :1], -torch.inf)
        cumulative = top.softmax(-1).float().cumsum(-1)
        cumulative[:, -1] = 1.0
        draw = self.uniform.index_select(1, self.time.clamp(max=self.uniform.shape[1] - 1))
        last = (top > -torch.inf).sum(-1, keepdim=True) - 1
        token = ids.gather(1, torch.searchsorted(cumulative, draw, right=True).minimum(last))
        self.tokens.index_copy_(1, self.time, token)
        for end in self.ends:
            self.ended |= token[:, 0] == end
        return token[:, 0]


def _generate_batch(
    llm,
    token_map,
    prompts,
    speakers,
    budgets,
    uniform,
    use_cuda_graph: bool,
    **sampling,
):
    steps = _Steps(
        llm,
        token_map,
        prompts,
        speakers,
        uniform,
        use_cuda_graph=use_cuda_graph,
        **sampling,
    )
    low, high = token_map.audio_id_base, token_map.audio_id_end
    rows = list(range(len(prompts)))
    running = set(rows)
    generated: list[list[int] | None] = [None] * len(prompts)
    while running:
        for _ in range(CHECK):
            steps.step()
        ended = steps.ended.tolist()
        for at, row in enumerate(rows):
            if row in running and (ended[at] or steps.clock >= budgets[row]):
                running.remove(row)
                made = steps.tokens[at, : min(steps.clock, budgets[row])].tolist()
                end = next(
                    (step for step, token in enumerate(made) if token in steps.ends),
                    None,
                )
                if end is not None:
                    generated[row] = [token - low for token in made[:end] if low <= token < high]
        if running and len(rows) - len(running) >= DROP:
            steps.keep([row in running for row in rows])
            rows = [row for row in rows if row in running]
    return generated
