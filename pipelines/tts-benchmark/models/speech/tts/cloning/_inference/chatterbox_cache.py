"""Chatterbox T3 decoding with a dynamic KV cache and optional graph capture."""

# Positions by which the attention cache grows.
WINDOW = 256


def _width(position: int) -> int:
    """The width of an attention cache that holds `position`."""
    return (position // WINDOW + 1) * WINDOW


class Steps:
    """One speech token for every take per step: T3's forward of the take's two rows (with and
    without its text) and sampling, with dynamic KV-cache growth and optional CUDA graph capture."""

    def __init__(
        self,
        t3,
        prompts,
        uniform,
        max_new_tokens: int,
        temperature: float,
        cfg_weight: float,
        repetition_penalty: float,
        min_p: float,
        top_p: float,
        use_cuda_graph: bool = False,
    ) -> None:
        import torch
        from transformers.generation.logits_process import (
            MinPLogitsWarper,
            RepetitionPenaltyLogitsProcessor,
            TopPLogitsWarper,
        )

        core, device = t3.tfmr, uniform.device
        self.t3, self.uniform = t3, uniform
        self.temperature, self.cfg_weight = temperature, cfg_weight
        self.use_cuda_graph = use_cuda_graph
        self.penalty = RepetitionPenaltyLogitsProcessor(penalty=float(repetition_penalty))
        self.least, self.nucleus = (
            MinPLogitsWarper(min_p=min_p),
            TopPLogitsWarper(top_p=top_p),
        )
        sizes = [prompt.shape[1] for prompt in prompts]
        self.base, self.clock = max(sizes) - 1, 0
        self.time = torch.zeros(1, dtype=torch.long, device=device)
        self.starts = torch.tensor([self.base + 1 - size for size in sizes for _ in range(2)], device=device)
        # Per-row logical RoPE positions starting at 0 (independent of neighbor prompt lengths).
        self.places = torch.tensor(
            [size - 1 for size in sizes for _ in range(2)],
            dtype=torch.long,
            device=device,
        )
        self.read = torch.cat([prompt[:, -1] for prompt in prompts])
        self.history = torch.full((len(prompts), 1 + max_new_tokens), t3.hp.start_speech_token, device=device)
        self.tokens = torch.zeros((len(prompts), max_new_tokens), dtype=torch.long, device=device)
        self.ended = torch.zeros(len(prompts), dtype=torch.bool, device=device)
        attention = core.layers[0].self_attn
        heads, head = (
            attention.k_proj.out_features // attention.head_dim,
            attention.head_dim,
        )
        shape = 2 * len(prompts), heads, _width(self.base), head
        self.keys = [self.read.new_zeros(shape) for _ in core.layers]
        self.values = [self.read.new_zeros(shape) for _ in core.layers]
        self._turns()
        made: list = []
        hooks = [
            projection.register_forward_hook(lambda module, inputs, output: made.append(output))
            for layer in core.layers
            for projection in (layer.self_attn.k_proj, layer.self_attn.v_proj)
        ]
        try:
            batched = torch.cat(
                [
                    torch.nn.functional.pad(prompt[:, :-1], (0, 0, self.base + 1 - size, 0))
                    for prompt, size in zip(prompts, sizes, strict=True)
                ]
            )
            pos = torch.arange(self.base, device=device) - self.starts[:, None]
            core(
                inputs_embeds=batched,
                attention_mask=pos.ge(0).long(),
                position_ids=pos.clamp_min(0),
                use_cache=False,
            )
            cos = self.cos[pos.clamp_min(0)][:, None]
            sin = self.sin[pos.clamp_min(0)][:, None]
            for layer in range(len(core.layers)):
                key, value = (
                    memory.view(len(batched), self.base, heads, head).transpose(1, 2)
                    for memory in made[2 * layer : 2 * layer + 2]
                )
                self.keys[layer][:, :, : self.base] = _rotate(key, cos, sin)
                self.values[layer][:, :, : self.base] = value
        finally:
            for hook in hooks:
                hook.remove()

    def reset(self) -> None:
        """Release KV caches and graph references for OOM-safe cleanup."""
        self.keys.clear()
        self.values.clear()
        self.graph = None

    def _turns(self) -> None:
        import torch

        positions = torch.arange(self.keys[0].shape[2], device=self.read.device)
        cos, sin = self.t3.tfmr.rotary_emb(self.read, positions[None])
        self.cos, self.sin = cos[0], sin[0]
        self.graph = None

    def _fit(self, keep=None) -> None:
        width = _width(self.base + self.clock)
        for memories in (self.keys, self.values):
            for layer, memory in enumerate(memories):
                if keep is not None:
                    memory = memory[keep]
                wider = memory.new_zeros(*memory.shape[:2], width, memory.shape[3])
                wider[:, :, : memory.shape[2]] = memory
                memories[layer] = wider
        self._turns()

    @property
    def full(self) -> bool:
        return self.base + self.clock == self.keys[0].shape[2]

    def keep(self, takes) -> None:
        import torch

        takes_t = torch.tensor(takes, device=self.read.device)
        rows = takes_t.repeat_interleave(2)
        self.starts, self.places, self.read = (
            self.starts[rows],
            self.places[rows],
            self.read[rows],
        )
        self.history, self.tokens = self.history[takes_t], self.tokens[takes_t]
        self.ended, self.uniform = self.ended[takes_t], self.uniform[takes_t]
        self._fit(rows)

    def step(self) -> None:
        import torch

        if self.full:
            self._fit()
        if not self.use_cuda_graph or self.read.device.type != "cuda":
            embedding = self._step()
        else:
            if self.graph is None:
                # Snapshot mutable buffers so warmup + capture never corrupt step state.
                saved_history = self.history.clone()
                saved_tokens = self.tokens.clone()
                saved_ended = self.ended.clone()
                self._step()
                self.history.copy_(saved_history)
                self.tokens.copy_(saved_tokens)
                self.ended.copy_(saved_ended)
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self.embedding = self._step()
                self.history.copy_(saved_history)
                self.tokens.copy_(saved_tokens)
                self.ended.copy_(saved_ended)
            self.graph.replay()
            embedding = self.embedding
        self.read.copy_(embedding)
        self.time += 1
        self.places += 1
        self.clock += 1

    def _step(self):
        import torch

        t3, core = self.t3, self.t3.tfmr
        position = self.time + self.base
        x = self.read[:, None]
        rows, width = len(x), self.keys[0].shape[2]
        positions = torch.arange(width, device=x.device)
        mask = torch.where(
            (positions >= self.starts[:, None]) & (positions <= position),
            0.0,
            -torch.inf,
        )
        mask = mask[:, None, :, None]
        cos = self.cos.index_select(0, self.places)[:, None]
        sin = self.sin.index_select(0, self.places)[:, None]
        for layer, keys, values in zip(core.layers, self.keys, self.values, strict=True):
            attention = layer.self_attn
            key_heads, size = keys.shape[1], keys.shape[3]
            hidden = layer.input_layernorm(x)
            heads = torch.cat([attention.q_proj(hidden), attention.k_proj(hidden)], dim=-1)
            heads = _rotate(heads.view(rows, -1, size), cos, sin)
            keys.index_copy_(2, position, heads[:, -key_heads:, None])
            values.index_copy_(2, position, attention.v_proj(hidden).view(rows, key_heads, 1, size))
            query = heads[:, :-key_heads].reshape(rows, key_heads, -1, size)
            scores = torch.matmul(keys, query.transpose(-1, -2)).float() / size**0.5 + mask
            weights = torch.softmax(scores, dim=-2).to(values.dtype)
            attended = torch.matmul(weights.transpose(-1, -2), values)
            x = x + attention.o_proj(attended.reshape(rows, 1, -1))
            x = x + layer.mlp(layer.post_attention_layernorm(x))
        logits = t3.speech_head(core.norm(x))[:, 0].float()
        logits = logits[0::2] + self.cfg_weight * (logits[0::2] - logits[1::2])
        logits = self.penalty(self.history, logits)
        if self.temperature != 1.0:
            logits = logits / self.temperature
        logits = self.nucleus(None, self.least(None, logits))
        cumulative = torch.softmax(logits, dim=-1).double().cumsum(-1)
        draw = self.uniform.index_select(1, self.time)
        token = torch.searchsorted(cumulative, draw * cumulative[:, -1:], right=True)
        token = token.clamp(max=logits.shape[-1] - 1)
        self.tokens.index_copy_(1, self.time, token)
        self.history.index_copy_(1, self.time + 1, token)
        self.ended |= token[:, 0] == t3.hp.stop_speech_token
        embedding = t3.speech_emb(token) + t3.speech_pos_emb.get_fixed_embedding(self.time + 1)
        return embedding[:, 0].repeat_interleave(2, dim=0)


def _rotate(x, cos, sin):
    import torch

    half = x.shape[-1] // 2
    return x * cos + torch.cat([-x[..., half:], x[..., :half]], dim=-1) * sin
