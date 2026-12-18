from __future__ import annotations

# Positions by which the attention cache grows.
WINDOW = 1024
# Steps between two looks at which rows have ended.
CHECK = 16
# Ended rows that are worth recording the step again without them (0.25 s).
DROP = 8
# Tokens the repetition penalty looks back at (the package's `penalty_last_n`).
RECENT = 64


def _rotate(x, cos, sin):
    """`x`, [..., head size], with the rotary embedding of its position."""
    import torch

    half = x.shape[-1] // 2
    return x * cos + torch.cat([-x[..., half:], x[..., :half]], dim=-1) * sin


def _generate(llm, prompts, uniform, max_length, **sampling):
    """The tokens that follow each prompt, up to its end token, or None for a prompt that
    reaches `max_length` tokens without one. Row r draws step s from `uniform[r, s]`."""
    steps = Steps(llm, prompts, uniform, **sampling)
    try:
        end = llm.generation_config.eos_token_id
        budgets = [max_length - len(prompt) for prompt in prompts]
        rows = list(range(len(prompts)))
        running = set(rows)
        generated = [None] * len(prompts)
        while running:
            for _ in range(CHECK):
                steps.step()
            ended = steps.ended.tolist()
            for at, row in enumerate(rows):
                if row in running and (ended[at] or steps.clock >= budgets[row]):
                    running.remove(row)
                    made = steps.tokens[at, : min(steps.clock, max(budgets[row], 0))].tolist()
                    generated[row] = made[: made.index(end)] if end in made else None
            if running and len(rows) - len(running) >= DROP:
                steps.keep([row in running for row in rows])
                rows = [row for row in rows if row in running]
        return generated
    finally:
        steps.reset()


class Steps:
    """One token for every row per step: batched prefill + CUDA-graph Llama decode."""

    def __init__(
        self,
        llm,
        prompts,
        uniform,
        temperature: float,
        repetition_penalty: float,
        top_k: int,
        top_p: float,
        min_p: float,
        use_cuda_graph: bool = True,
    ):
        import torch

        core, config, device = llm.model, llm.config, llm.device
        self.llm, self.uniform = llm, uniform
        self.temperature, self.penalty = temperature, repetition_penalty
        self.top_k, self.top_p, self.min_p = min(top_k, config.vocab_size), top_p, min_p
        self.use_cuda_graph = use_cuda_graph
        sizes = [len(prompt) for prompt in prompts]
        self.base, self.clock = max(sizes) - 1, 0
        self.time = torch.zeros(1, dtype=torch.long, device=device)
        self.starts = torch.tensor([self.base + 1 - size for size in sizes], device=device)
        self.ids = torch.tensor([prompt[-1] for prompt in prompts], device=device)
        self.recent = torch.tensor(
            [(prompt[:1] * RECENT + prompt)[-RECENT:] for prompt in prompts],
            device=device,
        )
        self.tokens = torch.zeros((len(prompts), uniform.shape[1] + CHECK), dtype=torch.long, device=device)
        self.ended = torch.zeros(len(prompts), dtype=torch.bool, device=device)
        self.end = llm.generation_config.eos_token_id
        shape = len(prompts), config.num_key_value_heads, self.base, config.head_dim
        self.keys = [torch.zeros(shape, dtype=llm.dtype, device=device) for _ in core.layers]
        self.values = [torch.zeros(shape, dtype=llm.dtype, device=device) for _ in core.layers]
        self.graph = None
        self.token = None
        self._fit()

        if self.base > 0:
            batch_size = len(prompts)
            prefill_ids = torch.zeros((batch_size, self.base), dtype=torch.long, device=device)
            prefill_mask = torch.zeros((batch_size, self.base), dtype=torch.long, device=device)
            for row, (prompt, start) in enumerate(zip(prompts, self.starts.tolist(), strict=True)):
                if len(prompt) > 1:
                    prefill_ids[row, start : self.base] = torch.tensor(
                        prompt[:-1], dtype=torch.long, device=device
                    )
                    prefill_mask[row, start : self.base] = 1
            prefill_pos = torch.arange(self.base, device=device)[None].expand(batch_size, -1)

            made = []
            hooks = [
                projection.register_forward_hook(lambda module, inputs, output: made.append(output))
                for layer in core.layers
                for projection in (layer.self_attn.k_proj, layer.self_attn.v_proj)
            ]
            try:
                core(
                    input_ids=prefill_ids,
                    attention_mask=prefill_mask,
                    position_ids=prefill_pos,
                    use_cache=False,
                )
                cos_b = self.cos[: self.base][None, None]
                sin_b = self.sin[: self.base][None, None]
                valid = prefill_mask.bool()[:, None, :, None]
                for layer in range(len(core.layers)):
                    k_proj, v_proj = made[2 * layer : 2 * layer + 2]
                    key = k_proj.view(batch_size, self.base, shape[1], shape[3]).transpose(1, 2)
                    val = v_proj.view(batch_size, self.base, shape[1], shape[3]).transpose(1, 2)
                    self.keys[layer][:, :, : self.base] = _rotate(key, cos_b, sin_b).masked_fill(~valid, 0)
                    self.values[layer][:, :, : self.base] = val.masked_fill(~valid, 0)
            finally:
                for hook in hooks:
                    hook.remove()

    def reset(self) -> None:
        """Release KV caches and CUDA graph handles on exit or OOM."""
        self.graph = None
        self.token = None
        self.keys = []
        self.values = []

    def _fit(self, keep=None):
        """The cache of the rows kept, wide enough for the next step."""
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

    def keep(self, rows):
        """Drops the rows that `rows` marks False."""
        import torch

        rows = torch.tensor(rows, device=self.llm.device)
        self.starts, self.ids, self.recent = (
            self.starts[rows],
            self.ids[rows],
            self.recent[rows],
        )
        self.tokens, self.ended, self.uniform = (
            self.tokens[rows],
            self.ended[rows],
            self.uniform[rows],
        )
        self._fit(rows)

    def step(self):
        """Samples every row's next token into `tokens[:, clock]`."""
        import torch

        if self.base + self.clock == self.keys[0].shape[2]:
            self._fit()
        if not self.use_cuda_graph or self.ids.device.type != "cuda":
            token = self._step()
        else:
            if self.graph is None:
                self._step()
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self.token = self._step()
            self.graph.replay()
            token = self.token
        self.ids.copy_(token)
        self.time += 1
        self.clock += 1

    def _step(self):
        import torch

        llm, core = self.llm, self.llm.model
        position = self.time + self.base
        x = core.embed_tokens(self.ids)[:, None]
        self.recent.index_copy_(1, (self.time - 1) % RECENT, self.ids[:, None])
        rows, width = len(x), self.keys[0].shape[2]
        positions = torch.arange(width, device=x.device)
        mask = torch.where(
            (positions >= self.starts[:, None]) & (positions <= position),
            0.0,
            -torch.inf,
        )
        mask = mask[:, None, :, None]
        cos, sin = (
            self.cos.index_select(0, position),
            self.sin.index_select(0, position),
        )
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
        logits = llm.lm_head(core.norm(x))[:, 0].float()
        seen = logits.gather(1, self.recent)
        logits.scatter_(
            1,
            self.recent,
            torch.where(seen <= 0, seen * self.penalty, seen / self.penalty),
        )
        if self.temperature > 0:
            top, ids = (logits / self.temperature).topk(self.top_k)
            tail = top.softmax(-1).flip(-1).cumsum(-1).flip(-1)
            top[:, 1:] = top[:, 1:].masked_fill(tail[:, 1:] <= 1 - self.top_p, -torch.inf)
            likely = top.softmax(-1)
            top[:, 1:] = top[:, 1:].masked_fill(likely[:, 1:] < self.min_p * likely[:, :1], -torch.inf)
            cumulative = top.softmax(-1).double().cumsum(-1)
            draw = self.uniform.index_select(1, self.time.clamp(max=self.uniform.shape[1] - 1))
            target = draw * cumulative[:, -1:].clamp(min=1e-12)
            last = (top > -torch.inf).sum(-1, keepdim=True) - 1
            token = ids.gather(1, torch.searchsorted(cumulative, target, right=True).minimum(last))
        else:
            token = logits.argmax(-1, keepdim=True)
        self.tokens.index_copy_(1, self.time, token)
        self.ended |= token[:, 0] == self.end
        return token[:, 0]
