from __future__ import annotations

WINDOW = 512
CHECK = 8


def _codes(
    model,
    prefixes,
    pad_sizes: list[int],
    seeds: list[int],
    max_new_tokens: int,
    cfg_scale: float,
    sampling_params: dict[str, float | int],
    use_cuda_graph: bool = True,
):
    """Batched `Zonos.generate`: each take attends only to its own conditioning, draws from
    its own per-row `float32` generator, and leaves the batch once half the batch has ended."""
    import torch
    from zonos import sampling
    from zonos.codebook_pattern import apply_delay_pattern, revert_delay_pattern

    device = model.device
    generators = [torch.Generator(device).manual_seed(row_seed) for row_seed in seeds]

    def draw(probabilities, num_samples):
        probs_f32 = probabilities.float()
        noise = torch.stack(
            [
                torch.empty(probs_f32.shape[1:], dtype=torch.float32, device=probs_f32.device)
                .exponential_(generator=generator)
                .clamp_min(1e-30)
                for generator in generators
            ]
        )
        return torch.argmax(probs_f32 / noise, dim=-1, keepdim=True)

    def sample(logits, generated_tokens=None):
        opts = sampling_params
        if generated_tokens is not None and opts["repetition_penalty"] != 1.0:
            logits = sampling.modify_logit_for_repetition_penalty(
                logits,
                generated_tokens,
                opts["repetition_penalty"],
                opts["repetition_penalty_window"],
            )
        probs = torch.softmax(logits, dim=-1)
        if opts["linear"] > 0:
            probs = sampling.apply_unified(probs, opts["linear"], opts["conf"], opts["quad"])
        if opts["top_p"] > 0:
            probs = sampling.apply_top_p(probs, opts["top_p"])
        if opts["top_k"] > 0:
            probs = sampling.apply_top_k(probs, opts["top_k"])
        if opts["min_p"] > 0:
            probs = sampling.apply_min_p(probs, opts["min_p"])
        return draw(probs, 1)

    steps = None
    try:
        with torch.inference_mode():
            with torch.device(device):
                codes = torch.full((len(seeds), 9, max_new_tokens), -1)
                books = torch.arange(9)[None, :, None]
            delayed = apply_delay_pattern(codes, model.masked_token_id)
            first = model.embed_codes(delayed[:, :, :1]).repeat(2, 1, 1)
            steps = _Steps(model, pad_sizes, cfg_scale, use_cuda_graph)
            logits = steps.prefill(torch.cat([prefixes, first], dim=1))
            tokens = sample(logits)
            delayed[..., 1:2] = torch.where(delayed[..., 1:2] == -1, tokens, delayed[..., 1:2])
            bias = torch.zeros_like(logits[:1])
            bias[:, 1:, model.eos_token_id] = -torch.inf
            remaining = torch.full((len(seeds),), delayed.shape[2] - 2, device=device)
            stopping = torch.zeros(len(seeds), dtype=torch.bool, device=device)
            lengths = torch.zeros(len(seeds), dtype=torch.long, device=device)
            rows = torch.arange(len(seeds), device=device)
            offset = 1
            while offset < delayed.shape[2] - 1:
                offset += 1
                logits = steps.step(delayed[rows, :, offset - 1 : offset])
                tokens = sample(logits + bias, delayed[rows, :, :offset])
                ended = tokens[:, 0, 0] == model.eos_token_id
                remaining = torch.where(ended, remaining.clamp(max=9), remaining)
                stopping |= ended
                closing = (9 - remaining).clamp(max=8)[:, None, None]
                closed = stopping[:, None, None]
                tokens = torch.where(closed & (books < closing), model.masked_token_id, tokens)
                tokens = torch.where(closed & (books == closing), model.eos_token_id, tokens)
                frame = delayed[rows, :, offset : offset + 1]
                delayed[rows, :, offset : offset + 1] = torch.where(frame == -1, tokens, frame)
                remaining -= 1
                done_len = torch.where(stopping, offset - 9, max_new_tokens)
                lengths[rows] = torch.where(remaining == 0, done_len, lengths[rows])
                if offset % CHECK == 0 or offset == delayed.shape[2] - 1:
                    keep = remaining > 0
                    running = int(keep.sum())
                    if not running:
                        break
                    if running <= len(rows) // 2:
                        rows, remaining, stopping = (
                            rows[keep],
                            remaining[keep],
                            stopping[keep],
                        )
                        generators = [
                            generator
                            for generator, kept in zip(generators, keep.tolist(), strict=True)
                            if kept
                        ]
                        steps.keep(keep)
            codes = revert_delay_pattern(delayed)
            codes.masked_fill_(codes >= 1024, 0)
            return [
                None if length >= max_new_tokens else row[:, :length]
                for row, length in zip(codes, lengths.tolist(), strict=True)
            ]
    finally:
        if steps is not None:
            steps.reset()


class _Steps:
    """`Zonos._decode_one_token` with window-grown KV cache and optional CUDA graph replay."""

    def __init__(self, model, pad_sizes, cfg_scale, use_cuda_graph) -> None:
        import torch

        self.model = model
        self.cfg_scale = cfg_scale
        self.use_cuda_graph = use_cuda_graph
        self.starts = torch.tensor(pad_sizes, device=model.device).repeat(2)
        self.keys = []
        self.values = []
        self.graph = self.ids = self.logits = None

    def prefill(self, x):
        """One masked prefill across variable length prefixes and both CFG branches."""
        import torch
        from zonos.backbone._torch import apply_rotary_emb, precompute_freqs_cis

        net = self.model.backbone
        rows, self.at, _ = x.shape
        self.position = torch.tensor([self.at], device=x.device)
        positions = torch.arange(self.at, device=x.device)
        valid = positions[None] >= self.starts[:, None]
        causal = positions[:, None] >= positions[None, :]
        mask = valid[:, None, None, :] & causal[None, None]
        net.freqs_cis = precompute_freqs_cis(16384, net.layers[0].mixer.head_dim).to(x.device)
        rotation = net.freqs_cis[: self.at]
        for layer in net.layers:
            mixer = layer.mixer
            heads, key_heads, size = mixer.num_heads, mixer.num_heads_kv, mixer.head_dim
            q, k, v = mixer.in_proj(layer.norm(x)).split(
                [heads * size, key_heads * size, key_heads * size], dim=-1
            )
            q = apply_rotary_emb(q.reshape(rows, self.at, heads, size), rotation).transpose(1, 2)
            k = apply_rotary_emb(k.reshape(rows, self.at, key_heads, size), rotation).transpose(1, 2)
            v = v.reshape(rows, self.at, key_heads, size).transpose(1, 2)
            self.keys.append(k)
            self.values.append(v)
            attn = torch.nn.functional.scaled_dot_product_attention(q, k, v, attn_mask=mask, enable_gqa=True)
            x = x + mixer.out_proj(attn.transpose(1, 2).reshape(rows, self.at, heads * size))
            x = x + layer.mlp(layer.norm2(x))
        self._fit()
        return self._combine(x[:, -1:])

    def _combine(self, x):
        logits = self.model.apply_heads(self.model.backbone.norm_f(x)).squeeze(2).float()
        conditioned, unconditioned = logits.chunk(2)
        logits = unconditioned + (conditioned - unconditioned) * self.cfg_scale
        logits[..., 1025:] = float("-inf")
        return logits

    def reset(self) -> None:
        """Release KV buffers and captured CUDA graph (OOM-safe cleanup)."""
        self.keys.clear()
        self.values.clear()
        self.graph = None
        self.ids = None
        self.logits = None

    def _fit(self, keep=None) -> None:
        width = (self.at // WINDOW + 1) * WINDOW
        for memories in (self.keys, self.values):
            for layer, memory in enumerate(memories):
                if keep is not None:
                    memory = memory[keep]
                wider = memory.new_zeros(*memory.shape[:2], width, memory.shape[3])
                wider[:, :, : memory.shape[2]] = memory
                memories[layer] = wider
        self.graph = None

    def keep(self, rows) -> None:
        self.starts = self.starts[rows.repeat(2)]
        self._fit(rows.repeat(2))

    def step(self, ids):
        import torch

        if self.at == self.keys[0].shape[2]:
            self._fit()
        if not self.use_cuda_graph or ids.device.type != "cuda":
            self.ids = ids
            logits = self._logits()
        else:
            if self.graph is None:
                self.ids = ids.clone()
                self._logits()
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self.logits = self._logits()
            else:
                self.ids.copy_(ids)
            self.graph.replay()
            logits = self.logits
        self.position += 1
        self.at += 1
        return logits

    def _logits(self):
        import torch
        from zonos.backbone._torch import apply_rotary_emb

        model, backbone = self.model, self.model.backbone
        x = model.embed_codes(self.ids).repeat(2, 1, 1)
        rows, width = len(x), self.keys[0].shape[2]
        rotation = backbone.freqs_cis.index_select(0, self.position)
        positions = torch.arange(width, device=x.device)
        mask = torch.where(
            (positions >= self.starts[:, None]) & (positions <= self.position),
            0.0,
            -torch.inf,
        )
        mask = mask[:, None, :, None]
        for layer, keys, values in zip(backbone.layers, self.keys, self.values, strict=True):
            mixer = layer.mixer
            heads, key_heads, size = mixer.num_heads, mixer.num_heads_kv, mixer.head_dim
            query, key, value = mixer.in_proj(layer.norm(x)).split(
                [heads * size, key_heads * size, key_heads * size], dim=-1
            )
            query = apply_rotary_emb(query.view(rows, 1, heads, size), rotation)
            query = query.view(rows, key_heads, heads // key_heads, size)
            key = apply_rotary_emb(key.view(rows, 1, key_heads, size), rotation)
            keys.index_copy_(2, self.position, key.view(rows, key_heads, 1, size))
            values.index_copy_(2, self.position, value.reshape(rows, key_heads, 1, size))
            scores = torch.matmul(keys, query.transpose(-1, -2)).float() / size**0.5 + mask
            weights = torch.softmax(scores, dim=-2).to(values.dtype)
            attended = torch.matmul(weights.transpose(-1, -2), values)
            x = x + mixer.out_proj(attended.reshape(rows, 1, heads * size))
            x = x + layer.mlp(layer.norm2(x))
        return self._combine(x)
