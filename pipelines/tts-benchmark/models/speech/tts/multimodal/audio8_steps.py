"""Dual autoregressive Audio8 decoding with per-row sampling and cached attention."""

from ..autoregressive import prefill

# Frames between two looks at which takes have ended.
CHECK = 8


class Steps:
    """The model's step for one more frame of `rows` takes: the frame's codes drawn from the
    slow transformer's state, by the rule of `generate`, and the state after the frame."""

    def __init__(
        self,
        model,
        rows: int,
        cache_width: int,
        max_new_tokens: int,
        temperature: float,
        top_p: float,
        top_k: int,
        use_cuda_graph: bool = False,
    ) -> None:
        import torch

        self.model, config = model, model.config
        self.rows = rows
        self.temperature, self.top_p, self.top_k = max(temperature, 1e-5), top_p, top_k
        self.use_cuda_graph = use_cuda_graph
        device, weight = model.device, model.norm.weight
        self.keys, self.values = (
            [
                weight.new_zeros(
                    rows,
                    block.attention.n_local_heads,
                    cache_width,
                    block.attention.head_dim,
                )
                for block in model.layers
            ]
            for _ in range(2)
        )
        # Only codes and the end of the answer may be drawn: the logits are of these tokens.
        self.tokens = torch.arange(config.semantic_begin_id, config.semantic_end_id + 2, device=device)
        self.tokens[-1] = config.eos_token_id
        self.head = model.embeddings.weight[self.tokens]
        self.position = torch.zeros(1, dtype=torch.long, device=device)
        self.starts = torch.zeros(rows, dtype=torch.long, device=device)
        self.places = torch.zeros(rows, dtype=torch.long, device=device)
        self.logits = weight.new_zeros(rows, len(self.tokens))
        self.hidden = weight.new_zeros(rows, config.dim)
        self.recent = torch.zeros(rows, config.ras_window_size, dtype=torch.long, device=device)
        self.frame = torch.zeros(1, dtype=torch.long, device=device)
        self.noise = torch.zeros(rows, max_new_tokens, config.num_codebooks + 1, top_k, device=device)
        self.codes = torch.zeros(rows, max_new_tokens, config.num_codebooks, dtype=torch.long, device=device)
        self.lengths = torch.zeros(rows, dtype=torch.long, device=device)
        self.ended = torch.zeros(rows, dtype=torch.bool, device=device)
        self.graph = None

    def generate(self, prompts, seeds):
        """`generate` for `len(prompts)` prompts: per prompt its codes, [codebooks, frames], or
        None when it made `max_new_tokens` frames without ending."""
        import torch

        with torch.inference_mode():
            self._start(prompts, seeds)
            remaining = self.keys[0].shape[2] - int(self.position)
            if (
                self.use_cuda_graph
                and self.graph is None
                and self.position.device.type == "cuda"
                and min(remaining, self.codes.shape[1]) >= 2
            ):
                self._frame()
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self._frame()
                self._start(prompts, seeds)
            step = self._frame if self.graph is None else self.graph.replay
            for frame in range(min(self.codes.shape[1], remaining)):
                if frame % CHECK == 0 and frame and bool(self.ended.all()):
                    break
                step()
            ended, lengths = self.ended.tolist(), self.lengths.tolist()
            return [
                self.codes[row, : lengths[row]].T.clone()
                if ended[row] and lengths[row] + prompts[row].shape[1] < self.model.config.max_seq_len
                else None
                for row in range(len(prompts))
            ]

    def _start(self, prompts, seeds):
        """Prefill the batch with logical positions independent of padded width."""
        import torch

        model, device = self.model, self.position.device
        sizes = [prompt.shape[1] for prompt in prompts]
        idle = self.rows - len(prompts)
        at = max(self.keys[0].shape[2] - self.codes.shape[1], *sizes)
        self.position.fill_(at)
        self.starts.copy_(torch.tensor([at - size for size in sizes] + [at] * idle))
        self.places.copy_(torch.tensor(sizes + [0] * idle))
        self.ended.copy_(torch.tensor([False] * len(prompts) + [True] * idle))
        self.logits.zero_()
        self.hidden.zero_()
        self.recent.zero_()
        self.lengths.zero_()
        self.frame.zero_()
        hidden = prefill(model, prompts, self._embedded, _projected, self.keys, self.values, at)
        logits, state = self._read(hidden)
        self.logits.copy_(logits)
        self.hidden.copy_(state)
        for row, seed in enumerate(seeds):
            generator = torch.Generator(device).manual_seed(seed)
            self.noise[row] = torch.rand(self.noise.shape[1:], generator=generator, device=device)

    def _frame(self):
        import torch

        model, config = self.model, self.model.config
        noise = self.noise.index_select(1, self.frame)[:, 0]
        logits = self.logits.float()
        likely, picks = torch.topk(logits, self.top_k)
        mass = torch.softmax(logits, dim=-1).gather(-1, picks).cumsum(-1)
        token = _drawn(likely, picks, mass, noise[:, 0], self.temperature, self.top_p)
        freer = _drawn(
            likely,
            picks,
            mass,
            noise[:, 1],
            max(config.ras_temperature, 1e-5),
            config.ras_top_p,
        )
        token, freer = self.tokens[token], self.tokens[freer]
        code = token != config.eos_token_id
        token = torch.where((self.recent == token[:, None]).any(dim=-1) & code, freer, token)
        code = token != config.eos_token_id
        recent = torch.cat((self.recent[:, 1:], token[:, None]), dim=1)
        self.recent.copy_(torch.where(self.frame == 0, 0, recent))
        self.lengths += (code & ~self.ended).long()
        self.ended |= ~code
        codes = [(token - config.semantic_begin_id).clamp(0, config.codebook_size - 1)]
        seen = [([], []) for _ in model.fast_layers]
        x = model.fast_project_in(self.hidden)
        for book in range(config.num_codebooks):
            turn = model.fast_freqs_cis[book : book + 1]
            for block, (keys, values) in zip(model.fast_layers, seen, strict=True):
                attention = block.attention
                query, key, value = _projected(attention, block.attention_norm(x[:, None]), turn)
                keys.append(key)
                values.append(value)
                x = x + attention.wo(_attended(query, torch.cat(keys, dim=2), torch.cat(values, dim=2)))
                x = x + block.feed_forward(block.ffn_norm(x))
            if book:
                logits = model.fast_output(model.fast_norm(x)).float()
                likely, picks = torch.topk(logits, self.top_k)
                mass = torch.softmax(logits, dim=-1).gather(-1, picks).cumsum(-1)
                codes.append(
                    _drawn(
                        likely,
                        picks,
                        mass,
                        noise[:, book + 1],
                        self.temperature,
                        self.top_p,
                    )
                )
            x = model.fast_embeddings(codes[-1])
        codes = torch.stack(codes, dim=1)
        self.codes.index_copy_(1, self.frame, codes[:, None])
        x = self._embedded(torch.cat((token[:, None], codes), dim=1))
        positions = torch.arange(self.keys[0].shape[2], device=x.device)
        mask = torch.where(
            (positions >= self.starts[:, None]) & (positions <= self.position),
            0.0,
            -torch.inf,
        )
        # Exhausted rows remain in the static graph until the next stop check.
        logical = self.places.clamp_max(config.max_seq_len - 1)
        turn = model.freqs_cis.index_select(0, logical)[:, None]
        for block, keys, values in zip(model.layers, self.keys, self.values, strict=True):
            attention = block.attention
            query, key, value = _projected(attention, block.attention_norm(x[:, None]), turn)
            keys.index_copy_(2, self.position, key)
            values.index_copy_(2, self.position, value)
            x = x + attention.wo(_attended(query, keys, values, mask[:, None, None, :]))
            x = x + block.feed_forward(block.ffn_norm(x))
        logits, hidden = self._read(x)
        self.logits.copy_(logits)
        self.hidden.copy_(hidden)
        self.position += 1
        self.places += 1
        self.frame += 1

    def _embedded(self, frames):
        import torch

        model, config = self.model, self.model.config
        books = torch.arange(config.num_codebooks, device=frames.device) * config.codebook_size
        codes = model.codebook_embeddings(frames[:, 1:] + books).sum(dim=1)
        code = (frames[:, :1] >= config.semantic_begin_id) & (frames[:, :1] <= config.semantic_end_id)
        return model.embeddings(frames[:, 0]) + torch.where(code, codes, 0.0)

    def _read(self, x):
        import torch

        normed = self.model.norm(x)
        return torch.nn.functional.linear(normed, self.head), (
            normed if self.model.config.norm_fastlayer_input else x
        )


def _projected(attention, x, turn):
    import torch

    rows, positions, _ = x.shape
    sizes = [heads * attention.head_dim for heads in (attention.n_head, attention.n_local_heads)]
    parts = attention.wqkv(x).split([sizes[0], sizes[1], sizes[1]], dim=-1)
    query, key, value = (part.view(rows, positions, -1, attention.head_dim) for part in parts)
    if attention.qk_norm:
        query, key = attention.q_norm(query), attention.k_norm(key)
    turn = turn.view(-1, positions, 1, attention.head_dim // 2, 2)

    def turned(part):
        pairs = part.float().reshape(rows, positions, -1, attention.head_dim // 2, 2)
        out = torch.stack(
            [
                pairs[..., 0] * turn[..., 0] - pairs[..., 1] * turn[..., 1],
                pairs[..., 1] * turn[..., 0] + pairs[..., 0] * turn[..., 1],
            ],
            dim=-1,
        )
        return out.flatten(3).type_as(part)

    return (
        turned(query).transpose(1, 2),
        turned(key).transpose(1, 2),
        value.transpose(1, 2),
    )


def _attended(query, keys, values, mask=None):
    import torch

    rows, heads, _, size = query.shape
    query = query.view(rows, keys.shape[1], -1, size)
    scores = torch.matmul(query, keys.transpose(-1, -2)).float() / size**0.5
    if mask is not None:
        scores = scores + mask
    attended = torch.matmul(torch.softmax(scores, dim=-1).to(values.dtype), values)
    return attended.reshape(rows, heads * size)


def _drawn(values, ids, mass, noise, temperature, top_p):
    import torch

    left_out = mass > top_p
    left_out[:, 0] = False
    likely = torch.softmax(values.masked_fill(left_out, -torch.inf) / temperature, dim=-1)
    safe_noise = noise.clamp(1e-7, 1.0 - 1e-7)
    return ids.gather(-1, torch.argmax(likely / -torch.log(safe_noise), dim=-1, keepdim=True))[:, 0]
