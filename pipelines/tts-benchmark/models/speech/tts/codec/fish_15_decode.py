from ..autoregressive import prefill

# Positions by which the attention cache grows.
WINDOW = 256
# Frames between two looks at which takes have ended.
CHECK = 8
# Frames whose codes the repetition penalty makes less likely.
REPEAT_WINDOW = 16
# Tokens `generate_long` keeps of a prompt and its answer.
CONTEXT = 2048


def _recent(said, opening: int):
    """Keep the first exchange and as many whole recent exchanges as fit before the new text."""
    if len(said) <= 3:
        return said
    start = len(said) - 1
    remaining = CONTEXT - 1024 - opening - sum(part.shape[1] for part in (*said[:2], said[-1]))
    while start > 2:
        width = said[start - 2].shape[1] + said[start - 1].shape[1]
        if width > remaining:
            break
        remaining -= width
        start -= 2
    return said[:2] + said[start:]


def _decode_batch(codec, spoken_rows: list[list]):
    import torch

    merged = []
    for chunks in spoken_rows:
        if not chunks:
            raise RuntimeError("Fish Speech 1.5 returned no audio")
        merged.append(torch.cat(chunks, dim=1))
    lengths = [int(c.shape[1]) for c in merged]
    max_len = max(lengths)
    num_codebooks = int(merged[0].shape[0])
    padded = torch.zeros(len(merged), num_codebooks, max_len, dtype=merged[0].dtype, device=codec.device)
    for i, codes in enumerate(merged):
        padded[i, :, : lengths[i]] = codes.to(codec.device)
    feature_lengths = torch.tensor(lengths, dtype=torch.long, device=codec.device)
    waveforms, audio_lengths = codec.decode(indices=padded, feature_lengths=feature_lengths)
    results = []
    for i, a_len in enumerate(audio_lengths.tolist()):
        wav = waveforms[i]
        if wav.ndim == 2:
            wav = wav[0]
        results.append(wav[: int(a_len)].float().cpu().numpy())
    return results


def _frames(
    model,
    prompts,
    generators,
    max_new_tokens: int,
    top_p: float,
    repetition_penalty: float,
    temperature: float,
    use_cuda_graph: bool = False,
):
    """`generate` for a batch of prompts with per-row generators."""
    import torch
    from fish_speech.tokenizer import IM_END_TOKEN

    config = model.config
    for prompt in prompts:
        if prompt.shape[1] >= config.max_seq_len:
            raise ValueError(
                f"Prompt length {prompt.shape[1]} must be smaller than max_seq_len {config.max_seq_len}"
            )
    end = model.tokenizer.get_token_id(IM_END_TOKEN)
    steps = Steps(
        model,
        prompts,
        temperature,
        top_p,
        repetition_penalty,
        use_cuda_graph=use_cuda_graph,
    )
    try:
        device, count = steps.hidden.device, len(prompts)
        limits = [min(max_new_tokens, config.max_seq_len - prompt.shape[1]) for prompt in prompts]
        frames = torch.zeros(
            count,
            max(limits),
            config.num_codebooks + 1,
            dtype=torch.long,
            device=device,
        )
        limits_t = torch.tensor(limits, device=device)
        lengths = torch.zeros(count, dtype=torch.long, device=device)
        rows = torch.arange(count, device=device)
        draws = config.vocab_size + (config.num_codebooks - 1) * config.codebook_size
        noise = None
        for step in range(frames.shape[1]):
            if step and (step % CHECK == 0 or steps.full):
                keep = (lengths[rows] == 0) & (limits_t[rows] > step)
                running = int(keep.sum())
                if not running:
                    break
                if running <= len(rows) // 2 or (steps.full and running < len(rows)):
                    rows = rows[keep]
                    generators = [
                        generator for generator, kept in zip(generators, keep.tolist(), strict=True) if kept
                    ]
                    steps.keep(keep)
                    noise = noise[:, keep]
            if step % CHECK == 0:
                noise = torch.stack(
                    [
                        torch.empty(CHECK, draws, dtype=torch.float32, device=device)
                        .exponential_(generator=generator)
                        .clamp_min(1e-12)
                        for generator in generators
                    ],
                    dim=1,
                )
            frame = steps.step(noise[step % CHECK])
            frames[rows, step] = frame
            if step:
                ended = (frame[:, 0] == end) & (lengths[rows] == 0) & (step < limits_t[rows])
                lengths[rows] = torch.where(ended, step + 1, lengths[rows])
        return [
            None if length == 0 else row[:length].T
            for row, length in zip(frames, lengths.tolist(), strict=True)
        ]
    finally:
        steps.reset()


def _width(position: int) -> int:
    return (position // WINDOW + 1) * WINDOW


class Steps:
    """The model's step for one more frame with dynamic KV-cache growth and optional CUDA graph."""

    def __init__(
        self,
        model,
        prompts,
        temperature: float,
        top_p: float,
        repetition_penalty: float,
        use_cuda_graph: bool = False,
    ) -> None:
        import torch

        self.model, self.config = model, model.config
        self.temperature, self.top_p = float(temperature), float(top_p)
        self.use_cuda_graph = use_cuda_graph
        device = model.norm.weight.device
        sizes = [prompt.shape[1] for prompt in prompts]
        self.at = max(sizes)
        self.position = torch.tensor([self.at], device=device)
        self.starts = torch.tensor([self.at - size for size in sizes], device=device)
        self.places = torch.tensor(sizes, device=device)
        self.keys, self.values = (
            [
                model.norm.weight.new_zeros(
                    len(prompts),
                    block.attention.n_local_heads,
                    _width(self.at),
                    block.attention.head_dim,
                )
                for block in model.layers
            ]
            for _ in range(2)
        )
        hidden = prefill(
            model,
            prompts,
            self._embedded,
            self._projected,
            self.keys,
            self.values,
            self.at,
        )
        self.logits, self.hidden = self._read(hidden)
        self.recent = torch.zeros(
            len(prompts),
            self.config.num_codebooks + 1,
            REPEAT_WINDOW,
            dtype=torch.long,
            device=device,
        )
        self.penalty = torch.ones((), device=device)
        self.later: float | None = repetition_penalty
        self.graph = self.frame = None

    def reset(self) -> None:
        self.keys.clear()
        self.values.clear()
        self.graph = self.frame = None

    def _fit(self, keep=None) -> None:
        width = _width(self.at)
        self.graph = self.frame = None
        for memories in (self.keys, self.values):
            for layer in range(len(memories)):
                memories[layer] = _widened(memories[layer] if keep is None else memories[layer][keep], width)

    @property
    def full(self) -> bool:
        return self.at == self.keys[0].shape[2]

    def keep(self, rows) -> None:
        self.starts, self.places = self.starts[rows], self.places[rows]
        self.logits, self.hidden, self.recent = (
            self.logits[rows],
            self.hidden[rows],
            self.recent[rows],
        )
        self._fit(rows)

    def step(self, noise):
        import torch

        if self.full:
            self._fit()
        if not self.use_cuda_graph or noise.device.type != "cuda":
            self.noise = noise
            frame = self._frame()
        else:
            if self.graph is None:
                self.noise = noise.clone()
                before = self.logits.clone(), self.hidden.clone(), self.recent.clone()
                self._frame()
                for state, kept in zip((self.logits, self.hidden, self.recent), before, strict=True):
                    state.copy_(kept)
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self.frame = self._frame()
            else:
                self.noise.copy_(noise)
            self.graph.replay()
            frame = self.frame
        if self.later is not None:
            self.recent.zero_()
            self.penalty.fill_(self.later)
            self.later = None
        self.position += 1
        self.places += 1
        self.at += 1
        return frame

    def _frame(self):
        import torch

        model, config = self.model, self.config
        token = self._drawn(self.logits, self.recent[:, 0], self.noise[:, : config.vocab_size])
        codes = [(token - model.tokenizer.semantic_begin_id).clamp(0, config.codebook_size - 1)]
        seen = [([], []) for _ in model.fast_layers]
        x = self.hidden
        for book in range(config.num_codebooks):
            turn = model.fast_freqs_cis[book : book + 1]
            for block, (keys, values) in zip(model.fast_layers, seen, strict=True):
                attention = block.attention
                query, key, value = self._projected(attention, block.attention_norm(x[:, None]), turn)
                keys.append(key)
                values.append(value)
                attended = _attended(query, torch.cat(keys, dim=2), torch.cat(values, dim=2))
                x = x + attention.wo(attended)
                x = x + block.feed_forward(block.ffn_norm(x))
            if book:
                first = config.vocab_size + (book - 1) * config.codebook_size
                logits = model.fast_output(model.fast_norm(x))
                noise = self.noise[:, first : first + config.codebook_size]
                codes.append(self._drawn(logits, self.recent[:, book + 1], noise))
            x = model.fast_embeddings(codes[-1])
        frame = torch.stack([token, *codes], dim=1)
        self.recent.copy_(torch.cat([self.recent[:, :, 1:], frame[:, :, None]], dim=2))
        x = self._embedded(frame)
        positions = torch.arange(self.keys[0].shape[2], device=x.device)
        mask = torch.where(
            (positions >= self.starts[:, None]) & (positions <= self.position),
            0.0,
            -torch.inf,
        )
        # A long prefix may run out of logical context before the next compaction check.
        logical = self.places.clamp_max(config.max_seq_len - 1)
        turn = model.freqs_cis.index_select(0, logical)[:, None]
        for block, keys, values in zip(model.layers, self.keys, self.values, strict=True):
            attention = block.attention
            query, key, value = self._projected(attention, block.attention_norm(x[:, None]), turn)
            keys.index_copy_(2, self.position, key)
            values.index_copy_(2, self.position, value)
            x = x + attention.wo(_attended(query, keys, values, mask[:, None, None, :]))
            x = x + block.feed_forward(block.ffn_norm(x))
        logits, hidden = self._read(x)
        self.logits.copy_(logits)
        self.hidden.copy_(hidden)
        return frame

    def _drawn(self, logits, recent, noise):
        import torch

        logits = logits.float()
        penalized = logits.gather(1, recent)
        penalized = torch.where(penalized < 0, penalized * self.penalty, penalized / self.penalty)
        logits = logits.scatter(1, recent, penalized)
        if self.temperature <= 1e-5:
            return torch.argmax(logits, dim=-1)
        ordered, order = torch.sort(logits, dim=-1, descending=True)
        left_out = torch.softmax(ordered, dim=-1).cumsum(dim=-1) > self.top_p
        left_out[:, 0] = False
        left_out = left_out.scatter(1, order, left_out)
        likely = torch.softmax(logits.masked_fill(left_out, -torch.inf) / self.temperature, dim=-1)
        return torch.argmax(likely / noise.float().clamp_min(1e-12), dim=-1)

    def _embedded(self, frames):
        import torch

        model, config = self.model, self.config
        books = torch.arange(config.num_codebooks, device=frames.device) * config.codebook_size
        codes = model.codebook_embeddings(frames[:, 1:] + books).sum(dim=1)
        first, last = model.tokenizer.semantic_begin_id, model.tokenizer.semantic_end_id
        code = ((frames[:, 0] >= first) & (frames[:, 0] <= last))[:, None]
        return model.embeddings(frames[:, 0]) + torch.where(code, codes, 0.0)

    def _projected(self, attention, x, turn):
        import torch

        rows, positions, _ = x.shape
        sizes = [heads * attention.head_dim for heads in (attention.n_head, attention.n_local_heads)]
        parts = attention.wqkv(x).split([sizes[0], sizes[1], sizes[1]], dim=-1)
        query, key, value = (part.view(rows, positions, -1, attention.head_dim) for part in parts)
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

    def _read(self, x):
        import torch

        model, config = self.model, self.config
        normed = model.norm(x)
        if config.tie_word_embeddings:
            logits = torch.nn.functional.linear(normed, model.embeddings.weight)
        else:
            logits = model.output(normed)
        return logits, model.fast_project_in(x)


def _widened(memory, width: int):
    wider = memory.new_zeros(*memory.shape[:2], width, memory.shape[3])
    wider[:, :, : memory.shape[2]] = memory
    return wider


def _attended(query, keys, values, mask=None):
    import torch

    rows, heads, _, size = query.shape
    query = query.view(rows, keys.shape[1], -1, size)
    scores = torch.matmul(query, keys.transpose(-1, -2)).float() / size**0.5
    if mask is not None:
        scores = scores + mask
    attended = torch.matmul(torch.softmax(scores, dim=-1).to(values.dtype), values)
    return attended.reshape(rows, heads * size)
