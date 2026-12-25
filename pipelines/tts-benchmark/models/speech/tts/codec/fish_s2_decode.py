from ..autoregressive import prefill

# Positions by which the attention cache grows.
WINDOW = 256
# Frames between two looks at which takes have ended.
CHECK = 8
# Frames in which a code may not come again, and how a code is drawn when it does.
REPEAT_WINDOW, REPEAT_TEMPERATURE, REPEAT_TOP_P = 10, 1.0, 0.9


def _decode_batch(codec, spoken_rows: list[list]):
    import torch

    merged = []
    for chunks in spoken_rows:
        if not chunks:
            raise RuntimeError("Fish Speech S2-Pro returned no audio")
        merged.append(torch.cat(chunks, dim=1))
    lengths = [int(c.shape[1]) for c in merged]
    max_len = max(lengths)
    num_codebooks = int(merged[0].shape[0])
    device = next(codec.parameters()).device
    padded = torch.zeros(len(merged), num_codebooks, max_len, dtype=merged[0].dtype, device=device)
    for i, codes in enumerate(merged):
        padded[i, :, : lengths[i]] = codes.to(device)
    waveforms = codec.from_indices(padded)
    frame_samples = waveforms.shape[-1] // max_len
    results = []
    for i, code_len in enumerate(lengths):
        wav = waveforms[i]
        if wav.ndim == 2:
            wav = wav[0]
        results.append(wav[: code_len * frame_samples].float().cpu().numpy())
    return results


def _width(position: int) -> int:
    return (position // WINDOW + 1) * WINDOW


def _conversation(reference_text: str | None, reference_codes):
    import re

    from fish_speech.content_sequence import TextPart, VQPart
    from fish_speech.conversation import Conversation, Message

    if reference_text and reference_codes is not None:
        tagged = f"<|speaker:0|>{reference_text}"
        parts = [
            TextPart(text="convert the provided text to speech reference to the following:\n\nText:\n"),
            TextPart(text=reference_text if re.search(r"<\|speaker:\d+\|>", reference_text) else tagged),
            TextPart(text="\n\nSpeech:\n"),
            VQPart(codes=reference_codes),
        ]
    else:
        parts = [TextPart(text="convert the provided text to speech")]
    return Conversation([Message(role="system", parts=parts)])


def _prompt(transformer, conversation):
    from copy import deepcopy

    from fish_speech.conversation import Message
    from fish_speech.models.text2semantic.errors import InvalidInputError

    opened = deepcopy(conversation)
    opened.append(Message(role="assistant", parts=[], modality="voice", add_im_end=False))
    prompt, _, _ = opened.encode_for_inference(
        transformer.tokenizer, num_codebooks=transformer.config.num_codebooks
    )
    limit = transformer.config.max_seq_len - 2048
    if prompt.shape[1] > limit:
        raise InvalidInputError(f"Prompt is too long: {prompt.shape[1]} > {limit}")
    return prompt


def _codes(
    transformer,
    prompts,
    generators,
    max_new_tokens: int,
    top_p: float,
    top_k: int,
    temperature: float,
    use_cuda_graph: bool = False,
):
    """`generate` for a batch of prompts with per-row generators."""
    import torch
    from fish_speech.tokenizer import IM_END_TOKEN

    config = transformer.config
    end = transformer.tokenizer.get_token_id(IM_END_TOKEN)
    steps = Steps(
        transformer,
        prompts,
        end,
        temperature,
        top_p,
        top_k,
        use_cuda_graph=use_cuda_graph,
    )
    try:
        device, count = steps.hidden.device, len(prompts)
        frames = torch.zeros(count, max_new_tokens, config.num_codebooks, dtype=torch.long, device=device)
        lengths = torch.full((count,), -1, device=device)
        rows = torch.arange(count, device=device)
        for step in range(max_new_tokens):
            if step and (step % CHECK == 0 or steps.full):
                keep = lengths[rows] < 0
                running = int(keep.sum())
                if not running:
                    break
                if running <= len(rows) // 2 or (steps.full and running < len(rows)):
                    rows = rows[keep]
                    generators = [
                        generator for generator, kept in zip(generators, keep.tolist(), strict=True) if kept
                    ]
                    steps.keep(keep)
            noise = torch.stack(
                [
                    torch.rand(
                        config.num_codebooks + 1,
                        top_k,
                        generator=generator,
                        device=device,
                        dtype=torch.float32,
                    ).clamp(1e-7, 1.0 - 1e-7)
                    for generator in generators
                ]
            )
            frame = steps.step(noise)
            frames[rows, step] = frame[:, 1:]
            ended = (frame[:, 0] == end) & (lengths[rows] < 0)
            lengths[rows] = torch.where(ended, step, lengths[rows])
        return [
            None if length < 0 else row[:length].T
            for row, length in zip(frames, lengths.tolist(), strict=True)
        ]
    finally:
        steps.reset()


class Steps:
    """The model's step for one more frame with dynamic KV-cache growth and optional CUDA graph."""

    def __init__(
        self,
        transformer,
        prompts,
        end: int,
        temperature: float,
        top_p: float,
        top_k: int,
        use_cuda_graph: bool = False,
    ) -> None:
        import torch

        self.transformer, self.config = transformer, transformer.config
        self.temperature, self.top_p, self.top_k = temperature, top_p, top_k
        self.use_cuda_graph = use_cuda_graph
        device = transformer.norm.weight.device
        sizes = [prompt.shape[1] for prompt in prompts]
        self.at = max(sizes)
        self.position = torch.tensor([self.at], device=device)
        self.starts = torch.tensor([self.at - size for size in sizes], device=device)
        self.places = torch.tensor(sizes, device=device)
        self.allowed = torch.zeros(self.config.vocab_size, dtype=torch.bool, device=device)
        self.allowed[self.config.semantic_begin_id : self.config.semantic_end_id + 1] = True
        self.allowed[end] = True
        self.keys, self.values = (
            [
                transformer.norm.weight.new_zeros(
                    len(prompts),
                    block.attention.n_local_heads,
                    _width(self.at),
                    block.attention.head_dim,
                )
                for block in transformer.layers
            ]
            for _ in range(2)
        )
        hidden = prefill(
            transformer,
            prompts,
            self._embedded,
            self._projected,
            self.keys,
            self.values,
            self.at,
        )
        self.logits, self.hidden = self._read(hidden)
        self.recent = torch.zeros(len(prompts), REPEAT_WINDOW, dtype=torch.long, device=device)
        self.first = True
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
        if self.first:
            self.recent.zero_()
            self.first = False
        self.position += 1
        self.places += 1
        self.at += 1
        return frame

    def _frame(self):
        import torch

        transformer, config = self.transformer, self.config
        logits = self.logits.float().masked_fill(~self.allowed, -torch.inf)
        likely, tokens = torch.topk(logits, self.top_k)
        mass = torch.softmax(logits, dim=-1).gather(-1, tokens).cumsum(-1)
        token = _drawn(likely, tokens, mass, self.noise[:, 0], self.temperature, self.top_p)
        freer = _drawn(likely, tokens, mass, self.noise[:, 1], REPEAT_TEMPERATURE, REPEAT_TOP_P)
        code = (token >= config.semantic_begin_id) & (token <= config.semantic_end_id)
        token = torch.where((self.recent == token[:, None]).any(dim=-1) & code, freer, token)
        self.recent.copy_(torch.cat((self.recent[:, 1:], token[:, None]), dim=1))
        first = (token - config.semantic_begin_id).clamp(0, config.codebook_size - 1)
        codes = [first]
        seen = [([], []) for _ in transformer.fast_layers]
        x = self.hidden
        for book in range(config.num_codebooks):
            turn = transformer.fast_freqs_cis[book : book + 1]
            for block, (keys, values) in zip(transformer.fast_layers, seen, strict=True):
                attention = block.attention
                query, key, value = self._projected(attention, block.attention_norm(x[:, None]), turn)
                keys.append(key)
                values.append(value)
                attended = _attended(query, torch.cat(keys, dim=2), torch.cat(values, dim=2))
                x = x + attention.wo(attended)
                x = x + block.feed_forward(block.ffn_norm(x))
            if book:
                logits = transformer.fast_output(transformer.fast_norm(x)).float()
                likely, picks = torch.topk(logits, self.top_k)
                mass = torch.softmax(logits, dim=-1).gather(-1, picks).cumsum(-1)
                codes.append(
                    _drawn(
                        likely,
                        picks,
                        mass,
                        self.noise[:, book + 1],
                        self.temperature,
                        self.top_p,
                    )
                )
            x = transformer.fast_embeddings(codes[-1])
        frame = torch.stack([token, *codes], dim=1)
        x = self._embedded(frame)
        positions = torch.arange(self.keys[0].shape[2], device=x.device)
        mask = torch.where(
            (positions >= self.starts[:, None]) & (positions <= self.position),
            0.0,
            -torch.inf,
        )
        turn = transformer.freqs_cis.index_select(0, self.places)[:, None]
        for block, keys, values in zip(transformer.layers, self.keys, self.values, strict=True):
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

    def _embedded(self, frames):
        import torch

        transformer, config = self.transformer, self.config
        books = torch.arange(config.num_codebooks, device=frames.device) * config.codebook_size
        codes = transformer.codebook_embeddings(frames[:, 1:] + books).sum(dim=1)
        code = ((frames[:, 0] >= config.semantic_begin_id) & (frames[:, 0] <= config.semantic_end_id))[
            :, None
        ]
        x = transformer.embeddings(frames[:, 0]) + torch.where(code, codes, 0.0)
        if config.scale_codebook_embeddings:
            x = torch.where(code, x / (config.num_codebooks + 1) ** 0.5, x)
        return x

    def _projected(self, attention, x, turn):
        import torch

        rows, positions, _ = x.shape
        sizes = [heads * attention.head_dim for heads in (attention.n_head, attention.n_local_heads)]
        parts = attention.wqkv(x).split([sizes[0], sizes[1], sizes[1]], dim=-1)
        query, key, value = (part.view(rows, positions, -1, attention.head_dim) for part in parts)
        if attention.attention_qk_norm:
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

    def _read(self, x):
        import torch

        transformer, config = self.transformer, self.config
        normed = transformer.norm(x)
        if config.tie_word_embeddings:
            logits = torch.nn.functional.linear(normed, transformer.embeddings.weight)
        else:
            logits = transformer.output(normed)
        return logits, transformer.fast_project_in(normed if config.norm_fastlayer_input else x)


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


def _drawn(values, ids, mass, noise, temperature: float, top_p: float):
    import torch

    if temperature <= 1e-5:
        return ids[:, 0]
    left_out = mass > top_p
    left_out[:, 0] = False
    likely = torch.softmax(values.float().masked_fill(left_out, -torch.inf) / float(temperature), dim=-1)
    exp_noise = (-torch.log(noise.float().clamp(1e-7, 1.0 - 1e-7))).clamp_min(1e-12)
    return ids.gather(-1, torch.argmax(likely / exp_noise, dim=-1, keepdim=True))[:, 0]
