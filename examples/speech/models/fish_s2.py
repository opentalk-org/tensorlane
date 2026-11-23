"""Fish Speech S2-Pro: Fish Audio's 4B dual-autoregressive model with a DAC codec at 44.1 kHz,
80+ languages (Polish and English included), research licence (non-commercial),
clones the voice of a reference recording and its transcript.

Status: run on CUDA (bfloat16), Polish and English: the 374 takes in batches of 16 in 350 s,
74 s of it the first call (the load and 16 takes), none failed; 12 GB of GPU memory, 10.2 GB
of it the weights and the codec, the rest the attention cache of the takes generated
together or the decoding of one take. Word error rate 7% in English (2% without a take
of one word that is heard with a second) and 4% in Polish on 48 takes (0% and 11% by Fish's
own `generate_long`, not compiled, on 48 other takes; "zamówienia" is misspoken in both).
`generate_long` takes one text at 91 ms a frame, or 14 ms compiled after
6 minutes of compiling and with 21 GB, so the adapter runs the model's loop itself: several
takes at once, a frame of 16 takes in 33 to 46 ms as a CUDA graph. For the same frames its
logits are the model's own to one bfloat16 step, and which takes share a group moves them
by as much: a take's audio is the same sample for sample only in the same group.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "fishaudio/s2-pro"
MODEL_REVISION = "1de9996b6be38b745688de084d87a5633f714e4e"
# Takes generated together.
ROWS = 16
# Positions by which the attention cache grows.
WINDOW = 256
# Cache positions of the takes generated together: 1.7 GB. Decoding the longest take
# after them needs 1.9 GB.
POSITIONS = ROWS * 3 * WINDOW
# Frames a take is expected to speak at most per byte of its text, which sets how many
# takes of long texts are generated together. A take that speaks more widens the cache
# past `POSITIONS`.
FRAMES_PER_BYTE = 2
# Frames between two looks at which takes have ended.
CHECK = 8
# Frames in which a code may not come again, and how a code is drawn when it does:
# upstream's repetition aware sampling.
REPEAT_WINDOW, REPEAT_TEMPERATURE, REPEAT_TOP_P = 10, 1.0, 0.9
# The chunks of a take draw from seeds this far apart.
CHUNK_SEED = 1_000_003


@cache
def load_fish_s2(model_id, revision, checkpoint):
    from functools import partial
    from pathlib import Path
    from types import SimpleNamespace

    import torch
    from fish_speech.models.text2semantic.inference import decode_to_audio, encode_audio, load_codec_model
    from fish_speech.models.text2semantic.llama import DualARTransformer
    from huggingface_hub import snapshot_download

    device = "cuda" if torch.cuda.is_available() else "cpu"
    precision = torch.bfloat16 if device == "cuda" else torch.float32
    path = Path(snapshot_download(model_id, revision=revision))
    # `init_model` without the device: the adapter runs the model's loop itself, so nothing is compiled.
    model = DualARTransformer.from_pretrained(path, load_weights=True)
    codec = load_codec_model(path / "codec.pth", "cpu", precision)
    # Upstream's causal masks, 1 GB each, never reach the device: the adapter masks by
    # position, and the codec's transformers make the mask of each call.
    del model.causal_mask
    for module in codec.modules():
        if "causal_mask" in module._buffers:
            del module.causal_mask
        # The device gets back each layer's memory, which the next layer, a little longer, does not fit in.
        if not list(module.children()):
            module.register_forward_hook(lambda *_: torch.cuda.empty_cache())
    model.to(device=device, dtype=precision).eval()
    # The codec is loaded in inference mode, which its tensors only move in.
    with torch.inference_mode():
        codec.to(device)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    return SimpleNamespace(
        transformer=model,
        encode=partial(encode_audio, codec=codec, device=device),
        decode=partial(decode_to_audio, codec=codec),
        sample_rate=codec.sample_rate,
    )


def batch_fish_s2(spec, requests):
    """One audio per request, or the exception that take failed with. Up to `ROWS` takes are
    generated together, each take sampling from its own seed."""
    import torch
    from fish_speech.content_sequence import TextPart, VQPart
    from fish_speech.conversation import Message
    from fish_speech.models.text2semantic.inference import group_turns_into_batches, split_text_by_speaker

    model = load_fish_s2(spec["model_id"], spec["revision"], checkpoint_file(spec))
    transformer = model.transformer
    settings = dict(max_new_tokens=1024, top_p=0.7, top_k=30, temperature=0.7, chunk_length=200)
    settings.update(spec.get("inference", {}))
    chunk_length = settings.pop("chunk_length")
    requests = list(requests)
    outputs = [None] * len(requests)
    device = transformer.norm.weight.device
    # Per take: its conversation so far, the chunks of text still to speak and the codes of those spoken.
    conversations, chunks, spoken = {}, {}, {}
    for at, request in enumerate(requests):
        try:
            reference = request.voice.reference_audio
            codes = None if reference is None else _reference_codes(model.encode, str(reference))
            conversations[at] = _conversation(request.voice.reference_text, codes)
            # A text of several speakers is spoken in chunks, each after the ones before.
            turns = split_text_by_speaker(request.text)
            chunks[at] = (
                group_turns_into_batches(turns, max_speakers=5, max_bytes=chunk_length)
                if turns
                else [request.text]
            )
            spoken[at] = []
        except Exception as error:
            outputs[at] = _failure(error)
    for chunk in range(max(map(len, chunks.values()), default=0)):
        rows = [at for at in chunks if outputs[at] is None and chunks[at]]
        # Texts of similar length run together: a group runs until its longest take ends.
        rows.sort(key=lambda at: len(chunks[at][0]))
        prompts, frames = {}, {}
        for at in rows:
            try:
                text = chunks[at].pop(0)
                conversations[at].append(Message(role="user", parts=[TextPart(text=text)]))
                prompts[at] = _prompt(transformer, conversations[at])
                frames[at] = min(settings["max_new_tokens"], FRAMES_PER_BYTE * len(text.encode()))
            except Exception as error:
                outputs[at] = _failure(error)
        for group in _groups([at for at in rows if at in prompts], prompts, frames):
            try:
                seeds = [requests[at].seed + CHUNK_SEED * chunk for at in group]
                made = _codes(
                    transformer,
                    [prompts[at] for at in group],
                    [torch.Generator(device).manual_seed(seed) for seed in seeds],
                    **settings,
                )
                for at, codes in zip(group, made, strict=True):
                    if codes is None:
                        outputs[at] = take("Fish Speech S2-Pro", (), model.sample_rate, capped=True)
                    elif codes.shape[1]:
                        answer = [VQPart(codes=codes.cpu())]
                        conversations[at].append(Message(role="assistant", parts=answer, modality="voice"))
                        spoken[at].append(codes)
                    else:
                        # The model ended before any frame: the chunk is left out, as upstream does.
                        conversations[at].messages.pop()
            except Exception as error:
                for at in group:
                    outputs[at] = _failure(error)
    for at in chunks:
        if outputs[at] is None:
            codes = spoken[at]
            try:
                samples = model.decode(torch.cat(codes, dim=1)).float().cpu().numpy() if codes else ()
                outputs[at] = take("Fish Speech S2-Pro", samples, model.sample_rate)
            except Exception as error:
                outputs[at] = _failure(error)
    # Between two calls the device holds the model only.
    torch.cuda.empty_cache()
    return outputs


def _failure(error):
    """The failure of one take. A failure of the device is raised: every later call in this
    process fails too."""
    if "cuda" in str(error).lower():
        raise error
    return error


def _width(position):
    """The width of an attention cache that holds `position`."""
    return (position // WINDOW + 1) * WINDOW


def _groups(rows, prompts, frames):
    """`rows` in groups of up to `ROWS` takes generated together, whose cache is expected
    to hold `POSITIONS` at most, or one take. `frames` is how many each take is expected to
    speak."""
    group = []
    for at in rows:
        if len(group) == ROWS or (group and not _fits([*group, at], prompts, frames)):
            yield group
            group = []
        group.append(at)
    if group:
        yield group


def _fits(group, prompts, frames):
    """Whether the cache of `group` stays within `POSITIONS`. The prompts end at one
    position, so a take's last frame is that many positions after the longest prompt, and
    a cache that grows leaves the ended takes behind."""
    longest = max(prompts[at].shape[1] for at in group)
    widths = [_width(longest + frames[at]) for at in group]
    return all(width * sum(other >= width for other in widths) <= POSITIONS for width in widths)


def _conversation(reference_text, reference_codes):
    """The conversation `generate_long` opens a take with: the instruction, and with a
    reference its transcript and its codes."""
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
    """What the model reads before a chunk's first frame, [1 + codebooks, length]: the
    conversation and the opening of the answer."""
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


def _codes(transformer, prompts, generators, max_new_tokens, top_p, top_k, temperature):
    """`generate` for several prompts: per prompt its codes, [codebooks, frames], or None
    when it made `max_new_tokens` frames without ending. `generate` takes one prompt, at
    14 ms a frame compiled on an RTX 5090, after 6 minutes of compiling. Here each take
    attends to its own prompt only and draws from its own generator."""
    import torch
    from fish_speech.tokenizer import IM_END_TOKEN

    config = transformer.config
    end = transformer.tokenizer.get_token_id(IM_END_TOKEN)
    with torch.inference_mode():
        steps = Steps(transformer, prompts, end, temperature, top_p, top_k)
        device, count = steps.hidden.device, len(prompts)
        frames = torch.zeros(count, max_new_tokens, config.num_codebooks, dtype=torch.long, device=device)
        # A take's length is the frames before the one that ends it; -1 while it runs.
        lengths = torch.full((count,), -1, device=device)
        # The takes in the batch: a finished one stays until `Steps.keep` drops it.
        rows = torch.arange(count, device=device)
        for step in range(max_new_tokens):
            # Reading who has ended waits for the device, so the frames between two readings queue up.
            if step and (step % CHECK == 0 or steps.full):
                keep = lengths[rows] < 0
                running = int(keep.sum())
                if not running:
                    break
                # A cache that grows is copied anyway, so it leaves the ended takes behind.
                if running <= len(rows) // 2 or (steps.full and running < len(rows)):
                    rows = rows[keep]
                    generators = [
                        generator for generator, kept in zip(generators, keep.tolist(), strict=True) if kept
                    ]
                    steps.keep(keep)
            noise = torch.stack(
                [
                    torch.rand(config.num_codebooks + 1, top_k, generator=generator, device=device)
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


class Steps:
    """The model's step for one more frame as a CUDA graph: the frame's codes drawn from
    the slow transformer's state, by `decode_one_token_ar`'s rule, and the state after the
    frame. The slow transformer's attention cache has a fixed width, grown `WINDOW`
    positions at a time; the position is a tensor, and the positions after it are masked,
    as are those before a take's prompt. The graph is recorded again when the width or the
    batch changes."""

    def __init__(self, transformer, prompts, end, temperature, top_p, top_k):
        """Reads each take's prompt by itself."""
        import torch

        self.transformer, self.config = transformer, transformer.config
        self.temperature, self.top_p, self.top_k = temperature, top_p, top_k
        device = transformer.norm.weight.device
        sizes = [prompt.shape[1] for prompt in prompts]
        self.at = max(sizes)
        # Every prompt ends at the same position of the cache, so the steps share theirs.
        self.position = torch.tensor([self.at], device=device)
        self.starts = torch.tensor([self.at - size for size in sizes], device=device)
        # Each take's own position, which the rotary embedding turns by.
        self.places = torch.tensor(sizes, device=device)
        # Only codes and the end of the answer may be drawn.
        self.allowed = torch.zeros(self.config.vocab_size, dtype=torch.bool, device=device)
        self.allowed[self.config.semantic_begin_id : self.config.semantic_end_id + 1] = True
        self.allowed[end] = True
        # Zeros: a masked position's weight is 0, and 0 times an unwritten NaN is not.
        self.keys, self.values = (
            [
                transformer.norm.weight.new_zeros(
                    len(prompts), block.attention.n_local_heads, _width(self.at), block.attention.head_dim
                )
                for block in transformer.layers
            ]
            for _ in range(2)
        )
        logits, hidden = [], []
        for row, (prompt, size) in enumerate(zip(prompts, sizes, strict=True)):
            x = self._embedded(prompt.T.to(device))[None]
            turn = transformer.freqs_cis[:size]
            for layer, block in enumerate(transformer.layers):
                attention = block.attention
                query, key, value = self._projected(attention, block.attention_norm(x), turn)
                group = attention.n_head // attention.n_local_heads
                attended = torch.nn.functional.scaled_dot_product_attention(
                    query,
                    key.repeat_interleave(group, dim=1),
                    value.repeat_interleave(group, dim=1),
                    is_causal=True,
                )
                x = x + attention.wo(attended.transpose(1, 2).reshape(1, size, -1))
                x = x + block.feed_forward(block.ffn_norm(x))
                self.keys[layer][row, :, self.at - size : self.at] = key[0]
                self.values[layer][row, :, self.at - size : self.at] = value[0]
            made = self._read(x[:, -1])
            logits.append(made[0][0])
            hidden.append(made[1][0])
        # What a step reads and leaves for the next: the slow transformer's logits and state,
        # and the codes of the last frames.
        self.logits, self.hidden = torch.stack(logits), torch.stack(hidden)
        self.recent = torch.zeros(len(prompts), REPEAT_WINDOW, dtype=torch.long, device=device)
        self.first = True
        self.graph = self.frame = None

    def _fit(self, keep=None):
        """The cache of the rows kept, wide enough for the next step."""
        import torch

        width = _width(self.at)
        self.graph = self.frame = None
        for memories in (self.keys, self.values):
            for layer in range(len(memories)):
                memories[layer] = _widened(memories[layer] if keep is None else memories[layer][keep], width)
                # The device gets back the narrower layer, which no wider one fits in.
                torch.cuda.empty_cache()

    @property
    def full(self):
        """Whether the next step widens the cache."""
        return self.at == self.keys[0].shape[2]

    def keep(self, rows):
        """Drops the takes that `rows` marks False."""
        self.starts, self.places = self.starts[rows], self.places[rows]
        self.logits, self.hidden, self.recent = self.logits[rows], self.hidden[rows], self.recent[rows]
        self._fit(rows)

    def step(self, noise):
        """The next frame of each take, [takes, 1 + codebooks]: its token, then its codes.
        `noise`, [takes, 1 + codebooks, top_k], is uniform."""
        import torch

        if self.full:
            self._fit()
        if noise.device.type != "cuda":
            self.noise = noise
            frame = self._frame()
        else:
            if self.graph is None:
                self.noise = noise.clone()
                # Run once outside the graph, then put back what a step leaves for the next.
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
            # `generate` draws the first frame apart, and does not count it as a recent one.
            self.recent.zero_()
            self.first = False
        self.position += 1
        self.places += 1
        self.at += 1
        return frame

    def _frame(self):
        import torch

        transformer, config = self.transformer, self.config
        # The token: drawn again, more freely, when it is a code of the last frames.
        logits = self.logits.float().masked_fill(~self.allowed, -torch.inf)
        likely, tokens = torch.topk(logits, self.top_k)
        mass = torch.softmax(logits, dim=-1).gather(-1, tokens).cumsum(-1)
        token = _drawn(likely, tokens, mass, self.noise[:, 0], self.temperature, self.top_p)
        freer = _drawn(likely, tokens, mass, self.noise[:, 1], REPEAT_TEMPERATURE, REPEAT_TOP_P)
        code = (token >= config.semantic_begin_id) & (token <= config.semantic_end_id)
        token = torch.where((self.recent == token[:, None]).any(dim=-1) & code, freer, token)
        self.recent.copy_(torch.cat((self.recent[:, 1:], token[:, None]), dim=1))
        # The codes: the first is the token's, the others the fast transformer draws one by one.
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
                    _drawn(likely, picks, mass, self.noise[:, book + 1], self.temperature, self.top_p)
                )
            x = transformer.fast_embeddings(codes[-1])
        frame = torch.stack([token, *codes], dim=1)
        # The slow transformer reads the frame.
        x = self._embedded(frame)
        positions = torch.arange(self.keys[0].shape[2], device=x.device)
        mask = torch.where(
            (positions >= self.starts[:, None]) & (positions <= self.position), 0.0, -torch.inf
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
        """`BaseTransformer.forward_generate`'s embedding of frames, [frames, 1 + codebooks]."""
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
        """`Attention.forward`'s queries, keys and values of `x`, [rows, positions, width],
        each [rows, heads, positions, head size], turned by `turn`, [rows or 1, positions,
        head size / 2, 2]."""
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

        return turned(query).transpose(1, 2), turned(key).transpose(1, 2), value.transpose(1, 2)

    def _read(self, x):
        """`forward_generate`'s logits of the next token and the state the fast transformer starts from."""
        import torch

        transformer, config = self.transformer, self.config
        normed = transformer.norm(x)
        if config.tie_word_embeddings:
            logits = torch.nn.functional.linear(normed, transformer.embeddings.weight)
        else:
            logits = transformer.output(normed)
        return logits, transformer.fast_project_in(normed if config.norm_fastlayer_input else x)


def _widened(memory, width):
    """`memory`, [rows, heads, positions, head size], with `width` positions, the new ones zeros."""
    wider = memory.new_zeros(*memory.shape[:2], width, memory.shape[3])
    wider[:, :, : memory.shape[2]] = memory
    return wider


def _attended(query, keys, values, mask=None):
    """One position's attention, [rows, width]: `query`, [rows, heads, 1, head size], over
    the fewer heads of `keys` and `values`, [rows, key heads, positions, head size], each
    serving `heads // key heads` query heads in a row."""
    import torch

    rows, heads, _, size = query.shape
    query = query.view(rows, keys.shape[1], -1, size)
    scores = torch.matmul(query, keys.transpose(-1, -2)).float() / size**0.5
    if mask is not None:
        scores = scores + mask
    attended = torch.matmul(torch.softmax(scores, dim=-1).to(values.dtype), values)
    return attended.reshape(rows, heads * size)


def _drawn(values, ids, mass, noise, temperature, top_p):
    """`sample` over the `top_k` most likely ids, [rows, top_k], most likely first: `values`
    their logits, `mass` their probability summed so far, `noise` uniform. An id past
    `top_p` of the mass is left out, the first never."""
    import torch

    left_out = mass > top_p
    left_out[:, 0] = False
    likely = torch.softmax(values.masked_fill(left_out, -torch.inf) / temperature, dim=-1)
    return ids.gather(-1, torch.argmax(likely / -torch.log(noise), dim=-1, keepdim=True))[:, 0]


@cache
def _reference_codes(encode, path):
    return encode(path).cpu()


def synthesize_fish_s2(spec, request):
    (audio,) = batch_fish_s2(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_fish_s2.batch = batch_fish_s2
