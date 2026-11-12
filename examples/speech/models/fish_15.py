"""Fish Speech 1.5: Fish Audio's ~500M dual-autoregressive text-to-semantic model with the
Firefly GAN codec at 44.1 kHz, 13 languages (Polish and English included), CC-BY-NC-SA 4.0,
clones the voice of a reference recording and its transcript.

Status: run on CUDA (RTX 5090, bfloat16), Polish and English: the 374 takes in batches of
16 in 140 s beside the scoring models of another run, 21 s of it the first call (the load
and 16 takes), none failed; 4 GB of GPU memory. Word error rate 1% in English and 11% in
Polish on 24 takes (13% and 15% by `generate_long`, compiled, on the same takes).
`generate_long` takes one text, at 320 frames a second once its step is compiled, which
takes 200 s, so the adapter runs the model's loop itself: several takes at once, a frame
of all of them in 8 ms as a CUDA graph, each take attending to its own prompt only and
drawing from its own seed. It keeps `generate_long`'s rules: a chunk of text is read after
the chunks before it, the first frame of a chunk is left out of its audio, and the frame
that ends it is not. From the same frames its logits are `generate`'s to a bfloat16 step,
which decides between ids of equal logits.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "fishaudio/fish-speech-1.5"
MODEL_REVISION = "275a984d33c33659e39eed41ff5bcd6e67517f4c"
WEIGHTS = "model.pth"
CODEC = "firefly-gan-vq-fsq-8x1024-21hz-generator.pth"
# Takes generated together.
ROWS = 16
# Positions by which the attention cache grows.
WINDOW = 256
# Frames between two looks at which takes have ended.
CHECK = 8
# Frames whose codes the repetition penalty makes less likely: `decode_n_tokens`'s window.
REPEAT_WINDOW = 16
# Tokens `generate_long` keeps of a prompt and its answer.
CONTEXT = 2048
# The chunks of a take draw from seeds this far apart.
CHUNK_SEED = 1_000_003


@cache
def load_fish_15(model_id, revision, checkpoint):
    import torch
    from fish_speech.models.text2semantic.llama import BaseTransformer
    from huggingface_hub import snapshot_download
    from tools.vqgan.inference import load_model as load_codec

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision)
    # `load_model` without its compiled step: the adapter runs the model's loop itself.
    model = BaseTransformer.from_pretrained(path, load_weights=True)
    model = model.to(device=device, dtype=torch.bfloat16 if device == "cuda" else torch.float32).eval()
    if checkpoint is not None:
        model.load_state_dict(torch.load(checkpoint, map_location="cpu", weights_only=True))
    return model, load_codec("firefly_gan_vq", f"{path}/{CODEC}", device=device)


def batch_fish_15(spec, requests):
    """One audio per request, or the exception that take failed with. Up to `ROWS` takes are
    generated together, each take sampling from its own seed."""
    import torch
    from fish_speech.conversation import Conversation, Message, TextPart
    from fish_speech.text import split_text
    from tools.llama.generate import encode_tokens

    model, codec = load_fish_15(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(max_new_tokens=1024, top_p=0.7, repetition_penalty=1.2, temperature=0.7, chunk_length=200)
    settings.update(spec.get("inference", {}))
    chunk_length = settings.pop("chunk_length")
    requests = list(requests)
    outputs = [None] * len(requests)
    device = model.norm.weight.device
    encoded = dict(tokenizer=model.tokenizer, num_codebooks=model.config.num_codebooks)
    system = Message(role="system", parts=[TextPart(text="Speak out the provided text.")], cal_loss=False)
    system = Conversation(messages=[system]).encode_for_inference(**encoded).to(device)
    # Per take, as `generate_long` keeps them: what opens every prompt, the chunks of text
    # still to speak, the chunks read and the frames answered so far, and the codes spoken.
    opening, chunks, said, spoken = {}, {}, {}, {}
    for at, request in enumerate(requests):
        try:
            voice = request.voice
            opening[at] = []
            if voice.reference_audio is not None:
                codes = _reference_codes(codec, str(voice.reference_audio))
                reference = encode_tokens(
                    string=voice.reference_text, device=device, prompt_tokens=codes, **encoded
                )
                opening[at] = [system, reference]
            chunks[at] = [
                encode_tokens(string=text, device=device, **encoded)
                for text in split_text(request.text, chunk_length)
            ]
            said[at], spoken[at] = [], []
        except Exception as error:
            outputs[at] = _failure(error)
    for chunk in range(max(map(len, chunks.values()), default=0)):
        rows = [at for at in chunks if outputs[at] is None and len(chunks[at]) > chunk]
        # Texts of similar length run together: a group runs until its longest take ends.
        rows.sort(key=lambda at: chunks[at][chunk].shape[1])
        prompts = {}
        for at in rows:
            said[at].append(chunks[at][chunk])
            reference = sum(part.shape[1] for part in opening[at][1:])
            prompts[at] = torch.cat(opening[at] + _recent(said[at], system.shape[1] + reference), dim=1)
        for group in (rows[first : first + ROWS] for first in range(0, len(rows), ROWS)):
            try:
                seeds = [requests[at].seed + CHUNK_SEED * chunk for at in group]
                made = _frames(
                    model,
                    [prompts[at] for at in group],
                    [torch.Generator(device).manual_seed(seed) for seed in seeds],
                    **settings,
                )
                for at, frames in zip(group, made, strict=True):
                    said[at].append(frames)
                    # `generate_long` leaves a chunk's first frame out of its audio.
                    spoken[at].append(frames[1:, 1:])
            except Exception as error:
                for at in group:
                    outputs[at] = _failure(error)
    for at in chunks:
        if outputs[at] is None:
            try:
                # A chunk that ran to `max_new_tokens` holds one frame less.
                capped = any(0 < settings["max_new_tokens"] - 1 <= codes.shape[1] for codes in spoken[at])
                samples = () if capped else _decode(codec, spoken[at])
                outputs[at] = take(
                    "Fish Speech 1.5", samples, codec.spec_transform.sample_rate, capped=capped
                )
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


def _recent(said, opening):
    """What `generate_long` puts after a prompt's opening: the chunks read and the frames
    answered so far, or the first two and the last ones when they are longer than `CONTEXT`
    leaves beside 1024 frames and the `opening` tokens."""
    count = 0
    for last, part in enumerate(reversed(said)):  # noqa: B007
        count += part.shape[1]
        if count + part.shape[1] > CONTEXT - 1024 - opening:
            break
    if last != 0 and last % 2 == 0:
        last -= 1
    return said[:2] + said[-last:] if last < len(said) - 2 else said


def _decode(codec, chunks):
    import torch

    if not chunks:
        return []
    codes = torch.cat(chunks, dim=1)
    with torch.inference_mode():
        lengths = torch.tensor([codes.shape[1]], device=codec.device)
        return codec.decode(indices=codes[None], feature_lengths=lengths)[0].float().cpu().numpy()


def _frames(model, prompts, generators, max_new_tokens, top_p, repetition_penalty, temperature):
    """`generate` for several prompts: per prompt the frames it answers with, [1 + codebooks,
    frames], the frame that ends the answer included; `max_new_tokens` frames when none
    does. `generate` takes one prompt. Here each take attends to its own prompt only and
    draws from its own generator."""
    import torch
    from fish_speech.tokenizer import IM_END_TOKEN

    config = model.config
    end = model.tokenizer.get_token_id(IM_END_TOKEN)
    with torch.inference_mode():
        steps = Steps(model, prompts, temperature, top_p, repetition_penalty)
        device, count = steps.hidden.device, len(prompts)
        # `generate` leaves a prompt as many frames as the model's length does.
        limits = [min(max_new_tokens, config.max_seq_len - prompt.shape[1]) for prompt in prompts]
        frames = torch.zeros(count, max(limits), config.num_codebooks + 1, dtype=torch.long, device=device)
        limits = torch.tensor(limits, device=device)
        # A take's length is its frames up to the one that ends it; 0 while it runs.
        lengths = torch.zeros(count, dtype=torch.long, device=device)
        # The takes in the batch: a finished one stays until `Steps.keep` drops it.
        rows = torch.arange(count, device=device)
        # A frame draws its token, then each codebook but the first, which is the token's.
        draws = config.vocab_size + (config.num_codebooks - 1) * config.codebook_size
        noise = None
        for step in range(frames.shape[1]):
            # Reading who has ended waits for the device, so the frames between two readings queue up.
            if step and (step % CHECK == 0 or steps.full):
                keep = (lengths[rows] == 0) & (limits[rows] > step)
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
                    noise = noise[:, keep]
            if step % CHECK == 0:
                # A take draws the same noise whatever takes run beside it.
                noise = torch.stack(
                    [
                        torch.empty(CHECK, draws, device=device).exponential_(generator=generator)
                        for generator in generators
                    ],
                    dim=1,
                )
            frame = steps.step(noise[step % CHECK])
            frames[rows, step] = frame
            # `generate` does not look at whether the first frame ends the answer.
            if step:
                ended = (frame[:, 0] == end) & (lengths[rows] == 0)
                lengths[rows] = torch.where(ended, step + 1, lengths[rows])
        lengths = torch.where(lengths == 0, limits, lengths)
        return [row[:length].T for row, length in zip(frames, lengths.tolist(), strict=True)]


def _width(position):
    """The width of an attention cache that holds `position`."""
    return (position // WINDOW + 1) * WINDOW


class Steps:
    """The model's step for one more frame as a CUDA graph: the frame's token and codes
    drawn from the slow transformer's state, by `decode_one_token_ar`'s rule, and the state
    after the frame. The slow transformer's attention cache has a fixed width, grown
    `WINDOW` positions at a time; the position is a tensor, and the positions after it are
    masked, as are those before a take's prompt. The graph is recorded again when the width
    or the batch changes."""

    def __init__(self, model, prompts, temperature, top_p, repetition_penalty):
        """Reads each take's prompt by itself."""
        import torch

        self.model, self.config = model, model.config
        self.temperature, self.top_p = max(temperature, 1e-5), top_p
        device = model.norm.weight.device
        sizes = [prompt.shape[1] for prompt in prompts]
        self.at = max(sizes)
        # Every prompt ends at the same position of the cache, so the steps share theirs.
        self.position = torch.tensor([self.at], device=device)
        self.starts = torch.tensor([self.at - size for size in sizes], device=device)
        # Each take's own position, which the rotary embedding turns by.
        self.places = torch.tensor(sizes, device=device)
        # Zeros: a masked position's weight is 0, and 0 times an unwritten NaN is not.
        self.keys, self.values = (
            [
                model.norm.weight.new_zeros(
                    len(prompts), block.attention.n_local_heads, _width(self.at), block.attention.head_dim
                )
                for block in model.layers
            ]
            for _ in range(2)
        )
        logits, hidden = [], []
        for row, (prompt, size) in enumerate(zip(prompts, sizes, strict=True)):
            x = self._embedded(prompt.T.to(device))[None]
            turn = model.freqs_cis[:size]
            for layer, block in enumerate(model.layers):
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
        # and the tokens and codes of the last frames, which the penalty makes less likely.
        self.logits, self.hidden = torch.stack(logits), torch.stack(hidden)
        self.recent = torch.zeros(
            len(prompts), self.config.num_codebooks + 1, REPEAT_WINDOW, dtype=torch.long, device=device
        )
        # `generate` draws the first frame without the penalty, and does not count it as a recent one.
        self.penalty = torch.ones((), device=device)
        self.later = repetition_penalty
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
        `noise`, [takes, ids of the token and of each codebook but the first], is exponential."""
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
        # The codes: the first is the token's, the others the fast transformer draws one by one.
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
        # The slow transformer reads the frame.
        x = self._embedded(frame)
        positions = torch.arange(self.keys[0].shape[2], device=x.device)
        mask = torch.where(
            (positions >= self.starts[:, None]) & (positions <= self.position), 0.0, -torch.inf
        )
        turn = model.freqs_cis.index_select(0, self.places)[:, None]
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
        """`sample` for each take: an id of `logits`, [takes, ids]. The ids of `recent`,
        [takes, frames], are made less likely; an id past `top_p` of the mass is left out,
        the most likely never. `noise` is exponential."""
        import torch

        logits = logits.float()
        penalized = logits.gather(1, recent)
        penalized = torch.where(penalized < 0, penalized * self.penalty, penalized / self.penalty)
        logits = logits.scatter(1, recent, penalized)
        ordered, order = torch.sort(logits, dim=-1, descending=True)
        left_out = torch.softmax(ordered, dim=-1).cumsum(dim=-1) > self.top_p
        left_out[:, 0] = False
        left_out = left_out.scatter(1, order, left_out)
        likely = torch.softmax(logits.masked_fill(left_out, -torch.inf) / self.temperature, dim=-1)
        return torch.argmax(likely / noise, dim=-1)

    def _embedded(self, frames):
        """`BaseTransformer.embed` of frames, [frames, 1 + codebooks]."""
        import torch

        model, config = self.model, self.config
        books = torch.arange(config.num_codebooks, device=frames.device) * config.codebook_size
        codes = model.codebook_embeddings(frames[:, 1:] + books).sum(dim=1)
        # The codes count where the token is one of the semantic ones, which follow each other.
        first, last = model.tokenizer.semantic_begin_id, model.tokenizer.semantic_end_id
        code = ((frames[:, 0] >= first) & (frames[:, 0] <= last))[:, None]
        return model.embeddings(frames[:, 0]) + torch.where(code, codes, 0.0)

    def _projected(self, attention, x, turn):
        """`Attention.forward`'s queries, keys and values of `x`, [rows, positions, width],
        each [rows, heads, positions, head size], turned by `turn`, [rows or 1, positions,
        head size / 2, 2]."""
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

        return turned(query).transpose(1, 2), turned(key).transpose(1, 2), value.transpose(1, 2)

    def _read(self, x):
        """`forward_generate`'s logits of the next token and the state the fast transformer starts from."""
        import torch

        model, config = self.model, self.config
        normed = model.norm(x)
        if config.tie_word_embeddings:
            logits = torch.nn.functional.linear(normed, model.embeddings.weight)
        else:
            logits = model.output(normed)
        return logits, model.fast_project_in(x)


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


@cache
def _reference_codes(codec, path):
    import librosa
    import torch

    samples, _ = librosa.load(path, sr=codec.spec_transform.sample_rate)
    audio = torch.from_numpy(samples).to(codec.device)[None, None, :]
    with torch.inference_mode():
        return codec.encode(audio, torch.tensor([audio.shape[2]], device=codec.device))[0][0]


def synthesize_fish_15(spec, request):
    (audio,) = batch_fish_15(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_fish_15.batch = batch_fish_15
