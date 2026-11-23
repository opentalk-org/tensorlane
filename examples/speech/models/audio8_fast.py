"""Audio8 TTS 0.6B (compiled): the 601M Audio8 TTS Preview 0.6B weights, a dual-autoregressive
model with its own 44.1 kHz codec. 11 languages (Polish and English included), Apache 2.0,
clones the voice of a reference recording and its transcript.

Status: run on CUDA (bfloat16), Polish and English, beside another job on the same GPU: the
374 takes in batches of 16 in 126 s, 13 s of it the first call (the load and 16 takes), none
failed; 8 GB of GPU memory, 2.2 GB of it the model and the attention cache, the rest decoding
a long take. Word error rate 2.9% on the 136 English takes and 6.1% on the 238 Polish ones;
a one-word text is sometimes followed by "said". The model's `generate` runs a frame of a
padded batch in 86 ms of eager Python, so the adapter runs the model's loop itself over the
model's modules (`Steps`): 16 takes a frame as one CUDA graph of 10 ms, each take attending
to its own prompt only and drawing from its own seed. A take's codes are the same alone and
in any batch. For the same prompt its logits are the model's own to one bfloat16 step. On a
CPU the same loop runs eagerly; that was not run against the weights.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "Audio8/Audio8-TTS-Preview-0.6b"
MODEL_REVISION = "20e519d6e2c485ea1544f95f1fcaa6de6712bfc2"
WEIGHTS = "model.safetensors"
# Takes generated together: the rows of the captured frame, whose attention cache is 0.4 GB.
ROWS = 16
# Frames between two looks at which takes have ended.
CHECK = 8


@cache
def load_audio8_fast(model_id, revision, checkpoint):
    import torch
    from huggingface_hub import snapshot_download
    from transformers import AutoModel, AutoProcessor

    device = "cuda" if torch.cuda.is_available() else "cpu"
    dtype = torch.bfloat16 if device == "cuda" else torch.float32
    path = snapshot_download(model_id, revision=revision)
    processor = AutoProcessor.from_pretrained(path, trust_remote_code=True)
    model = AutoModel.from_pretrained(path, trust_remote_code=True, dtype=dtype).eval().to(device)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.load_state_dict(load_file(checkpoint))
    return model, processor


@cache
def _steps(model_id, revision, checkpoint, settings):
    """The captured frame; its sampling settings are constants of the graph."""
    model, _ = load_audio8_fast(model_id, revision, checkpoint)
    return Steps(model, **dict(settings))


def batch_audio8_fast(spec, requests):
    """One audio per request, or the exception that take failed with. Up to `ROWS` takes are
    generated together, each take sampling from its own seed."""
    import torch

    model, processor = load_audio8_fast(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(max_new_tokens=1024, temperature=0.7, top_p=0.9, top_k=50)
    settings.update(spec.get("inference", {}))
    steps = _steps(spec["model_id"], spec["revision"], checkpoint_file(spec), tuple(sorted(settings.items())))
    requests = list(requests)
    outputs, prompts = [None] * len(requests), {}
    for at, request in enumerate(requests):
        try:
            prompts[at] = _prompt(model, processor, request)
        except Exception as error:
            outputs[at] = _failure(error)
    # Texts of similar length run together: a group runs until its longest take ends.
    rows = sorted(prompts, key=lambda at: len(requests[at].text))
    for group in _groups(rows, prompts, model.config.max_seq_len - settings["max_new_tokens"]):
        try:
            made = steps.generate([prompts[at] for at in group], [requests[at].seed for at in group])
        except Exception as error:
            made = [_failure(error)] * len(group)
        for at, codes in zip(group, made, strict=True):
            try:
                if codes is None:
                    outputs[at] = take("Audio8", (), model.config.codec_sample_rate, capped=True)
                elif isinstance(codes, Exception):
                    outputs[at] = codes
                else:
                    waveforms, lengths = model.decode_audio(codes[None])
                    samples = waveforms[0, : int(lengths[0])].float().cpu().numpy()
                    outputs[at] = take("Audio8", samples, model.config.codec_sample_rate)
            except Exception as error:
                outputs[at] = _failure(error)
    # Between two calls the device holds the model and the cache only: decoding a long take reserves 4 GB.
    torch.cuda.empty_cache()
    return outputs


def _failure(error):
    """The failure of one take. A failure of the device is raised: every later call in this
    process fails too."""
    if "cuda" in str(error).lower():
        raise error
    return error


def _groups(rows, prompts, longest):
    """`rows` in groups of up to `ROWS` takes generated together. The prompts of a group end
    at one position of the cache, so a prompt of more than `longest` positions, which leaves
    fewer frames than the cap, runs alone and moves no other take."""
    group = []
    for at in rows:
        if prompts[at].shape[1] > longest:
            yield [at]
            continue
        group.append(at)
        if len(group) == ROWS:
            yield group
            group = []
    if group:
        yield group


def _prompt(model, processor, request):
    """What the model reads before a take's first frame, [1 + codebooks, length], as
    `generate` builds it."""
    reference = request.voice.reference_audio
    words = dict(text=[request.text])
    if reference is not None:
        words.update(
            reference_text=[request.voice.reference_text],
            reference_codes=[_reference_codes(model, processor, str(reference))],
        )
    (prompt,), _ = model._prepare_prompt(**processor(**words))
    if prompt.shape[1] >= model.config.max_seq_len:
        raise ValueError(f"Prompt length {prompt.shape[1]} must be smaller than {model.config.max_seq_len}")
    return prompt


@cache
def _reference_codes(model, processor, path):
    """The codes of a reference recording, [codebooks, frames]: `generate` encodes it again
    at every call."""
    import torch

    audio = processor._load_audio(path, None).to(model.device)
    codes, lengths = model.encode_audio(audio[None, None], torch.tensor([audio.numel()], device=model.device))
    return codes[0, :, : int(lengths[0])].long().cpu()


class Steps:
    """The model's step for one more frame of `ROWS` takes as a CUDA graph: the frame's
    codes drawn from the slow transformer's state, by the rule of `generate`, and the state
    after the frame. The slow transformer's attention cache is as wide as the model reads.
    The prompts end at one position of it, the same for every group, so a take's numbers do
    not depend on the takes generated with it; the position is a tensor, and a take's row of
    the cache is masked before its prompt and after the position. A group of fewer takes
    leaves rows idle."""

    def __init__(self, model, max_new_tokens, temperature, top_p, top_k):
        import torch

        self.model, config = model, model.config
        self.temperature, self.top_p, self.top_k = max(temperature, 1e-5), top_p, top_k
        device, weight = model.device, model.norm.weight
        self.keys, self.values = (
            [
                weight.new_zeros(
                    ROWS, block.attention.n_local_heads, config.max_seq_len, block.attention.head_dim
                )
                for block in model.layers
            ]
            for _ in range(2)
        )
        # Only codes and the end of the answer may be drawn: the logits are of these tokens.
        self.tokens = torch.arange(config.semantic_begin_id, config.semantic_end_id + 2, device=device)
        self.tokens[-1] = config.eos_token_id
        self.head = model.embeddings.weight[self.tokens]
        # The cache position of the next frame, where each take's prompt starts, and each
        # take's own position, which the rotary embedding turns by.
        self.position = torch.zeros(1, dtype=torch.long, device=device)
        self.starts = torch.zeros(ROWS, dtype=torch.long, device=device)
        self.places = torch.zeros(ROWS, dtype=torch.long, device=device)
        # What a step reads and leaves for the next: the slow transformer's logits and state,
        # the tokens of the last frames, and the frame's number.
        self.logits = weight.new_zeros(ROWS, len(self.tokens))
        self.hidden = weight.new_zeros(ROWS, config.dim)
        self.recent = torch.zeros(ROWS, config.ras_window_size, dtype=torch.long, device=device)
        self.frame = torch.zeros(1, dtype=torch.long, device=device)
        # Per take: the uniform numbers of each frame's draws, its codes, how many frames it
        # spoke and whether it ended.
        self.noise = torch.zeros(ROWS, max_new_tokens, config.num_codebooks + 1, top_k, device=device)
        self.codes = torch.zeros(ROWS, max_new_tokens, config.num_codebooks, dtype=torch.long, device=device)
        self.lengths = torch.zeros(ROWS, dtype=torch.long, device=device)
        self.ended = torch.zeros(ROWS, dtype=torch.bool, device=device)
        self.graph = None

    def generate(self, prompts, seeds):
        """`generate` for up to `ROWS` prompts: per prompt its codes, [codebooks, frames], or
        None when it made `max_new_tokens` frames without ending."""
        import torch

        with torch.inference_mode():
            self._start(prompts, seeds)
            if self.graph is None and self.position.device.type == "cuda":
                # Run once outside the graph, then put back what the two frames changed.
                self._frame()
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self._frame()
                self._start(prompts, seeds)
            step = self._frame if self.graph is None else self.graph.replay
            for frame in range(min(self.codes.shape[1], self.keys[0].shape[2] - int(self.position))):
                # Reading who has ended waits for the device, so the frames between two readings queue up.
                if frame % CHECK == 0 and frame and bool(self.ended.all()):
                    break
                step()
            ended, lengths = self.ended.tolist(), self.lengths.tolist()
            return [
                self.codes[row, : lengths[row]].T.clone() if ended[row] else None
                for row in range(len(prompts))
            ]

    def _start(self, prompts, seeds):
        """Reads each take's prompt by itself and draws its numbers from its seed."""
        import torch

        model, device = self.model, self.position.device
        sizes = [prompt.shape[1] for prompt in prompts]
        idle = ROWS - len(prompts)
        # Every prompt ends at the same position of the cache, so the steps share theirs:
        # the one that leaves room for the frames of a take, whatever group the take is in.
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
        for row, (prompt, size, seed) in enumerate(zip(prompts, sizes, seeds, strict=True)):
            x = self._embedded(prompt.T.to(device))[None]
            turn = model.freqs_cis[:size]
            for block, keys, values in zip(model.layers, self.keys, self.values, strict=True):
                attention = block.attention
                query, key, value = _projected(attention, block.attention_norm(x), turn)
                group = attention.n_head // attention.n_local_heads
                attended = torch.nn.functional.scaled_dot_product_attention(
                    query,
                    key.repeat_interleave(group, dim=1),
                    value.repeat_interleave(group, dim=1),
                    is_causal=True,
                )
                x = x + attention.wo(attended.transpose(1, 2).reshape(1, size, -1))
                x = x + block.feed_forward(block.ffn_norm(x))
                keys[row, :, at - size : at] = key[0]
                values[row, :, at - size : at] = value[0]
            logits, hidden = self._read(x[:, -1])
            self.logits[row], self.hidden[row] = logits[0], hidden[0]
            generator = torch.Generator(device).manual_seed(seed)
            self.noise[row] = torch.rand(self.noise.shape[1:], generator=generator, device=device)

    def _frame(self):
        import torch

        model, config = self.model, self.model.config
        noise = self.noise.index_select(1, self.frame)[:, 0]
        # The token: drawn again, more freely, when it is a code of the last frames.
        logits = self.logits.float()
        likely, picks = torch.topk(logits, self.top_k)
        mass = torch.softmax(logits, dim=-1).gather(-1, picks).cumsum(-1)
        token = _drawn(likely, picks, mass, noise[:, 0], self.temperature, self.top_p)
        freer = _drawn(likely, picks, mass, noise[:, 1], max(config.ras_temperature, 1e-5), config.ras_top_p)
        token, freer = self.tokens[token], self.tokens[freer]
        code = token != config.eos_token_id
        token = torch.where((self.recent == token[:, None]).any(dim=-1) & code, freer, token)
        code = token != config.eos_token_id
        # `generate` does not count the first frame's token as a recent one.
        recent = torch.cat((self.recent[:, 1:], token[:, None]), dim=1)
        self.recent.copy_(torch.where(self.frame == 0, 0, recent))
        self.lengths += (code & ~self.ended).long()
        self.ended |= ~code
        # The codes: the first is the token's, the others the fast transformer draws one by one.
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
                codes.append(_drawn(likely, picks, mass, noise[:, book + 1], self.temperature, self.top_p))
            x = model.fast_embeddings(codes[-1])
        codes = torch.stack(codes, dim=1)
        self.codes.index_copy_(1, self.frame, codes[:, None])
        # The slow transformer reads the frame.
        x = self._embedded(torch.cat((token[:, None], codes), dim=1))
        positions = torch.arange(self.keys[0].shape[2], device=x.device)
        mask = torch.where(
            (positions >= self.starts[:, None]) & (positions <= self.position), 0.0, -torch.inf
        )
        turn = model.freqs_cis.index_select(0, self.places)[:, None]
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
        """The model's `_embed` of frames, [frames, 1 + codebooks]."""
        import torch

        model, config = self.model, self.model.config
        books = torch.arange(config.num_codebooks, device=frames.device) * config.codebook_size
        codes = model.codebook_embeddings(frames[:, 1:] + books).sum(dim=1)
        code = (frames[:, :1] >= config.semantic_begin_id) & (frames[:, :1] <= config.semantic_end_id)
        return model.embeddings(frames[:, 0]) + torch.where(code, codes, 0.0)

    def _read(self, x):
        """`_slow_step`'s logits of the next token, over `tokens`, and the state the fast
        transformer starts from."""
        import torch

        normed = self.model.norm(x)
        return torch.nn.functional.linear(normed, self.head), (
            normed if self.model.config.norm_fastlayer_input else x
        )


def _projected(attention, x, turn):
    """The attention's queries, keys and values of `x`, [rows, positions, width], each
    [rows, heads, positions, head size], turned by `turn`, [rows or 1, positions,
    head size / 2, 2]."""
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

    return turned(query).transpose(1, 2), turned(key).transpose(1, 2), value.transpose(1, 2)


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
    """The model's draw over the `top_k` most likely ids, [rows, top_k], most likely first:
    `values` their logits, `mass` their probability summed so far, `noise` uniform. An id
    past `top_p` of the mass is left out, the first never."""
    import torch

    left_out = mass > top_p
    left_out[:, 0] = False
    likely = torch.softmax(values.masked_fill(left_out, -torch.inf) / temperature, dim=-1)
    return ids.gather(-1, torch.argmax(likely / -torch.log(noise), dim=-1, keepdim=True))[:, 0]


def synthesize_audio8_fast(spec, request):
    (audio,) = batch_audio8_fast(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_audio8_fast.batch = batch_audio8_fast
