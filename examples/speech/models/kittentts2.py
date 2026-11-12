"""KittenTTS 2: KittenML's 1.7B speech language model over S3 codec tokens (ternary weights),
16 languages by voice (Polish and English included), Stellon Labs Community License. It
clones the voice of a reference recording with its transcript; without a recording,
`voice.parameters["voice"]` names one of its 115 built-in voices.

Status: run on CUDA (RTX 5090, bfloat16), Polish and English: the 374 takes in batches of 16 in
169 s (0.41 s per take after a first call of 22 s with the load), none failed or reached the
token budget, 7.9 GB of GPU memory. Word error rate 3.3% on the 136 English takes and 5.5% on
the 238 Polish ones. The package's Torch engine speaks one chunk of text per call. Its vLLM
engine samples every row in Python, 580 tokens a second for 8 rows or 32, starts in 35 s to
3 minutes and holds 10.8 GB, so the adapter runs the language model's steps itself (`Steps`):
the chunks of a batch, up to 16 at once, 9 ms a step. The decoder takes 0.14 s per chunk, one
at a time.
"""

from functools import cache
from pathlib import Path

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import take

MODEL_ID = "KittenML/kitten-tts-2"
MODEL_REVISION = "c93cb7c271baa51d9ae8204d5277988906f235a2"
WEIGHTS = "lm/model-ternary.safetensors"
FILES = ["config.json", "lm/*.json", "lm/*.txt", WEIGHTS, "voices/*", "speaker/*"]
VOICES = {"en": "Bruno", "pl": "PolishNewsAnchor"}
# Chunks generated together.
ROWS = 16
# Positions by which the attention cache grows.
WINDOW = 512
# Steps between two looks at which rows have ended.
CHECK = 16
# Ended rows that are worth recording the step again without them.
DROP = 8


@cache
def load_kittentts2(model_id, revision, checkpoint):
    """The model with the package's Torch engine: the language model in bfloat16."""
    import os

    from huggingface_hub import snapshot_download
    from kittenml import KittenTTS
    from kittenml.kittentts2 import text

    # The package rewrites an English text into its spoken form in Python, 0.1 to 0.4 s a text.
    text.normalize_text = cache(text.normalize_text)
    path = snapshot_download(model_id, revision=revision, allow_patterns=FILES)
    if checkpoint is not None:
        import tempfile

        # The package loads a directory: the published one, with the checkpoint as its weights file.
        published, path = Path(path), Path(tempfile.mkdtemp())
        (path / "lm").mkdir()
        for file in [*published.iterdir(), *(published / "lm").iterdir()]:
            if file.name != "lm":
                os.symlink(file, path / file.relative_to(published))
        (path / WEIGHTS).unlink()
        os.symlink(checkpoint, path / WEIGHTS)
    return KittenTTS(str(path))


def batch_kittentts2(spec, requests):
    """One audio per request, or the exception that take failed with. The package cuts a text
    into chunks and asks its language model for one chunk at a time. Here every take runs
    through it with a language model that only collects the chunks; they are then generated
    together, up to `ROWS` at once, each take sampling from its own seed, and decoded and
    joined as the package does. A chunk that reaches its token budget fails its take."""
    import torch
    from kittenml.kittentts2.prompt import build_generation_prompt

    model = load_kittentts2(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(preset="stable", max_new_tokens=1000)
    settings.update(spec.get("inference", {}))
    requests = list(requests)
    outputs, rows, tokens, joins, sampling = [None] * len(requests), [], {}, {}, {}

    def collect(reference, chunk, preset, budget, use_reference_prompt, emotion_ids, advanced):
        prompt = build_generation_prompt(
            model.token_map,
            model.tokenizer.encode(chunk, add_special_tokens=False),
            reference_prefix=reference["prefix"] if use_reference_prompt else None,
            emotion_ids=emotion_ids,
        )
        sampling.update(
            {name: preset.get(name) for name in ("temperature", "top_k", "top_p", "min_p")},
            **{name: advanced[name] for name in PENALTIES},
        )
        mine.append((len(chunk), prompt, reference["embedding"], budget))
        joins[at] = reference["conditioning"], advanced["chunk_gap_s"]
        # Without tokens a chunk decodes to nothing: this pass makes no audio.
        return []

    model._generate_tokens = collect
    try:
        for at, request in enumerate(requests):
            mine = []
            reference = request.voice.reference_audio
            if reference is None:
                speaker = dict(voice=request.voice.parameters.get("voice", VOICES[request.language]))
            else:
                speaker = dict(reference=str(reference), reference_text=request.voice.reference_text)
            try:
                chunks = model.generate_stream(
                    text=request.text, normalize=request.language == "en", **speaker, **settings
                )
                for _ in chunks:
                    pass
                uniform = torch.rand(
                    (len(mine), settings["max_new_tokens"]),
                    dtype=torch.float64,
                    device=model.device,
                    generator=torch.Generator(model.device).manual_seed(request.seed),
                )
            except Exception as error:
                outputs[at] = _failure(error)
                continue
            rows += [(at, chunk, *row, uniform[chunk]) for chunk, row in enumerate(mine)]
            tokens[at] = [None] * len(mine)
    finally:
        del model._generate_tokens
    # A group runs until its longest chunk ends: the longest chunks run together, and the group
    # that is not full holds the shortest.
    rows.sort(key=lambda row: -row[2])
    for group in (rows[at : at + ROWS] for at in range(0, len(rows), ROWS)):
        try:
            with torch.inference_mode():
                generated = _generate(
                    model.model,
                    model.token_map,
                    [prompt for _, _, _, prompt, _, _, _ in group],
                    [speaker for _, _, _, _, speaker, _, _ in group],
                    [budget for _, _, _, _, _, budget, _ in group],
                    torch.stack([draws for _, _, _, _, _, _, draws in group]),
                    **sampling,
                )
            for (at, chunk, *_), row in zip(group, generated, strict=True):
                tokens[at][chunk] = row
        except Exception as error:
            for at, *_ in group:
                outputs[at] = _failure(error)
    for at, mine in tokens.items():
        if outputs[at] is not None:
            continue
        try:
            audio, capped = (), None in mine
            if mine and not capped:
                conditioning, gap = joins[at]
                audio = model._join([model.codec.decode(conditioning, chunk) for chunk in mine], gap)
            outputs[at] = take("KittenTTS 2", audio, model.sample_rate, capped=capped)
        except Exception as error:
            outputs[at] = _failure(error)
    return outputs


# The package's `advanced=` options that steer sampling.
PENALTIES = ("repetition_penalty", "repetition_window", "token_run_penalty", "token_run_grace")


def _failure(error):
    """The failure of one take. A failure of the device is raised: every later call in this
    process fails too."""
    if "cuda" in str(error).lower():
        raise error
    return error


def _rotate(x, cos, sin):
    """`x`, [..., head size], with the rotary embedding of its position."""
    import torch

    half = x.shape[-1] // 2
    return x * cos + torch.cat([-x[..., half:], x[..., :half]], dim=-1) * sin


def _generate(llm, token_map, prompts, speakers, budgets, uniform, **sampling):
    """The codec tokens that follow each prompt up to the end of its speech, or None for a
    prompt that reaches its budget of tokens without one. Row r draws step s from
    `uniform[r, s]`."""
    steps = Steps(llm, token_map, prompts, speakers, uniform, **sampling)
    low, high = token_map.audio_id_base, token_map.audio_id_end
    # The rows in the batch, and those of them not yet ended.
    rows = list(range(len(prompts)))
    running = set(rows)
    generated = [None] * len(prompts)
    while running:
        for _ in range(CHECK):
            steps.step()
        # Reading who has ended waits for the device, so the steps between two readings queue up.
        ended = steps.ended.tolist()
        for at, row in enumerate(rows):
            if row in running and (ended[at] or steps.clock >= budgets[row]):
                running.remove(row)
                made = steps.tokens[at, : min(steps.clock, budgets[row])].tolist()
                end = next((step for step, token in enumerate(made) if token in steps.ends), None)
                if end is not None:
                    generated[row] = [token - low for token in made[:end] if low <= token < high]
        if running and len(rows) - len(running) >= DROP:
            steps.keep([row in running for row in rows])
            rows = [row for row in rows if row in running]
    return generated


class Steps:
    """One token for every row per step: the Qwen3's forward and the package's sampling (its
    penalty on a codec token held too long, its repetition penalty over the last generated
    tokens, temperature, top-k, top-p, min-p) as one CUDA graph. `generate` grows its
    attention cache by slicing, which a graph cannot replay. Here the cache has a fixed width,
    grown `WINDOW` positions at a time, laid out as [rows, key heads, positions, head size];
    the prompts end at the same position, the position is a tensor, and the positions after it
    and before a row's prompt are masked. The graph is recorded again when the width or the
    batch changes. A row's prompt starts with its speaker, projected, in place of a token."""

    def __init__(
        self,
        llm,
        token_map,
        prompts,
        speakers,
        uniform,
        temperature,
        top_k,
        top_p,
        min_p,
        repetition_penalty,
        repetition_window,
        token_run_penalty,
        token_run_grace,
    ):
        import torch

        core, config, device = llm.model, llm.config, llm.device
        self.llm, self.uniform = llm, uniform
        self.temperature, self.top_p, self.min_p = temperature, top_p, min_p or 0.0
        self.top_k = min(top_k or config.vocab_size, config.vocab_size)
        self.penalty, self.run_penalty, self.grace = (
            repetition_penalty,
            token_run_penalty or 0.0,
            token_run_grace,
        )
        self.low, self.high = token_map.audio_id_base, token_map.audio_id_end
        self.ends = (token_map.speech_end_id, token_map.stop_id)
        # The repetition penalty leaves the end tokens as they are.
        self.exempt = torch.tensor(self.ends, device=device)
        sizes = [len(prompt) for prompt in prompts]
        # A step reads the token at `base + clock`: first each prompt's last token.
        self.base, self.clock = max(sizes) - 1, 0
        self.time = torch.zeros(1, dtype=torch.long, device=device)
        self.starts = torch.tensor([self.base + 1 - size for size in sizes], device=device)
        self.ids = torch.tensor([prompt[-1] for prompt in prompts], device=device)
        # How many times in a row each row's sequence ends with `ids`.
        self.run = torch.ones(len(prompts), dtype=torch.long, device=device)
        # The tokens the repetition penalty looks at: the last `repetition_window` generated
        # ones, or without a window the prompt and all of them. An end token fills the rest.
        if repetition_window:
            seen = [[self.ends[0]] * repetition_window for _ in prompts]
        else:
            width = max(sizes) + uniform.shape[1] + CHECK
            seen = [
                [self.ends[0]] * (width - size) + list(prompt)
                for prompt, size in zip(prompts, sizes, strict=True)
            ]
        self.seen = torch.tensor(seen, device=device)
        self.tokens = torch.zeros((len(prompts), uniform.shape[1] + CHECK), dtype=torch.long, device=device)
        self.ended = torch.zeros(len(prompts), dtype=torch.bool, device=device)
        shape = len(prompts), config.num_key_value_heads, self.base, config.head_dim
        self.keys = [torch.zeros(shape, dtype=llm.dtype, device=device) for _ in core.layers]
        self.values = [torch.zeros(shape, dtype=llm.dtype, device=device) for _ in core.layers]
        self.graph = None
        self._fit()
        made = []
        hooks = [
            module.register_forward_hook(lambda module, inputs, output: made.append(output))
            for layer in core.layers
            for module in (layer.self_attn.k_norm, layer.self_attn.v_proj)
        ]
        try:
            rows = zip(prompts, speakers, self.starts.tolist(), strict=True)
            for row, (prompt, speaker, start) in enumerate(rows):
                made.clear()
                embedded = core.embed_tokens(torch.tensor(prompt[:-1], device=device))
                embedded[0] = llm.spk_proj(speaker.to(embedded.dtype))[0]
                positions = torch.arange(start, self.base, device=device)
                core(inputs_embeds=embedded[None], position_ids=positions[None], use_cache=False)
                for layer in range(len(core.layers)):
                    key, value = made[2 * layer :][:2]
                    self.keys[layer][row, :, start : self.base] = _rotate(
                        key[0].transpose(0, 1), self.cos[start : self.base], self.sin[start : self.base]
                    )
                    self.values[layer][row, :, start : self.base] = value.view(-1, *shape[1::2]).transpose(
                        0, 1
                    )
        finally:
            for hook in hooks:
                hook.remove()

    def _fit(self, keep=None):
        """The cache of the rows kept, wide enough for the next step."""
        import torch

        width = ((self.base + self.clock) // WINDOW + 1) * WINDOW
        for memories in (self.keys, self.values):
            for layer, memory in enumerate(memories):
                if keep is not None:
                    memory = memory[keep]
                # Zeros: a masked position's weight is 0, and 0 times an unwritten NaN is not.
                wider = memory.new_zeros(*memory.shape[:2], width, memory.shape[3])
                wider[:, :, : memory.shape[2]] = memory
                memories[layer] = wider
                if self.llm.device.type == "cuda":
                    # PyTorch keeps the memory of the narrower one for tensors of its size.
                    torch.cuda.empty_cache()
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
        self.starts, self.ids, self.run, self.seen = (
            state[rows] for state in (self.starts, self.ids, self.run, self.seen)
        )
        self.tokens, self.ended, self.uniform = self.tokens[rows], self.ended[rows], self.uniform[rows]
        self._fit(rows)

    def step(self):
        """Samples every row's next token into `tokens[:, clock]`."""
        import torch

        if self.base + self.clock == self.keys[0].shape[2]:
            self._fit()
        if self.ids.device.type != "cuda":
            token = self._step()
        else:
            if self.graph is None:
                # Run once outside the graph: a step run again writes what it wrote.
                self._step()
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self.token = self._step()
            self.graph.replay()
            token = self.token
        # What the next step reads; a step run again must find it unchanged, so it is written here.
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
        mask = torch.where((positions >= self.starts[:, None]) & (positions <= position), 0.0, -torch.inf)
        mask = mask[:, None, :, None]
        cos, sin = self.cos.index_select(0, position), self.sin.index_select(0, position)
        for layer, keys, values in zip(core.layers, self.keys, self.values, strict=True):
            attention = layer.self_attn
            key_heads, size = keys.shape[1], keys.shape[3]
            hidden = layer.input_layernorm(x)
            # A key head serves `heads // key_heads` query heads in a row.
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
        # The package's processors, in its order. A codec token that ended the sequence
        # `token_run_grace` times in a row or more is pushed down, more each time.
        held = (self.ids >= self.low) & (self.ids < self.high) & (self.run >= self.grace)
        push = torch.where(held, (self.run - self.grace + 1) * self.run_penalty, 0.0)
        logits.scatter_add_(1, self.ids[:, None], -push[:, None].to(logits.dtype))
        seen, ends = logits.gather(1, self.seen), logits.index_select(1, self.exempt)
        logits.scatter_(1, self.seen, torch.where(seen < 0, seen * self.penalty, seen / self.penalty))
        logits.index_copy_(1, self.exempt, ends)
        top, ids = (logits / self.temperature).topk(self.top_k)
        tail = top.softmax(-1).flip(-1).cumsum(-1).flip(-1)
        top[:, 1:] = top[:, 1:].masked_fill(tail[:, 1:] <= 1 - self.top_p, -torch.inf)
        likely = top.softmax(-1)
        top[:, 1:] = top[:, 1:].masked_fill(likely[:, 1:] < self.min_p * likely[:, :1], -torch.inf)
        cumulative = top.softmax(-1).double().cumsum(-1)
        draw = self.uniform.index_select(1, self.time.clamp(max=self.uniform.shape[1] - 1))
        target = draw * cumulative[:, -1:]
        # The tokens kept are the first of `top`; rounding must not pick one after them.
        last = (top > -torch.inf).sum(-1, keepdim=True) - 1
        token = ids.gather(1, torch.searchsorted(cumulative, target, right=True).minimum(last))
        self.tokens.index_copy_(1, self.time, token)
        for end in self.ends:
            self.ended |= token[:, 0] == end
        return token[:, 0]


def synthesize_kittentts2(spec, request):
    (audio,) = batch_kittentts2(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_kittentts2.batch = batch_kittentts2
