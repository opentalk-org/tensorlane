"""Chatterbox: Resemble AI's 1.2B token-to-speech model with its 23-language T3 (Polish and
English included), MIT, clones the voice of a reference recording (no transcript used).

Status: run on CUDA, Polish and English, beside another job on the same GPU: the 374 takes
in batches of 16 in 326 s, 29 s of it the first call (the load and 16 takes), none failed;
10 GB of GPU memory. Word error rate 1.1% on the 136 English takes and 6.8% on the 238 Polish
ones (2.0% without the numbers and dates that the recognizer writes as digits). `generate`
takes one text at 23 ms a speech token, so the adapter runs T3's decoding loop over
upstream's modules for up to 16 takes at once, a step as one CUDA graph (`Steps`): 7 to 10 ms
for 16 takes over a cache of 512 positions. The decoder then takes 0.45 s per take, 0.39 s
of it the 10 steps of the flow, one take at a time.
"""

from functools import cache

from examples.speech.models.checkpoints import checkpoint_file
from examples.speech.models.takes import seed_torch, take

MODEL_ID = "ResembleAI/chatterbox"
MODEL_REVISION = "5bb1f6ee58e50c3b8d408bc82a6d3740c2db6e18"
WEIGHTS = "t3_mtl23ls_v2.safetensors"
FILES = ["ve.pt", WEIGHTS, "s3gen.pt", "grapheme_mtl_merged_expanded_v1.json", "conds.pt", "Cangjie5_TC.json"]
# `generate` stops T3 at 1000 speech tokens of 40 ms without saying so.
TOKEN_CAP = 1000
# Takes T3 decodes together, each as a pair of rows for guidance.
ROWS = 16
# Positions by which the attention cache grows.
WINDOW = 256
# Cache positions of the takes decoded together, 0.5 MB each: 4 GB.
POSITIONS = ROWS * 2 * WINDOW
# Speech tokens a take is expected to speak at most per character of its text, which sets
# how many takes of long texts decode together. A take that speaks more widens the cache.
TOKENS_PER_CHARACTER = 2
# Steps between two looks at which takes have ended.
CHECK = 8


@cache
def load_chatterbox(model_id, revision, checkpoint):
    import torch
    from chatterbox.mtl_tts import ChatterboxMultilingualTTS
    from huggingface_hub import snapshot_download

    device = "cuda" if torch.cuda.is_available() else "cpu"
    path = snapshot_download(model_id, revision=revision, allow_patterns=FILES)
    model = ChatterboxMultilingualTTS.from_local(path, device, t3_model=WEIGHTS)
    if checkpoint is not None:
        from safetensors.torch import load_file

        model.t3.load_state_dict(load_file(checkpoint))
    return model, model.conds


@cache
def conditionals(model, reference, exaggeration):
    """What the model keeps of one reference recording: `generate` encodes it again at every call."""
    model.prepare_conditionals(reference, exaggeration=exaggeration)
    return model.conds


def batch_chatterbox(spec, requests):
    """One audio per request, or the exception that take failed with. T3 decodes the speech
    tokens of `ROWS` takes together, each take sampling from its own seed; the decoder then
    turns each take's tokens into audio."""
    import torch

    model, built_in = load_chatterbox(spec["model_id"], spec["revision"], checkpoint_file(spec))
    settings = dict(
        exaggeration=0.5, cfg_weight=0.5, temperature=0.8, repetition_penalty=1.2, min_p=0.05, top_p=1.0
    )
    settings.update(spec.get("inference", {}))
    exaggeration = settings.pop("exaggeration")
    requests = list(requests)
    outputs, prompts = [None] * len(requests), {}
    for at, request in enumerate(requests):
        reference = request.voice.reference_audio
        try:
            if reference is not None:
                voice = conditionals(model, str(reference), exaggeration)
            elif built_in is None:
                raise ValueError("Chatterbox has no built-in voice: the take needs a reference recording")
            else:
                voice = _with_exaggeration(model, built_in, exaggeration)
            prompts[at] = voice, _prompt(model, voice, request.text, request.language, settings["cfg_weight"])
        except Exception as error:
            outputs[at] = _failure(error)
    # Texts of similar length decode together: a group stops when its longest take does.
    rows = sorted(prompts, key=lambda at: len(requests[at].text))
    sizes = {
        at: prompts[at][1].shape[1] + min(TOKEN_CAP, TOKENS_PER_CHARACTER * len(requests[at].text))
        for at in rows
    }
    tokens = []
    for group in _groups(rows, sizes):
        tokens += _speech_tokens(
            model, [prompts[at][1] for at in group], [requests[at].seed for at in group], **settings
        )
        # The device gets back the group's cache, which the next group's, of another shape, does not fit in.
        torch.cuda.empty_cache()
    for at, speech in zip(rows, tokens, strict=True):
        try:
            if speech is None:
                outputs[at] = take("Chatterbox", (), model.sr, capped=True)
            else:
                outputs[at] = take(
                    "Chatterbox", _audio(model, prompts[at][0], speech, requests[at].seed), model.sr
                )
        except Exception as error:
            outputs[at] = _failure(error)
    return outputs


def _failure(error):
    """The failure of one take. A failure of the device is raised: every later call in this
    process fails too."""
    if "cuda" in str(error).lower():
        raise error
    return error


def _with_exaggeration(model, voice, exaggeration):
    """The built-in voice at this exaggeration, as `generate` sets it."""
    if float(voice.t3.emotion_adv[0, 0, 0]) == float(exaggeration):
        return voice
    import torch
    from chatterbox.models.t3.modules.cond_enc import T3Cond

    t3 = T3Cond(
        speaker_emb=voice.t3.speaker_emb,
        cond_prompt_speech_tokens=voice.t3.cond_prompt_speech_tokens,
        emotion_adv=exaggeration * torch.ones(1, 1, 1),
    ).to(device=model.device)
    return type(voice)(t3, voice.gen)


def _prompt(model, voice, text, language, cfg_weight):
    """What T3 reads before a take's first speech token, as `generate` and `T3.inference`
    build it: one row with the text and one without, for guidance."""
    import torch
    from chatterbox.mtl_tts import SUPPORTED_LANGUAGES, punc_norm

    if language.lower() not in SUPPORTED_LANGUAGES:
        raise ValueError(f"Unsupported language_id '{language}'")
    t3 = model.t3
    with torch.inference_mode():
        text_tokens = model.tokenizer.text_to_tokens(punc_norm(text), language_id=language.lower())
        text_tokens = torch.cat([text_tokens, text_tokens], dim=0).to(model.device, torch.long)
        text_tokens = torch.nn.functional.pad(text_tokens, (1, 0), value=t3.hp.start_text_token)
        text_tokens = torch.nn.functional.pad(text_tokens, (0, 1), value=t3.hp.stop_text_token)
        start = t3.hp.start_speech_token * torch.ones_like(text_tokens[:, :1])
        embeds, _ = t3.prepare_input_embeds(
            t3_cond=voice.t3, text_tokens=text_tokens, speech_tokens=start, cfg_weight=cfg_weight
        )
        first = t3.speech_emb(start[:1]) + t3.speech_pos_emb.get_fixed_embedding(0)
        return torch.cat([embeds, first.expand(2, -1, -1)], dim=1)


def _width(position):
    """The width of an attention cache that holds `position`."""
    return (position // WINDOW + 1) * WINDOW


def _groups(rows, sizes):
    """`rows` in groups of up to `ROWS` takes decoded together, whose cache is expected to
    hold `POSITIONS` at most, or one take. `sizes` is how many positions each take is
    expected to need."""
    group = []
    for at in rows:
        width = _width(max(sizes[other] for other in [*group, at]))
        if len(group) == ROWS or (group and width * (len(group) + 1) > POSITIONS):
            yield group
            group = []
        group.append(at)
    if group:
        yield group


def _speech_tokens(model, prompts, seeds, temperature, cfg_weight, repetition_penalty, min_p, top_p):
    """`T3.inference` for several takes at once: per take its speech tokens with the stop
    token, or None when it reached `TOKEN_CAP` without it. `T3.inference` takes one text, at
    23 ms a token on an RTX 5090. Here each take attends to its own prompt only and draws
    its tokens with the uniform numbers of its own seed, whatever batch it is in."""
    import torch

    t3, device = model.t3, model.device
    with torch.inference_mode():
        uniform = torch.stack(
            [
                torch.rand(TOKEN_CAP, generator=torch.Generator(device).manual_seed(seed), device=device)
                for seed in seeds
            ]
        ).double()
        steps = Steps(t3, prompts, uniform, temperature, cfg_weight, repetition_penalty, min_p, top_p)
        tokens = [None] * len(prompts)
        # The takes in the batch: an ended one stays until the cache grows.
        rows = list(range(len(prompts)))
        for step in range(TOKEN_CAP):
            # Reading who has ended waits for the device, so the steps between two readings queue up.
            if step and (step % CHECK == 0 or steps.full):
                keep = [not done for done in steps.ended.tolist()]
                if not any(keep):
                    break
                # A cache that grows is copied anyway, so it leaves the ended takes behind.
                if steps.full and not all(keep):
                    for at, row, kept in zip(rows, steps.tokens.cpu(), keep, strict=True):
                        if not kept:
                            tokens[at] = _until_stop(row, t3.hp.stop_speech_token)
                    rows = [at for at, kept in zip(rows, keep, strict=True) if kept]
                    steps.keep(keep)
            steps.step()
        for at, row in zip(rows, steps.tokens.cpu(), strict=True):
            tokens[at] = _until_stop(row, t3.hp.stop_speech_token)
        return tokens


def _until_stop(tokens, stop):
    """A take's tokens up to its stop token and with it, or None when it has none."""
    stops = (tokens == stop).nonzero()
    return tokens[: int(stops[0]) + 1] if len(stops) else None


class Steps:
    """One speech token for every take per step: T3's forward of the take's two rows, with
    and without its text, and the sampling of `T3.inference`, as one CUDA graph.
    `T3.inference` grows its attention cache by a position per token, which a graph cannot
    replay. Here the cache has a fixed width, grown `WINDOW` positions at a time, laid out
    as [rows, heads, positions, head size]; the prompts end at the same position, the
    position is a tensor, and the positions after it and before a take's prompt are masked.
    The graph is recorded again when the width or the batch changes."""

    def __init__(self, t3, prompts, uniform, temperature, cfg_weight, repetition_penalty, min_p, top_p):
        import torch
        from transformers.generation.logits_process import (
            MinPLogitsWarper,
            RepetitionPenaltyLogitsProcessor,
            TopPLogitsWarper,
        )

        core, device = t3.tfmr, uniform.device
        self.t3, self.uniform = t3, uniform
        self.temperature, self.cfg_weight = temperature, cfg_weight
        self.penalty = RepetitionPenaltyLogitsProcessor(penalty=float(repetition_penalty))
        self.least, self.nucleus = MinPLogitsWarper(min_p=min_p), TopPLogitsWarper(top_p=top_p)
        sizes = [prompt.shape[1] for prompt in prompts]
        # A step reads the embedding at `base + clock`: first each prompt's last, the start token.
        self.base, self.clock = max(sizes) - 1, 0
        self.time = torch.zeros(1, dtype=torch.long, device=device)
        # Rows 2n and 2n + 1 are take n with and without its text.
        self.starts = torch.tensor([self.base + 1 - size for size in sizes for _ in range(2)], device=device)
        self.read = torch.cat([prompt[:, -1] for prompt in prompts])
        # The tokens the repetition penalty looks at: the start token, then those drawn.
        self.history = torch.full((len(prompts), 1 + TOKEN_CAP), t3.hp.start_speech_token, device=device)
        self.tokens = torch.zeros((len(prompts), TOKEN_CAP), dtype=torch.long, device=device)
        self.ended = torch.zeros(len(prompts), dtype=torch.bool, device=device)
        attention = core.layers[0].self_attn
        heads, head = attention.k_proj.out_features // attention.head_dim, attention.head_dim
        # Zeros: a masked position's weight is 0, and 0 times an unwritten NaN is not.
        shape = 2 * len(prompts), heads, _width(self.base), head
        self.keys = [self.read.new_zeros(shape) for _ in core.layers]
        self.values = [self.read.new_zeros(shape) for _ in core.layers]
        self._turns()
        made = []
        hooks = [
            projection.register_forward_hook(lambda module, inputs, output: made.append(output))
            for layer in core.layers
            for projection in (layer.self_attn.k_proj, layer.self_attn.v_proj)
        ]
        try:
            for take, (prompt, size) in enumerate(zip(prompts, sizes, strict=True)):
                made.clear()
                start = self.base + 1 - size
                core(
                    inputs_embeds=prompt[:, :-1],
                    position_ids=torch.arange(start, self.base, device=device)[None],
                    use_cache=False,
                )
                for layer in range(len(core.layers)):
                    key, value = (
                        memory.view(2, size - 1, heads, head).transpose(1, 2)
                        for memory in made[2 * layer :][:2]
                    )
                    self.keys[layer][2 * take : 2 * take + 2, :, start : self.base] = _rotate(
                        key, self.cos[start : self.base], self.sin[start : self.base]
                    )
                    self.values[layer][2 * take : 2 * take + 2, :, start : self.base] = value
        finally:
            for hook in hooks:
                hook.remove()

    def _turns(self):
        """The rotary embedding of every position of the cache; the step is recorded for its width."""
        import torch

        positions = torch.arange(self.keys[0].shape[2], device=self.read.device)
        cos, sin = self.t3.tfmr.rotary_emb(self.read, positions[None])
        self.cos, self.sin = cos[0], sin[0]
        self.graph = None

    def _fit(self, keep=None):
        """The cache of the rows kept, wide enough for the next step."""
        import torch

        width = _width(self.base + self.clock)
        for memories in (self.keys, self.values):
            for layer, memory in enumerate(memories):
                if keep is not None:
                    memory = memory[keep]
                wider = memory.new_zeros(*memory.shape[:2], width, memory.shape[3])
                wider[:, :, : memory.shape[2]] = memory
                memories[layer] = wider
                del memory
                # The device gets back the narrower layer, which no wider one fits in.
                torch.cuda.empty_cache()
        self._turns()

    @property
    def full(self):
        """Whether the next step widens the cache."""
        return self.base + self.clock == self.keys[0].shape[2]

    def keep(self, takes):
        """Drops the takes that `takes` marks False."""
        import torch

        takes = torch.tensor(takes, device=self.read.device)
        rows = takes.repeat_interleave(2)
        self.starts, self.read = self.starts[rows], self.read[rows]
        self.history, self.tokens = self.history[takes], self.tokens[takes]
        self.ended, self.uniform = self.ended[takes], self.uniform[takes]
        self._fit(rows)

    def step(self):
        """Draws every take's next token into `tokens[:, clock]`."""
        import torch

        if self.full:
            self._fit()
        if self.read.device.type != "cuda":
            embedding = self._step()
        else:
            if self.graph is None:
                # Run once outside the graph: a step run again writes what it wrote.
                self._step()
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self.embedding = self._step()
            self.graph.replay()
            embedding = self.embedding
        self.read.copy_(embedding)
        self.time += 1
        self.clock += 1

    def _step(self):
        """Returns what the next step reads: the embedding of the token drawn, on both rows of its take."""
        import torch

        t3, core = self.t3, self.t3.tfmr
        position = self.time + self.base
        x = self.read[:, None]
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
        # The guidance and the processors of `T3.inference`, in its order.
        logits = t3.speech_head(core.norm(x))[:, 0]
        logits = logits[0::2] + self.cfg_weight * (logits[0::2] - logits[1::2])
        logits = self.penalty(self.history, logits)
        if self.temperature != 1.0:
            logits = logits / self.temperature
        logits = self.nucleus(None, self.least(None, logits))
        # Float64 keeps the scaled uniform number below the total, so a token of probability 0 is never drawn.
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
    """`x`, [..., head size], with the rotary embedding of its position."""
    import torch

    half = x.shape[-1] // 2
    return x * cos + torch.cat([-x[..., half:], x[..., :half]], dim=-1) * sin


def _audio(model, voice, speech, seed):
    """The audio of one take's speech tokens, as `generate` makes it: the decoder's steps from
    the take's seed, without the last token's 40 ms, then the watermark."""
    import torch
    from chatterbox.models.s3gen import S3GEN_SR
    from chatterbox.models.s3tokenizer import S3_TOKEN_RATE, drop_invalid_tokens

    seed_torch(seed)
    with torch.inference_mode():
        speech = drop_invalid_tokens(speech).to(model.device)
        wav, _ = model.s3gen.inference(speech_tokens=speech, ref_dict=voice.gen)
        wav = wav.squeeze(0).detach().cpu().numpy()
        wav = wav[: max(1, len(speech) - 1) * (S3GEN_SR // S3_TOKEN_RATE)]
        return model.watermarker.apply_watermark(wav, sample_rate=model.sr)


def synthesize_chatterbox(spec, request):
    (audio,) = batch_chatterbox(spec, [request])
    if isinstance(audio, Exception):
        raise audio
    return audio


synthesize_chatterbox.batch = batch_chatterbox
