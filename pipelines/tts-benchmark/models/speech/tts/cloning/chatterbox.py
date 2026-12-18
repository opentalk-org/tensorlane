"""Chatterbox: Resemble AI's 1.2B token-to-speech model with its 23-language T3 (Polish and
English included), MIT, clones the voice of a reference recording (no transcript used).

Runs T3's decoding loop over upstream's modules with batched KV cache and optional CUDA graph
capture (`Steps`), sized dynamically to the incoming batch. Each take attends to
its own prompt only and draws from its own per-row RNG seed.
"""

from pathlib import Path

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    Precision,
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..multimodal.audio8_fast import _maybe_quantize_int8
from .chatterbox_audio import conditions, enroll, synthesize

WEIGHTS = "t3_mtl23ls_v2.safetensors"
# Positions by which the attention cache grows.
WINDOW = 256
# Steps between two looks at which takes have ended.
CHECK = 8
MAX_COND_CACHE = 64
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "int8", "fp32")


def _move_conds(conds, device):
    """Move Chatterbox Conditionals (t3 + gen dicts) to `device` without mutating the source."""
    from dataclasses import replace

    import torch

    t3 = replace(conds.t3).to(device=device)
    gen = {k: (v.to(device=device) if isinstance(v, torch.Tensor) else v) for k, v in conds.gen.items()}
    return type(conds)(t3, gen)


class Chatterbox:
    """Stateful Chatterbox Multilingual op with batched T3 KV-cache engine and CPU-offloaded
    reference conditionals cache."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Precision = "bf16",
        exaggeration: float = 0.5,
        cfg_weight: float = 0.5,
        temperature: float = 0.8,
        repetition_penalty: float = 1.2,
        min_p: float = 0.05,
        top_p: float = 1.0,
        max_new_tokens: int = 1000,
        compile_step: bool = False,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"Chatterbox does not support precision {precision!r}; "
                f"expected one of {_SUPPORTED_PRECISIONS}"
            )
        if temperature <= 0:
            raise ValueError(f"temperature must be positive, got {temperature}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: Precision = precision
        self.exaggeration = exaggeration
        self.cfg_weight = cfg_weight
        self.temperature = temperature
        self.repetition_penalty = repetition_penalty
        self.min_p = min_p
        self.top_p = top_p
        self.max_new_tokens = max_new_tokens
        self.compile_step = compile_step
        self.model = None
        self._device = None
        self._built_in = None
        self._cond_cache: RefCache[object] = RefCache(max_entries=MAX_COND_CACHE)

    def _load(self) -> None:
        from chatterbox.mtl_tts import ChatterboxMultilingualTTS

        device, dtype = resolve_device_dtype(self.precision)
        model = ChatterboxMultilingualTTS.from_local(str(self.model_dir), str(device), t3_model=WEIGHTS)
        if self.checkpoint is not None:
            from safetensors.torch import load_file

            model.t3.load_state_dict(load_file(str(self.checkpoint)))
        model.t3.to(dtype=dtype).eval()
        _maybe_quantize_int8(model.t3, self.precision)
        self._device = device
        self._dtype = dtype
        self._built_in = _move_conds(model.conds, "cpu") if model.conds is not None else None
        self.model = model

    def _conditionals(self, references):

        value = getattr(self, "exaggeration", 0.5)
        fresh = iter(
            self._cond_cache.get_many(
                [x for x in references if x],
                lambda batch: enroll(self.model, batch, value),
            )
        )
        voices = []
        for ref in references:
            cond = next(fresh) if ref else self._built_in
            if cond is None:
                raise ValueError("Chatterbox requires a reference when no default voice is loaded")
            voice = _move_conds(cond, self.model.device)
            voices.append(_with_exaggeration(self.model, voice, value) if not ref else voice)
        return voices

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(reference_audio) == len(seed)):
            raise ValueError(
                f"Mismatched batch lengths: text={len(text)}, language={len(language)}, "
                f"reference_audio={len(reference_audio)}, seed={len(seed)}"
            )
        if not text:
            return []
        if self.model is None:
            self._load()

        model = self.model
        n = len(text)
        outputs: list[bytes | None] = [None] * n

        with gpu_inference_guard(self._device), autocast_ctx(self._device, self._dtype):
            voices = self._conditionals(reference_audio)
            context = conditions(model.t3, voices)
            prompts = [_prompt(model, context[i], text[i], language[i], self.cfg_weight) for i in range(n)]
            # Sort by text length to minimize wasted decode steps, then restore original order.
            ordered = sorted(range(n), key=lambda i: len(text[i]))
            tokens = _speech_tokens(
                model,
                [prompts[i] for i in ordered],
                [seed[i] for i in ordered],
                max_new_tokens=self.max_new_tokens,
                temperature=self.temperature,
                cfg_weight=self.cfg_weight,
                repetition_penalty=self.repetition_penalty,
                min_p=self.min_p,
                top_p=self.top_p,
                use_cuda_graph=self.compile_step,
            )
            if any(row is None for row in tokens):
                raise GenerationLimitError("Chatterbox reached its generation limit")
            waves = synthesize(model, [voices[i] for i in ordered], tokens, [seed[i] for i in ordered])
            for i, wave in zip(ordered, waves, strict=True):
                outputs[i] = encode_wav_bytes(wave, int(model.sr))
        return [out for out in outputs if out is not None]


def _with_exaggeration(model, voice, exaggeration: float):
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


def _prompt(model, voice, text: str, language: str, cfg_weight: float):
    """What T3 reads before a take's first speech token: one row with the text and one without."""
    import torch
    from chatterbox.mtl_tts import SUPPORTED_LANGUAGES, punc_norm

    if language.lower() not in SUPPORTED_LANGUAGES:
        raise ValueError(f"Unsupported language_id '{language}'")
    t3 = model.t3
    dtype = t3.speech_emb.weight.dtype
    text_tokens = model.tokenizer.text_to_tokens(punc_norm(text), language_id=language.lower())
    text_tokens = torch.cat([text_tokens, text_tokens], dim=0).to(model.device, torch.long)
    text_tokens = torch.nn.functional.pad(text_tokens, (1, 0), value=t3.hp.start_text_token)
    text_tokens = torch.nn.functional.pad(text_tokens, (0, 1), value=t3.hp.stop_text_token)
    start = t3.hp.start_speech_token * torch.ones_like(text_tokens[:, :1])
    words = t3.text_emb(text_tokens)
    if cfg_weight > 0:
        words[1].zero_()
    bos = t3.speech_emb(start)
    if t3.hp.input_pos_emb == "learned":
        words += t3.text_pos_emb(text_tokens)
        bos += t3.speech_pos_emb(start)
    embeds = torch.cat([voice[None].expand(2, -1, -1), words, bos], dim=1)
    first = t3.speech_emb(start[:1]) + t3.speech_pos_emb.get_fixed_embedding(0)
    return torch.cat([embeds, first.expand(2, -1, -1)], dim=1).to(dtype=dtype)


def _width(position: int) -> int:
    """The width of an attention cache that holds `position`."""
    return (position // WINDOW + 1) * WINDOW


def _speech_tokens(
    model,
    prompts,
    seeds: list[int],
    max_new_tokens: int,
    temperature: float,
    cfg_weight: float,
    repetition_penalty: float,
    min_p: float,
    top_p: float,
    use_cuda_graph: bool = False,
):
    """`T3.inference` for a batch of takes: per take its speech tokens with the stop token,
    or None when it reached `max_new_tokens` without it."""
    import torch

    t3, device = model.t3, model.device
    uniform = torch.stack(
        [
            torch.rand(
                max_new_tokens,
                generator=torch.Generator(device).manual_seed(seed),
                device=device,
            )
            for seed in seeds
        ]
    ).double()
    steps = Steps(
        t3,
        prompts,
        uniform,
        max_new_tokens=max_new_tokens,
        temperature=temperature,
        cfg_weight=cfg_weight,
        repetition_penalty=repetition_penalty,
        min_p=min_p,
        top_p=top_p,
        use_cuda_graph=use_cuda_graph,
    )
    try:
        tokens: list = [None] * len(prompts)
        rows = list(range(len(prompts)))
        for step in range(max_new_tokens):
            if step and (step % CHECK == 0 or steps.full):
                keep = [not done for done in steps.ended.tolist()]
                if not any(keep):
                    break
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
    finally:
        steps.reset()


def _until_stop(tokens, stop: int):
    stops = (tokens == stop).nonzero()
    return tokens[: int(stops[0]) + 1] if len(stops) else None


class Steps:
    """One speech token for every take per step: T3's forward of the take's two rows (with and
    without its text) and sampling, with dynamic KV-cache growth and optional CUDA graph capture."""

    def __init__(
        self,
        t3,
        prompts,
        uniform,
        max_new_tokens: int,
        temperature: float,
        cfg_weight: float,
        repetition_penalty: float,
        min_p: float,
        top_p: float,
        use_cuda_graph: bool = False,
    ) -> None:
        import torch
        from transformers.generation.logits_process import (
            MinPLogitsWarper,
            RepetitionPenaltyLogitsProcessor,
            TopPLogitsWarper,
        )

        core, device = t3.tfmr, uniform.device
        self.t3, self.uniform = t3, uniform
        self.temperature, self.cfg_weight = temperature, cfg_weight
        self.use_cuda_graph = use_cuda_graph
        self.penalty = RepetitionPenaltyLogitsProcessor(penalty=float(repetition_penalty))
        self.least, self.nucleus = (
            MinPLogitsWarper(min_p=min_p),
            TopPLogitsWarper(top_p=top_p),
        )
        sizes = [prompt.shape[1] for prompt in prompts]
        self.base, self.clock = max(sizes) - 1, 0
        self.time = torch.zeros(1, dtype=torch.long, device=device)
        self.starts = torch.tensor([self.base + 1 - size for size in sizes for _ in range(2)], device=device)
        # Per-row logical RoPE positions starting at 0 (independent of neighbor prompt lengths).
        self.places = torch.tensor(
            [size - 1 for size in sizes for _ in range(2)],
            dtype=torch.long,
            device=device,
        )
        self.read = torch.cat([prompt[:, -1] for prompt in prompts])
        self.history = torch.full((len(prompts), 1 + max_new_tokens), t3.hp.start_speech_token, device=device)
        self.tokens = torch.zeros((len(prompts), max_new_tokens), dtype=torch.long, device=device)
        self.ended = torch.zeros(len(prompts), dtype=torch.bool, device=device)
        attention = core.layers[0].self_attn
        heads, head = (
            attention.k_proj.out_features // attention.head_dim,
            attention.head_dim,
        )
        shape = 2 * len(prompts), heads, _width(self.base), head
        self.keys = [self.read.new_zeros(shape) for _ in core.layers]
        self.values = [self.read.new_zeros(shape) for _ in core.layers]
        self._turns()
        made: list = []
        hooks = [
            projection.register_forward_hook(lambda module, inputs, output: made.append(output))
            for layer in core.layers
            for projection in (layer.self_attn.k_proj, layer.self_attn.v_proj)
        ]
        try:
            batched = torch.cat(
                [
                    torch.nn.functional.pad(prompt[:, :-1], (0, 0, self.base + 1 - size, 0))
                    for prompt, size in zip(prompts, sizes, strict=True)
                ]
            )
            pos = torch.arange(self.base, device=device) - self.starts[:, None]
            core(
                inputs_embeds=batched,
                attention_mask=pos.ge(0).long(),
                position_ids=pos.clamp_min(0),
                use_cache=False,
            )
            cos = self.cos[pos.clamp_min(0)][:, None]
            sin = self.sin[pos.clamp_min(0)][:, None]
            for layer in range(len(core.layers)):
                key, value = (
                    memory.view(len(batched), self.base, heads, head).transpose(1, 2)
                    for memory in made[2 * layer : 2 * layer + 2]
                )
                self.keys[layer][:, :, : self.base] = _rotate(key, cos, sin)
                self.values[layer][:, :, : self.base] = value
        finally:
            for hook in hooks:
                hook.remove()

    def reset(self) -> None:
        """Release KV caches and graph references for OOM-safe cleanup."""
        self.keys.clear()
        self.values.clear()
        self.graph = None

    def _turns(self) -> None:
        import torch

        positions = torch.arange(self.keys[0].shape[2], device=self.read.device)
        cos, sin = self.t3.tfmr.rotary_emb(self.read, positions[None])
        self.cos, self.sin = cos[0], sin[0]
        self.graph = None

    def _fit(self, keep=None) -> None:
        width = _width(self.base + self.clock)
        for memories in (self.keys, self.values):
            for layer, memory in enumerate(memories):
                if keep is not None:
                    memory = memory[keep]
                wider = memory.new_zeros(*memory.shape[:2], width, memory.shape[3])
                wider[:, :, : memory.shape[2]] = memory
                memories[layer] = wider
        self._turns()

    @property
    def full(self) -> bool:
        return self.base + self.clock == self.keys[0].shape[2]

    def keep(self, takes) -> None:
        import torch

        takes_t = torch.tensor(takes, device=self.read.device)
        rows = takes_t.repeat_interleave(2)
        self.starts, self.places, self.read = (
            self.starts[rows],
            self.places[rows],
            self.read[rows],
        )
        self.history, self.tokens = self.history[takes_t], self.tokens[takes_t]
        self.ended, self.uniform = self.ended[takes_t], self.uniform[takes_t]
        self._fit(rows)

    def step(self) -> None:
        import torch

        if self.full:
            self._fit()
        if not self.use_cuda_graph or self.read.device.type != "cuda":
            embedding = self._step()
        else:
            if self.graph is None:
                # Snapshot mutable buffers so warmup + capture never corrupt step state.
                saved_history = self.history.clone()
                saved_tokens = self.tokens.clone()
                saved_ended = self.ended.clone()
                self._step()
                self.history.copy_(saved_history)
                self.tokens.copy_(saved_tokens)
                self.ended.copy_(saved_ended)
                self.graph = torch.cuda.CUDAGraph()
                with torch.cuda.graph(self.graph):
                    self.embedding = self._step()
                self.history.copy_(saved_history)
                self.tokens.copy_(saved_tokens)
                self.ended.copy_(saved_ended)
            self.graph.replay()
            embedding = self.embedding
        self.read.copy_(embedding)
        self.time += 1
        self.places += 1
        self.clock += 1

    def _step(self):
        import torch

        t3, core = self.t3, self.t3.tfmr
        position = self.time + self.base
        x = self.read[:, None]
        rows, width = len(x), self.keys[0].shape[2]
        positions = torch.arange(width, device=x.device)
        mask = torch.where(
            (positions >= self.starts[:, None]) & (positions <= position),
            0.0,
            -torch.inf,
        )
        mask = mask[:, None, :, None]
        cos = self.cos.index_select(0, self.places)[:, None]
        sin = self.sin.index_select(0, self.places)[:, None]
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
        logits = t3.speech_head(core.norm(x))[:, 0].float()
        logits = logits[0::2] + self.cfg_weight * (logits[0::2] - logits[1::2])
        logits = self.penalty(self.history, logits)
        if self.temperature != 1.0:
            logits = logits / self.temperature
        logits = self.nucleus(None, self.least(None, logits))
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
    import torch

    half = x.shape[-1] // 2
    return x * cos + torch.cat([-x[..., half:], x[..., :half]], dim=-1) * sin
