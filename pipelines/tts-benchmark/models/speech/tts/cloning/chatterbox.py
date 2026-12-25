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
from ._inference.chatterbox_cache import Steps
from .chatterbox_audio import conditions, enroll, synthesize

WEIGHTS = "t3_mtl23ls_v2.safetensors"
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
