"""Chatterbox Turbo: Resemble AI's 744M token-to-speech model on a GPT-2 T3 with a two-step
decoder, English only (no Polish), MIT, clones the voice of a reference recording (no
transcript used).

Runs T3's decoding loop over upstream's modules for the incoming batch under
`torch.inference_mode()` with per-row RNG and CPU-offloaded reference conditionals cache.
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
from .chatterbox import _move_conds
from .chatterbox_audio import conditions, enroll, synthesize

# S3Gen's vocabulary: T3's start and stop tokens lie above it.
SPEECH_TOKENS = 6561
# Steps between stop checks to avoid per-step CPU syncs.
CHECK = 8
MAX_COND_CACHE = 64
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "int8", "fp32")


class ChatterboxTurbo:
    """Stateful Chatterbox Turbo op with batched T3 decoding and CPU-offloaded conditionals cache."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Precision = "bf16",
        temperature: float = 0.8,
        top_p: float = 0.95,
        top_k: int = 1000,
        repetition_penalty: float = 1.2,
        max_new_tokens: int = 1001,
        n_cfm_timesteps: int = 2,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"Chatterbox Turbo does not support precision {precision!r}; "
                f"expected one of {_SUPPORTED_PRECISIONS}"
            )
        if temperature <= 0:
            raise ValueError(f"temperature must be positive, got {temperature}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: Precision = precision
        self.temperature = temperature
        self.top_p = top_p
        self.top_k = top_k
        self.repetition_penalty = repetition_penalty
        self.max_new_tokens = max_new_tokens
        self.n_cfm_timesteps = n_cfm_timesteps
        self.model = None
        self._device = None
        self._built_in = None
        self._cond_cache: RefCache[object] = RefCache(max_entries=MAX_COND_CACHE)

    def _load(self) -> None:
        from chatterbox.tts_turbo import ChatterboxTurboTTS

        device, dtype = resolve_device_dtype(self.precision)
        model = ChatterboxTurboTTS.from_local(str(self.model_dir), str(device))
        loudness = model.norm_loudness
        # numpy 2 promotes float32 * float64 to float64, which the tokenizer's mel filters refuse.
        model.norm_loudness = lambda wav, *rest, **options: loudness(wav, *rest, **options).astype(wav.dtype)
        if self.checkpoint is not None:
            from safetensors.torch import load_file

            state = load_file(str(self.checkpoint))
            model.t3.load_state_dict({key: state[key] for key in state if not key.startswith("tfmr.wte.")})
        model.t3.to(dtype=dtype).eval()
        _maybe_quantize_int8(model.t3, self.precision)
        self._device = device
        self._dtype = dtype
        self._built_in = _move_conds(model.conds, "cpu") if model.conds is not None else None
        self.model = model

    def _conditionals(self, references):
        from .chatterbox import _with_exaggeration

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
        for item_lang in language:
            if item_lang.split("-")[0].lower() != "en":
                raise ValueError(f"Chatterbox Turbo only supports English, got {item_lang!r}")
        if self.model is None:
            self._load()

        model = self.model
        n = len(text)
        outputs: list[bytes | None] = [None] * n

        with gpu_inference_guard(self._device), autocast_ctx(self._device, self._dtype):
            voices = self._conditionals(reference_audio)
            ordered = sorted(range(n), key=lambda i: len(text[i]))
            tokens = _speech_tokens(
                model,
                [voices[i] for i in ordered],
                [text[i] for i in ordered],
                [seed[i] for i in ordered],
                max_new_tokens=self.max_new_tokens,
                temperature=self.temperature,
                top_k=self.top_k,
                top_p=self.top_p,
                repetition_penalty=self.repetition_penalty,
            )
            if any(row is None for row in tokens):
                raise GenerationLimitError("Chatterbox reached its generation limit")
            waves = synthesize(
                model,
                [voices[i] for i in ordered],
                tokens,
                [seed[i] for i in ordered],
                self.n_cfm_timesteps,
            )
            for i, wave in zip(ordered, waves, strict=True):
                outputs[i] = encode_wav_bytes(wave, int(model.sr))
        return [out for out in outputs if out is not None]


def _speech_tokens(
    model,
    voices,
    texts: list[str],
    seeds: list[int],
    max_new_tokens: int,
    temperature: float,
    top_k: int,
    top_p: float,
    repetition_penalty: float,
):
    """T3's `inference_turbo` for a batch of takes: left-padded prompts with per-row RNG."""
    import torch
    from chatterbox.tts_turbo import punc_norm
    from transformers.generation.logits_process import (
        LogitsProcessorList,
        RepetitionPenaltyLogitsProcessor,
        TemperatureLogitsWarper,
        TopKLogitsWarper,
        TopPLogitsWarper,
    )

    t3, device = model.t3, model.device
    dtype = t3.speech_emb.weight.dtype
    # Repetition penalty must run on raw logits before temperature / top-k / top-p warping.
    processors = LogitsProcessorList()
    if repetition_penalty != 1.0:
        processors.append(RepetitionPenaltyLogitsProcessor(repetition_penalty))
    if temperature > 0 and temperature != 1.0:
        processors.append(TemperatureLogitsWarper(temperature))
    if top_k > 0:
        processors.append(TopKLogitsWarper(top_k))
    if top_p < 1.0:
        processors.append(TopPLogitsWarper(top_p))

    prompts = []
    for voice, item_text in zip(conditions(t3, voices), texts, strict=True):
        text_tokens = model.tokenizer(
            punc_norm(item_text), return_tensors="pt", padding=True, truncation=True
        )
        text_tokens = text_tokens.input_ids.to(device)
        start = t3.hp.start_speech_token * torch.ones_like(text_tokens[:, :1])
        words = t3.text_emb(text_tokens)
        bos = t3.speech_emb(start)
        if t3.hp.input_pos_emb == "learned":
            words += t3.text_pos_emb(text_tokens)
            bos += t3.speech_pos_emb(start)
        prompts.append(torch.cat([voice, words[0], bos[0]]).to(dtype=dtype))
    n = len(prompts)
    lengths = torch.tensor([len(prompt) for prompt in prompts], device=device)
    width = int(lengths.max())
    embeds = torch.stack(
        [torch.nn.functional.pad(prompt, (0, 0, width - len(prompt), 0)) for prompt in prompts]
    )
    padding = (width - lengths)[:, None]
    columns = torch.arange(width, device=device)[None]
    mask = (columns >= padding).long()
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

    # Pre-allocated history preserves start_speech_token at column 0 and avoids O(T^2) torch.cat.
    history = torch.full(
        (n, 1 + max_new_tokens),
        t3.hp.start_speech_token,
        dtype=torch.long,
        device=device,
    )
    out_tokens = torch.zeros((n, max_new_tokens), dtype=torch.long, device=device)
    active_rows = torch.arange(n, dtype=torch.long, device=device)
    ended = torch.zeros(n, dtype=torch.bool, device=device)
    output = None
    past_key_values = None
    try:
        output = t3.tfmr(
            inputs_embeds=embeds,
            attention_mask=mask,
            position_ids=(columns - padding).clamp(min=0),
            use_cache=True,
        )
        past_key_values = output.past_key_values
        for step in range(max_new_tokens):
            logits = t3.speech_head(output[0][:, -1]).float()
            cumulative = torch.softmax(processors(history[:, : step + 1], logits), dim=-1).double().cumsum(-1)
            token = torch.searchsorted(
                cumulative, uniform[:, step : step + 1] * cumulative[:, -1:], right=True
            )
            token = token.clamp(max=logits.shape[-1] - 1)
            history[:, step + 1] = token[:, 0]
            out_tokens[active_rows, step] = token[:, 0]
            ended |= token[:, 0] == t3.hp.stop_speech_token
            if step == max_new_tokens - 1:
                break
            if (step + 1) % CHECK == 0:
                keep = ~ended
                running = int(keep.sum())
                if running == 0:
                    break
                if running < len(ended):
                    keep_idx = keep.nonzero(as_tuple=False)[:, 0]
                    active_rows = active_rows[keep_idx]
                    history = history[keep_idx]
                    ended = ended[keep_idx]
                    uniform = uniform[keep_idx]
                    mask = mask[keep_idx]
                    lengths = lengths[keep_idx]
                    token = token[keep_idx]
                    if hasattr(past_key_values, "batch_select_indices"):
                        past_key_values.batch_select_indices(keep_idx)
                    else:
                        past_key_values = tuple(
                            tuple(t.index_select(0, keep_idx) for t in layer) for layer in past_key_values
                        )
            mask = torch.cat([mask, torch.ones_like(mask[:, :1])], dim=1)
            output = t3.tfmr(
                inputs_embeds=t3.speech_emb(token),
                past_key_values=past_key_values,
                attention_mask=mask,
                position_ids=(lengths + step)[:, None],
                use_cache=True,
            )
            past_key_values = output.past_key_values
    finally:
        past_key_values = None
        output = None

    tokens = []
    for row in out_tokens.cpu():
        stops = (row == t3.hp.stop_speech_token).nonzero()
        tokens.append(row[: int(stops[0])] if len(stops) else None)
    return tokens
