"""Magpie-TTS Multilingual: NVIDIA's 357M NeMo encoder-decoder transformer over NanoCodec
tokens, 12 languages (ar, de, en, es, fr, hi, it, ja, ko, pt, vi, zh), no Polish, NVIDIA
Open Model License. It does not clone: the checkpoint holds 5 fixed voices
(Aria, Jason, John, Leo, Sofia).
"""

from __future__ import annotations

from dataclasses import replace
from itertools import groupby
from pathlib import Path
from typing import Literal

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..inference import ordered, torch_override

Precision = Literal["bf16", "fp16", "fp32"]
_SUPPORTED_PRECISIONS: tuple[Precision, ...] = ("bf16", "fp16", "fp32")
_SUPPORTED_LANGUAGES = (
    "ar",
    "de",
    "en",
    "es",
    "fr",
    "hi",
    "it",
    "ja",
    "ko",
    "pt",
    "vi",
    "zh",
)
WEIGHTS = "magpie_tts_multilingual_357m.nemo"
VOICES = {"Aria": 0, "Jason": 1, "John": 2, "Leo": 3, "Sofia": 4}


class Magpie:
    """Stateful Magpie-TTS op: loads NeMo checkpoint from `model_dir` and batches by chunk count."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Precision = "bf16",
        temperature: float | None = None,
        topk: int | None = None,
        cfg_scale: float | None = None,
        max_decoder_steps: int | None = None,
        default_voice: str = "Aria",
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"Magpie does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if temperature is not None and temperature <= 0:
            raise ValueError(f"temperature must be > 0, got {temperature}")
        if topk is not None and topk < 1:
            raise ValueError(f"topk must be >= 1, got {topk}")
        if cfg_scale is not None and cfg_scale < 0:
            raise ValueError(f"cfg_scale must be >= 0, got {cfg_scale}")
        if max_decoder_steps is not None and max_decoder_steps < 1:
            raise ValueError(f"max_decoder_steps must be >= 1, got {max_decoder_steps}")
        if default_voice not in VOICES:
            raise ValueError(f"Unknown default_voice {default_voice!r}; expected one of {tuple(VOICES)}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: Precision = precision
        self.temperature = temperature
        self.topk = topk
        self.cfg_scale = cfg_scale
        self.max_decoder_steps = max_decoder_steps
        self.default_voice = default_voice
        self._model = None
        self._base_params = None
        self._device = None
        self._dtype = None

    def _load(self) -> None:
        import torch
        from nemo.collections.tts.models import MagpieTTSModel

        device, dtype = resolve_device_dtype(self.precision)
        nemo_path = self.checkpoint if self.checkpoint is not None else self.model_dir / WEIGHTS
        if not nemo_path.exists():
            raise FileNotFoundError(f"Magpie NeMo checkpoint not found at {nemo_path}")
        # Cast weights on CPU before moving to CUDA to avoid an fp32 + reduced-dtype VRAM spike;
        # keep NanoCodec helper in fp32 for STFT/audio stability.
        model = MagpieTTSModel.restore_from(str(nemo_path), map_location="cpu")
        model = model.to(dtype=dtype)
        if hasattr(model, "_codec_helper") and hasattr(model._codec_helper, "to"):
            model._codec_helper.to(dtype=torch.float32)
        model = model.to(device).eval()
        self._base_params = model.inference_parameters
        overrides = {
            key: value
            for key, value in (
                ("temperature", self.temperature),
                ("topk", self.topk),
                ("cfg_scale", self.cfg_scale),
                ("max_decoder_steps", self.max_decoder_steps),
            )
            if value is not None
        }
        if overrides:
            model.inference_parameters = replace(self._base_params, **overrides)
        self._model = model
        self._device = device
        self._dtype = dtype

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        from nemo.collections.tts.parts.utils.tts_dataset_utils import (
            chunk_text_for_inference,
            get_tokenizer_for_language,
        )

        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        norm_langs: list[str] = []
        speaker_indices: list[int] = []
        for lang, voice_name in zip(language, voice_id, strict=True):
            norm = lang.split("-")[0].lower()
            if norm not in _SUPPORTED_LANGUAGES:
                raise ValueError(f"Magpie only supports languages {_SUPPORTED_LANGUAGES}, got {lang!r}")
            resolved_voice = voice_name or self.default_voice
            if resolved_voice not in VOICES:
                raise ValueError(f"Unknown voice_id {resolved_voice!r}; expected one of {tuple(VOICES)}")
            norm_langs.append(norm)
            speaker_indices.append(VOICES[resolved_voice])

        if self._model is None:
            self._load()
        assert self._model is not None and self._device is not None and self._dtype is not None
        model = self._model

        chunks: list[tuple[object, object, int]] = []
        for item_text, item_lang, speaker_idx in zip(text, norm_langs, speaker_indices, strict=True):
            tokenizer = get_tokenizer_for_language(item_lang, list(model.tokenizer.tokenizers))
            tokens, sizes, _ = chunk_text_for_inference(
                text=item_text,
                language=item_lang,
                tokenizer_name=tokenizer,
                text_tokenizer=model.tokenizer,
                eos_token_id=model.eos_id,
            )
            chunks.append((tokens, sizes, speaker_idx))

        def size(at: int) -> tuple[int, int]:
            return len(chunks[at][0]), sum(chunks[at][1])

        outputs: list[bytes | None] = [None] * len(text)
        with gpu_inference_guard(self._device):
            try:
                for _, group_iter in groupby(sorted(range(len(text)), key=size), key=lambda at: size(at)[0]):
                    group = list(group_iter)
                    with autocast_ctx(self._device, self._dtype):
                        made = _generate(
                            model,
                            [seed[at] for at in group],
                            [chunks[at] for at in group],
                        )
                    for at, wav_bytes in zip(group, made, strict=True):
                        outputs[at] = wav_bytes
                return ordered(outputs)
            finally:
                model.decoder.reset_cache(use_cache=False)


def _generate(model, seeds: list[int], chunks: list[tuple[object, object, int]]) -> list[bytes]:
    """Batched chunk-by-chunk decoding and batched NanoCodec synthesis with per-row RNG."""
    import torch
    from nemo.collections.tts.parts.utils.tts_dataset_utils import stack_tensors

    streams = [torch.Generator(model.device).manual_seed(row_seed) for row_seed in seeds]
    multinomial = torch.multinomial

    def draw(probabilities, num_samples, *args, **kwargs):
        probs_f32 = probabilities.float().clamp_min(0.0)
        probs_f32 = probs_f32 / probs_f32.sum(dim=-1, keepdim=True).clamp_min(1e-12)
        if kwargs.get("generator") is not None:
            return multinomial(probs_f32, num_samples, *args, **kwargs)
        num_rows = len(probs_f32)
        batch_size = len(streams)
        if num_rows % batch_size != 0:
            raise RuntimeError(f"Unexpected multinomial batch size {num_rows} for {batch_size} streams")
        # Contiguous per-row slices so (B * C, V) tensors never cross-contaminate rows.
        per_row = num_rows // batch_size
        drawn = probs_f32.new_empty((num_rows, num_samples), dtype=torch.long)
        for row, stream in enumerate(streams):
            start = row * per_row
            end = start + per_row
            drawn[start:end] = multinomial(
                probs_f32[start:end], num_samples, *args, generator=stream, **kwargs
            )
        return drawn

    steps = len(chunks[0][0])
    model.decoder.reset_cache(use_cache=model.use_kv_cache_for_inference and steps == 1)
    state = model.create_chunk_state(batch_size=len(seeds))
    codes: list[list[object]] = [[] for _ in seeds]
    with torch_override(torch.multinomial, draw):
        for step in range(steps):
            lengths = [sizes[step] for _, sizes, _ in chunks]
            batch = {
                "text": stack_tensors([tokens[step] for tokens, _, _ in chunks], max_lens=[max(lengths)]).to(
                    model.device
                ),
                "text_lens": torch.tensor(lengths, device=model.device, dtype=torch.long),
                "speaker_indices": [speaker for _, _, speaker in chunks],
            }
            output = model.generate_speech(
                batch,
                chunk_state=state,
                end_of_text=[step == steps - 1] * len(seeds),
                beginning_of_text=step == 0,
                use_cfg=True,
                use_local_transformer_for_inference=True,
            )
            for row, length in enumerate(output.predicted_codes_lens.tolist()):
                if length:
                    codes[row].append(output.predicted_codes[row, :, :length])

    joined_rows = []
    row_lengths: list[int] = []
    for row in codes:
        if not row:
            raise RuntimeError("Magpie-TTS returned no audio")
        joined = torch.cat(row, dim=1)
        joined_rows.append(joined)
        row_lengths.append(int(joined.shape[1]))

    # Batched NanoCodec decode across all rows in the group.
    num_codebooks = int(joined_rows[0].shape[0])
    max_code_len = max(row_lengths)
    padded_codes = torch.zeros(
        (len(joined_rows), num_codebooks, max_code_len),
        device=model.device,
        dtype=joined_rows[0].dtype,
    )
    for b, (row_codes, length) in enumerate(zip(joined_rows, row_lengths, strict=True)):
        padded_codes[b, :, :length] = row_codes
    lengths_t = torch.tensor(row_lengths, device=model.device, dtype=torch.long)

    audio, samples_counts = model._codec_helper.codes_to_audio(padded_codes, lengths_t)[:2]
    sample_rate = int(model.output_sample_rate)
    takes: list[bytes] = []
    for b, count in enumerate(samples_counts.tolist()):
        samples = audio[b, : int(count)].float()
        takes.append(encode_wav_bytes(samples, sample_rate))
    return takes
