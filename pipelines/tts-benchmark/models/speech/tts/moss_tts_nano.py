# /// script
# requires-python = ">=3.12,<3.13"
# dependencies = [
#   "torch==2.11.0",
#   "torchaudio==2.11.0",
#   "transformers==4.57.1",
#   "sentencepiece>=0.1.99",
#   "numpy==2.5.4",
#   "scipy==1.18.1",
#   "einops==0.8.2",
#   "soundfile==0.14.0",
# ]
# [[tool.uv.index]]
# name = "pytorch-cpu"
# url = "https://download.pytorch.org/whl/cpu"
# explicit = true
# [tool.uv.sources]
# torch = { index = "pytorch-cpu" }
# torchaudio = { index = "pytorch-cpu" }
# ///
"""MOSS-TTS-Nano: OpenMOSS's 0.1B autoregressive model over a 48 kHz stereo codec, 20 languages
(Polish and English included), Apache 2.0. Clones the voice of a reference recording (no
transcript used) with length-sorted batched generation, batched codec decode, and per-row
deterministic sampling.
"""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from ...audio.recordings import conditioning
from ...audio.wav import decode_wav_bytes, encode_wav_bytes
from ...common.runtime import (
    GenerationLimitError,
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ...common.synthesis import Synthesis
from .inference import ordered, torch_override

MossPrecision = Literal["bf16", "fp16", "fp32"]
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "fp32")
_SUPPORTED_LANGUAGES = frozenset(
    {
        "ar",
        "cs",
        "da",
        "de",
        "el",
        "en",
        "es",
        "fa",
        "fr",
        "hu",
        "it",
        "ja",
        "ko",
        "nl",
        "pl",
        "pt",
        "ru",
        "sv",
        "tr",
        "zh",
    }
)


def _validate_languages(language: list[str]) -> None:
    for lang in language:
        base = lang.strip().lower().split("-")[0]
        if base not in _SUPPORTED_LANGUAGES:
            raise ValueError(
                f"MOSS-TTS-Nano does not support language {lang!r}; supported: {sorted(_SUPPORTED_LANGUAGES)}"
            )


def _sampler(takes: list[tuple[int, int]], chunk_order: list[int], steps: int, device):
    """Per-row deterministic `torch.multinomial` replacement in float32 clamped away from 0/1."""
    import torch

    per_chunk = torch.cat(
        [
            torch.rand(
                (rows, steps),
                dtype=torch.float32,
                generator=torch.Generator().manual_seed(row_seed),
            )
            for row_seed, rows in takes
        ],
        dim=0,
    )
    order_t = torch.tensor(chunk_order, dtype=torch.long)
    uniform = per_chunk[order_t].clamp(1e-6, 1.0 - 1e-6).to(device)
    step = iter(range(steps))

    def multinomial(probabilities, num_samples=1, **_kwargs):
        if num_samples != 1:
            raise ValueError(f"MossTTSNano sampler only supports num_samples=1, got {num_samples}")
        cumulative = probabilities.float().cumsum(dim=-1)
        target = uniform[:, next(step), None] * cumulative[:, -1:].clamp_min(1e-12)
        return torch.searchsorted(cumulative, target, right=True).clamp(max=probabilities.shape[-1] - 1)

    return multinomial


def _repetition_penalty(logits, previous_token_ids, repetition_penalty):
    """Vectorized repetition penalty across the full batch on GPU."""
    import torch

    if repetition_penalty == 1.0 or previous_token_ids is None:
        return logits
    rows, vocabulary = logits.shape
    seen = torch.zeros((rows, vocabulary + 1), dtype=torch.bool, device=logits.device)
    history = previous_token_ids.reshape(rows, -1)
    seen.scatter_(1, history.where((history >= 0) & (history < vocabulary), vocabulary), True)
    penalized = torch.where(logits < 0, logits * repetition_penalty, logits / repetition_penalty)
    return torch.where(seen[:, :vocabulary], penalized, logits)


class MossTTSNano:
    """Stateful MOSS-TTS-Nano voice-cloning op with batched GPU LM + codec decode."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        codec_dir: Path | None = None,
        precision: MossPrecision = "bf16",
        max_new_frames: int = 375,
        voice_clone_max_text_tokens: int = 75,
        text_temperature: float = 1.0,
        text_top_p: float = 1.0,
        text_top_k: int = 50,
        audio_temperature: float = 0.8,
        audio_top_p: float = 0.95,
        audio_top_k: int = 25,
        audio_repetition_penalty: float = 1.2,
        max_cache_entries: int = 64,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"MossTTSNano does not support precision {precision!r}; "
                f"expected one of {_SUPPORTED_PRECISIONS}"
            )
        if max_new_frames <= 0:
            raise ValueError(f"max_new_frames must be positive, got {max_new_frames}")
        if voice_clone_max_text_tokens <= 0:
            raise ValueError(
                f"voice_clone_max_text_tokens must be positive, got {voice_clone_max_text_tokens}"
            )
        if text_temperature <= 0:
            raise ValueError(f"text_temperature must be positive, got {text_temperature}")
        if not 0 < text_top_p <= 1.0:
            raise ValueError(f"text_top_p must be in (0, 1], got {text_top_p}")
        if text_top_k < 0:
            raise ValueError(f"text_top_k must be non-negative, got {text_top_k}")
        if audio_temperature <= 0:
            raise ValueError(f"audio_temperature must be positive, got {audio_temperature}")
        if not 0 < audio_top_p <= 1.0:
            raise ValueError(f"audio_top_p must be in (0, 1], got {audio_top_p}")
        if audio_top_k < 0:
            raise ValueError(f"audio_top_k must be non-negative, got {audio_top_k}")
        if audio_repetition_penalty <= 0:
            raise ValueError(f"audio_repetition_penalty must be positive, got {audio_repetition_penalty}")
        if max_cache_entries < 0:
            raise ValueError(f"max_cache_entries must be non-negative, got {max_cache_entries}")

        self.model_dir = Path(model_dir)
        self.checkpoint = None if checkpoint is None else Path(checkpoint)
        self.codec_dir = None if codec_dir is None else Path(codec_dir)
        self.precision: MossPrecision = precision
        self.max_new_frames = max_new_frames
        self.voice_clone_max_text_tokens = voice_clone_max_text_tokens
        self.text_temperature = text_temperature
        self.text_top_p = text_top_p
        self.text_top_k = text_top_k
        self.audio_temperature = audio_temperature
        self.audio_top_p = audio_top_p
        self.audio_top_k = audio_top_k
        self.audio_repetition_penalty = audio_repetition_penalty
        self.max_cache_entries = max_cache_entries

        self._device = None
        self._dtype = None
        self.model = None
        self.tokenizer = None
        self.codec = None
        self.sample_rate: int = 48000
        self.codec_channels: int = 1
        self._ref_cache = RefCache(max_entries=max_cache_entries)

    def _load(self) -> None:
        import torch
        from transformers import AutoModel, AutoModelForCausalLM, AutoTokenizer

        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"MossTTSNano model_dir not found: {self.model_dir}")
        codec_path = self.codec_dir if self.codec_dir is not None else self.model_dir / "codec"
        if not codec_path.exists():
            codec_path = self.model_dir
        if not codec_path.is_dir():
            raise FileNotFoundError(f"MossTTSNano codec_dir not found: {codec_path}")

        device, dtype = resolve_device_dtype(self.precision)
        # Load directly in target dtype on CPU to avoid an fp32+bf16 VRAM spike.
        model = AutoModelForCausalLM.from_pretrained(
            str(self.model_dir),
            dtype=dtype,
            trust_remote_code=True,
            local_files_only=True,
        )
        if self.checkpoint is not None:
            if self.checkpoint.suffix == ".safetensors":
                from safetensors.torch import load_file

                state_dict = load_file(str(self.checkpoint))
            else:
                state_dict = torch.load(str(self.checkpoint), map_location="cpu", weights_only=True)
            state_dict = {k: v.to(dtype=dtype) if v.is_floating_point() else v for k, v in state_dict.items()}
            model.load_state_dict(state_dict)

        model.config.audio_tokenizer_pretrained_name_or_path = str(codec_path)
        model = model.to(device=device).eval().requires_grad_(False)
        model._set_attention_implementation("sdpa")

        self._device = device
        self._dtype = dtype
        self.model = model
        model._apply_repetition_penalty = _repetition_penalty
        self.tokenizer = AutoTokenizer.from_pretrained(
            str(self.model_dir), trust_remote_code=True, local_files_only=True
        )
        self.codec = (
            AutoModel.from_pretrained(str(codec_path), trust_remote_code=True, local_files_only=True)
            .to(device)
            .eval()
            .requires_grad_(False)
        )
        self.sample_rate = model._resolve_audio_tokenizer_sample_rate(self.codec)
        self.codec_channels = model._resolve_audio_tokenizer_channels(self.codec)

    def _reference_codes(self, references: list[bytes]):
        """Encode uncached waveforms together, using the Nano codec's length-aware batch API."""
        import torch

        model, codec = self.model, self.codec
        channels = model.config.n_vq

        def encode(clips):
            waves = []
            for raw in clips:
                samples, _ = decode_wav_bytes(raw, rate=self.sample_rate)
                wave = torch.from_numpy(samples).unsqueeze(0).expand(self.codec_channels, -1)
                waves.append(wave.contiguous().to(model.device))
            with model._audio_tokenizer_inference_context(codec, model.device):
                encoded = codec.batch_encode(waves, num_quantizers=channels, chunk_duration=None)
            codes = encoded.audio_codes.detach().long().cpu()
            lengths = encoded.audio_codes_lengths.tolist()
            if codes.ndim != 3 or codes.shape[:2] != (channels, len(clips)):
                raise RuntimeError("Expected MOSS codes with shape [quantizers, batch, frames]")
            if any(n <= 0 or n > codes.shape[2] for n in lengths):
                raise RuntimeError("Invalid MOSS reference code length")
            return [row[:, :n].T.contiguous() for row, n in zip(codes.unbind(1), lengths, strict=True)]

        return [codes.to(model.device) for codes in self._ref_cache.get_many(references, encode)]

    def _decode_frames_batched(self, frames, channels, device):
        """One masked codec call for all generated chunks, including uneven stop times."""
        if any(len(row) >= self.max_new_frames for row in frames):
            raise GenerationLimitError("MOSS-TTS-Nano reached its generation limit")
        if not frames or any(not len(row) for row in frames):
            raise RuntimeError("MOSS-TTS-Nano returned no audio")
        codes = [row[:, :channels].T.contiguous().long().to(device) for row in frames]
        with self.model._audio_tokenizer_inference_context(self.codec, device):
            decoded = self.codec.batch_decode(codes, num_quantizers=channels, chunk_duration=None)
        waves = decoded.audio.detach().cpu()
        lengths = decoded.audio_lengths.tolist()
        if waves.ndim != 3 or waves.shape[0] != len(frames):
            raise RuntimeError("Expected MOSS audio with shape [batch, channels, samples]")
        if any(n <= 0 or n > waves.shape[-1] for n in lengths):
            raise RuntimeError("Invalid MOSS waveform length")
        return [wave[:, :n] for wave, n in zip(waves, lengths, strict=True)]

    def _run_batch(self, rows: list[tuple], seeds: list[int], total: int) -> list[bytes]:
        import torch

        model = self.model
        device = model.device
        channels = model.config.n_vq
        chunks_of: dict[int, list[int]] = {}
        for at, row in enumerate(rows):
            chunks_of.setdefault(row[0], []).append(at)

        chunk_order = sorted(range(len(rows)), key=lambda idx: rows[idx][2].shape[1])
        sorted_rows = [rows[idx] for idx in chunk_order]

        settings = {
            "max_new_frames": self.max_new_frames,
            "text_temperature": self.text_temperature,
            "text_top_p": self.text_top_p,
            "text_top_k": self.text_top_k,
            "audio_temperature": self.audio_temperature,
            "audio_top_p": self.audio_top_p,
            "audio_top_k": self.audio_top_k,
            "audio_repetition_penalty": self.audio_repetition_penalty,
        }

        prompts, mask = model._left_pad_inference_batch(
            [row[2] for row in sorted_rows], [row[3] for row in sorted_rows], device
        )
        sampler = _sampler(
            [(seeds[i], len(mine)) for i, mine in chunks_of.items()],
            chunk_order,
            self.max_new_frames * (channels + 1),
            device,
        )
        try:
            with (
                autocast_ctx(self._device, self._dtype),
                torch_override(torch.multinomial, sampler),
            ):
                generated = model.generate(prompts, mask, do_sample=True, **settings).audio_token_ids
        finally:
            del prompts, mask, sampler

        frames: list = [None] * len(rows)
        for sorted_pos, orig_at in enumerate(chunk_order):
            frames[orig_at] = model._trim_generated_audio_token_ids(generated[sorted_pos], channels)
        waveforms = self._decode_frames_batched(frames, channels, device)

        outputs: list[bytes | None] = [None] * total
        for i, mine in chunks_of.items():
            samples = model._concat_voice_clone_waveform_chunks(
                [waveforms[at] for at in mine],
                [rows[at][1] for at in mine],
                self.sample_rate,
            )
            mono = samples.float().mean(dim=0).cpu().numpy()
            outputs[i] = encode_wav_bytes(mono, self.sample_rate)
        return ordered(outputs)

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(reference_audio) == len(seed)):
            raise ValueError(
                f"Mismatched batch lengths: text={len(text)}, language={len(language)}, "
                f"reference_audio={len(reference_audio)}, seed={len(seed)}"
            )
        if not text:
            return []
        _validate_languages(language)
        if self.model is None:
            self._load()

        model = self.model
        device = model.device
        with gpu_inference_guard(self._device):
            rows = []
            references = self._reference_codes(reference_audio)
            for i, (item_text, codes) in enumerate(zip(text, references, strict=True)):
                chunks = model._split_text_into_best_sentences(
                    self.tokenizer, item_text, self.voice_clone_max_text_tokens
                )
                chunks = chunks if len(chunks) > 1 else [item_text]
                for chunk in chunks:
                    rows.append(
                        (
                            i,
                            chunk,
                            *model.build_inference_input_ids(
                                chunk,
                                self.tokenizer,
                                "voice_clone",
                                None,
                                codes,
                                device,
                            ),
                        )
                    )
            return self._run_batch(rows, seed, len(text))


class MossTTSNanoSynthesis(Synthesis):
    def __init__(self):
        super().__init__(MossTTSNano)

    def __call__(
        self,
        weights: list[Path],
        text: list[str],
        language: list[str],
        reference_audio: list[Path | None],
        seed: list[int],
    ) -> list[bytes]:
        return self.render(
            weights,
            text=text,
            language=language,
            reference_audio=conditioning(reference_audio),
            seed=seed,
        )
