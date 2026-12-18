"""Reverb-TTS: Software Mansion's 297M masked-diffusion model pruned from OmniVoice and
retrained on seven languages (Polish and English included), Apache 2.0 code and CC-BY-NC
weights.

Clones the voice of a reference recording and its transcript, or uses one of the 16 preset
voices via `voice_id`. Loads model, tokenizer, preset voices, and HiggsAudioV2 codec strictly
from local directories (`local_files_only=True`, zero hidden downloads, zero `/tmp` files),
casts unquantized weights on CPU before moving to CUDA (leaving int8/int4 weights quantized),
and runs true batched masked-diffusion sampling plus equal-length-bucketed codec decoding.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import replace
from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    RefCache,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..provider_batches import by_shape

ReverbPrecision = Literal["bf16", "fp16", "fp32", "int8", "int4"]
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "fp32", "int8", "int4")


def _resolve_local_reverb_dirs(model_dir: Path, precision: ReverbPrecision) -> tuple[Path, Path]:
    """Locate local weights and tokenizer folders strictly inside `model_dir` for `precision`."""
    if precision in ("int8", "int4"):
        variant_order = (precision,)
    elif precision == "fp16":
        variant_order = ("fp16", "fp32")
    else:
        variant_order = ("fp32", "fp16")

    weight_candidates: list[Path] = []
    for variant in variant_order:
        weight_candidates.extend(
            (
                model_dir / "model" / "safetensors" / variant,
                model_dir / "model" / variant,
                model_dir / variant,
            )
        )
    if precision not in ("int8", "int4"):
        weight_candidates.append(model_dir)

    weights = next((f for f in weight_candidates if (f / "config.json").is_file()), None)
    if weights is None:
        raise FileNotFoundError(
            f"Reverb-TTS weights (config.json) for precision={precision!r} not found under {model_dir}"
        )
    tok_candidates = (
        weights,
        weights.parent,
        weights.parent.parent,
        model_dir / "model",
        model_dir,
    )
    tokenizer = next((f for f in tok_candidates if (f / "tokenizer.json").is_file()), None)
    if tokenizer is None:
        raise FileNotFoundError(f"Reverb-TTS tokenizer.json not found under {model_dir}")
    return weights, tokenizer


class Reverb:
    """Stateful batched Reverb-TTS masked-diffusion op with zero hidden downloads."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        codec_dir: Path | None = None,
        precision: ReverbPrecision = "bf16",
        num_steps: int | None = None,
        guidance_scale: float | None = None,
        temperature: float | None = None,
        max_voice_cache: int = 64,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"Reverb does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if num_steps is not None and num_steps < 1:
            raise ValueError(f"num_steps must be >= 1, got {num_steps!r}")
        if guidance_scale is not None and guidance_scale < 0:
            raise ValueError(f"guidance_scale must be >= 0, got {guidance_scale!r}")
        if temperature is not None and temperature <= 0:
            raise ValueError(f"temperature must be positive, got {temperature!r}")
        if max_voice_cache < 1:
            raise ValueError(f"max_voice_cache must be >= 1, got {max_voice_cache!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.codec_dir = Path(codec_dir) if codec_dir is not None else None
        self.precision: ReverbPrecision = precision
        self.num_steps = num_steps
        self.guidance_scale = guidance_scale
        self.temperature = temperature
        self.max_voice_cache = int(max_voice_cache)

        self._tts = None
        self._device = None
        self._voices: RefCache[object] = RefCache(max_entries=self.max_voice_cache)

    def _load(self):
        if self._tts is not None:
            return self._tts
        import torch
        from reverb_tts.model import Network
        from reverb_tts.tts import TTS
        from transformers import HiggsAudioV2TokenizerModel, Qwen2Tokenizer

        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"Reverb-TTS model directory not found: {self.model_dir}")
        codec_path = self.codec_dir if self.codec_dir is not None else self.model_dir / "codec"
        if not codec_path.is_dir():
            raise FileNotFoundError(
                f"Reverb-TTS codec directory not found at {codec_path}; "
                "pass codec_dir explicitly so no runtime download occurs"
            )

        weights_dir, tokenizer_dir = _resolve_local_reverb_dirs(self.model_dir, self.precision)
        network = Network.load(weights_dir)
        if self.checkpoint is not None:
            if not self.checkpoint.is_file():
                raise FileNotFoundError(f"Reverb-TTS checkpoint not found: {self.checkpoint}")
            from safetensors.torch import load_file

            network.load_state_dict(load_file(str(self.checkpoint)))

        if self.precision in ("int8", "int4"):
            device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
            # Keep quantized int8/int4 weights intact; only place on target device.
            network = network.to(device=device).eval()
        else:
            device, dtype = resolve_device_dtype(self.precision)
            # Cast on CPU before moving to CUDA to avoid an fp32 + reduced-precision VRAM spike.
            network = network.to(dtype=dtype).to(device=device).eval()

        tokenizer = Qwen2Tokenizer.from_pretrained(str(tokenizer_dir), local_files_only=True)
        codec_model = (
            HiggsAudioV2TokenizerModel.from_pretrained(str(codec_path), local_files_only=True)
            .to(device=device)
            .eval()
        )
        presets_dir = self.model_dir / "voices"
        tts = TTS(
            network,
            tokenizer,
            codec_model,
            presets=presets_dir if presets_dir.is_dir() else None,
        )
        self._device = device
        self._tts = tts
        return tts

    def _condition(self, tts, audio, transcripts, languages, voices):
        """Cache acoustic codes independently of text and apply transcript normalization per use."""
        import torch
        from reverb_tts.audio import load_audio, raise_quiet, speech_length
        from reverb_tts.text import prepare_text
        from reverb_tts.tts import FRAME_RATE, Voice

        def prepare(raw):
            samples, rate = decode_wav_bytes(raw)
            wav = raise_quiet(load_audio(samples, rate, tts.sample_rate))
            return torch.nn.functional.pad(wav, (0, -wav.numel() % tts.codec.config.hop_length))

        def forward(group):
            inputs = torch.stack(group).unsqueeze(1).to(tts.device)
            return tts.codec.encode(inputs).audio_codes.long().cpu().unbind()

        def misses(raw):
            waves = [prepare(clip) for clip in raw]
            codes = by_shape(waves, lambda wav: wav.shape, forward)
            return [
                (code, round(speech_length(wav.numpy(), tts.sample_rate) * FRAME_RATE))
                for code, wav in zip(codes, waves, strict=True)
            ]

        def presets(keys):
            return [Voice.load(tts.presets / (key.decode() + ".json")) for key in keys]

        encoded = iter(self._voices.get_many([v for v in audio if v is not None], misses, "voice"))
        names = []
        for raw, name in zip(audio, voices, strict=True):
            if raw is not None:
                continue
            if not name or Path(name).name != name or name in (".", "..") or tts.presets is None:
                raise ValueError("Select a local preset or provide reference audio")
            names.append(name.encode())
        preset = iter(self._voices.get_many(names, presets, "preset"))
        result = []
        for raw, transcript, lang in zip(audio, transcripts, languages, strict=True):
            if raw is None:
                result.append(next(preset))
            else:
                codes, frames = next(encoded)
                result.append(Voice(codes, prepare_text(transcript or "", lang), lang, frames))
        return result

    def _decode_codes_batched(self, tts, codes_list: list) -> list:
        """Decode `[8, F_i]` code tensors bucketed by exact frame length (zero padding bleed)."""
        import torch

        if not codes_list:
            return []
        device = self._device
        batch_frames = int(getattr(tts, "batch_frames", 8192))

        by_len: dict[int, list[int]] = defaultdict(list)
        for idx, codes in enumerate(codes_list):
            by_len[int(codes.shape[1])].append(idx)

        decoded: list = [None] * len(codes_list)
        for frame_len, idxs in sorted(by_len.items()):
            max_items = max(1, batch_frames // max(frame_len, 1))
            for start in range(0, len(idxs), max_items):
                chunk = idxs[start : start + max_items]
                batch_codes = torch.stack(
                    [codes_list[i].to(device=device, dtype=torch.long) for i in chunk],
                    dim=0,
                )
                wavs = tts.codec.decode(batch_codes).audio_values[:, 0, :].float().cpu().numpy()
                for b, orig_i in enumerate(chunk):
                    decoded[orig_i] = wavs[b]
        return decoded

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        reference_audio: list[bytes | None],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (
            len(text)
            == len(language)
            == len(voice_id)
            == len(reference_audio)
            == len(reference_text)
            == len(seed)
        ):
            raise ValueError(
                "Mismatched batch lengths: "
                f"text={len(text)}, language={len(language)}, voice_id={len(voice_id)}, "
                f"reference_audio={len(reference_audio)}, reference_text={len(reference_text)}, "
                f"seed={len(seed)}"
            )
        if not text:
            return []

        import numpy as np
        from reverb_tts import tts as package
        from reverb_tts.audio import trim_silence
        from reverb_tts.sampler import Prompt
        from reverb_tts.text import (
            check_language,
            estimate_frames,
            prepare_text,
            split_text,
        )

        for item_lang in language:
            check_language(item_lang)

        tts = self._load()
        overrides: dict[str, object] = {}
        if self.num_steps is not None:
            overrides["steps"] = self.num_steps
        if self.guidance_scale is not None:
            overrides["polish_guidance"] = self.guidance_scale
        if self.temperature is not None:
            overrides["position_temperature"] = self.temperature
        config = replace(tts.sampler, **overrides) if overrides else tts.sampler

        with gpu_inference_guard(self._device):
            prompts: list[Prompt] = []
            owners: list[int] = []
            speakers = self._condition(tts, reference_audio, reference_text, language, voice_id)
            for at, (item_text, item_lang, speaker, item_seed) in enumerate(
                zip(text, language, speakers, seed, strict=True)
            ):
                words = prepare_text(item_text, item_lang)
                frames = speaker.pace_frames
                parts = split_text(
                    words,
                    speaker.text,
                    frames,
                    int(package.LONGEST * package.FRAME_RATE),
                    int(package.PIECE * package.FRAME_RATE),
                )
                for piece, part in enumerate(parts):
                    ids = tts.tokenizer(
                        package._prompt(part, speaker.text, item_lang),
                        return_tensors="pt",
                    )
                    length = max(1, estimate_frames(part, speaker.text, frames))
                    prompts.append(
                        Prompt(
                            ids.input_ids[0],
                            speaker.codes,
                            length,
                            int(item_seed) + piece,
                        )
                    )
                    owners.append(at)

            codes = tts._sample(prompts, config)
            decoded_wavs = self._decode_codes_batched(tts, codes)

            pieces: dict[int, list] = defaultdict(list)
            rate = int(tts.sample_rate)
            end_cut_samples = int(package.END_CUT * rate)
            for at, audio in zip(owners, decoded_wavs, strict=True):
                audio = audio[: max(len(audio) - end_cut_samples, 0)]
                pieces[at].append(trim_silence(audio, rate))

            outputs: list[bytes] = []
            for at in range(len(text)):
                if not pieces[at]:
                    raise RuntimeError("Reverb-TTS returned no audio")
                outputs.append(encode_wav_bytes(np.concatenate(pieces[at]), rate))
            return outputs
