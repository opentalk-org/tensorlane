"""OuteTTS 1.0 1B: OuteAI's Llama 3.2 1B speech model over a 24 kHz DAC codec.

Loads LLM and DAC codec weights strictly from local directories (`local_files_only=True`,
zero runtime downloads), runs batched Llama prefill, batched CUDA-graph autoregressive
decode with per-row `torch.Generator` sampling, and length-sorted batched DAC decoding.
"""

from __future__ import annotations

import copy
from collections import OrderedDict
from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    RefCache,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..inference import shared_reference
from .outetts_decode import _generate

CODEC_WEIGHTS = "weights_24khz_1.5kbps_v1.0.pth"
OuteTTSPrecision = Literal["bf16", "fp16", "fp32"]

# DAC decode chunk length in codec frames.
DAC_CHUNK = 2048


class OuteTTS:
    """Stateful OuteTTS 1.0 1B op with batched prefill, CUDA-graph Llama decode, and batched DAC."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: OuteTTSPrecision = "bf16",
        codec_dir: Path | None = None,
        whisper_model_path: Path | None = None,
        default_voice: str = "en-female-1-neutral",
        temperature: float = 0.4,
        repetition_penalty: float = 1.1,
        top_k: int = 40,
        top_p: float = 0.9,
        min_p: float = 0.05,
        max_length: int = 8192,
        max_speaker_cache: int = 64,
    ) -> None:
        if precision not in ("bf16", "fp16", "fp32"):
            raise ValueError(f"Unsupported OuteTTS precision {precision!r}")
        if temperature < 0:
            raise ValueError(f"OuteTTS temperature must be non-negative, got {temperature!r}")
        if repetition_penalty <= 0:
            raise ValueError(f"OuteTTS repetition_penalty must be positive, got {repetition_penalty!r}")
        if top_k <= 0:
            raise ValueError(f"OuteTTS top_k must be positive, got {top_k!r}")
        if not (0.0 < top_p <= 1.0):
            raise ValueError(f"OuteTTS top_p must be in (0, 1], got {top_p!r}")
        if not (0.0 <= min_p <= 1.0):
            raise ValueError(f"OuteTTS min_p must be in [0, 1], got {min_p!r}")
        if max_length <= 0:
            raise ValueError(f"OuteTTS max_length must be positive, got {max_length!r}")
        if max_speaker_cache <= 0:
            raise ValueError(f"OuteTTS max_speaker_cache must be positive, got {max_speaker_cache!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: OuteTTSPrecision = precision
        self.codec_dir = Path(codec_dir) if codec_dir is not None else None
        self.whisper_model_path = Path(whisper_model_path) if whisper_model_path is not None else None
        self.default_voice = default_voice
        self.temperature = float(temperature)
        self.repetition_penalty = float(repetition_penalty)
        self.top_k = int(top_k)
        self.top_p = float(top_p)
        self.min_p = float(min_p)
        self.max_length = int(max_length)
        self.max_speaker_cache = int(max_speaker_cache)
        self._interface = None
        self._whisper = None
        self._device = None
        self._dtype = None
        self._preset_speakers: OrderedDict[str, dict] = OrderedDict()
        self._ref_speakers: RefCache[dict] = RefCache(max_entries=self.max_speaker_cache)

    def _load(self):
        if self._interface is not None:
            return self._interface
        import outetts

        if not self.model_dir.is_dir() or not (self.model_dir / "config.json").is_file():
            raise FileNotFoundError(f"OuteTTS model directory not found: {self.model_dir}")
        codec_root = self.codec_dir if self.codec_dir is not None else self.model_dir
        codec_path = codec_root / CODEC_WEIGHTS if codec_root.is_dir() else codec_root
        if not codec_path.is_file():
            raise FileNotFoundError(f"OuteTTS DAC codec weights not found at {codec_path}")
        if self.checkpoint is not None and not self.checkpoint.is_file():
            raise FileNotFoundError(f"OuteTTS checkpoint not found at {self.checkpoint}")

        device, dtype = resolve_device_dtype(self.precision)
        interface = outetts.Interface(
            outetts.ModelConfig(
                model_path=str(self.model_dir),
                tokenizer_path=str(self.model_dir),
                interface_version=outetts.InterfaceVersion.V3,
                backend=outetts.Backend.HF,
                device=str(device),
                dtype=dtype,
                audio_codec_path=str(codec_path),
                additional_model_config={"local_files_only": True},
            )
        )
        if self.checkpoint is not None:
            from safetensors.torch import load_file

            state = {
                k: v.to(dtype=dtype) if v.is_floating_point() else v
                for k, v in load_file(str(self.checkpoint), device="cpu").items()
            }
            interface.model.model.load_state_dict(state)
        interface.model.model.eval()
        interface.check_generation_max_length(self.max_length)
        self._device = device
        self._dtype = dtype
        self._interface = interface
        return interface

    def _load_whisper(self):
        if self._whisper is not None:
            return self._whisper
        import whisper

        if self.whisper_model_path is not None:
            if not self.whisper_model_path.is_file():
                raise FileNotFoundError(
                    f"OuteTTS voice cloning requires local Whisper checkpoint at {self.whisper_model_path}"
                )
            self._whisper = whisper.load_model(str(self.whisper_model_path), device=self._device)
        elif (self.model_dir / "whisper.pt").is_file():
            self._whisper = whisper.load_model(str(self.model_dir / "whisper.pt"), device=self._device)
        else:
            raise FileNotFoundError("OuteTTS requires a local Whisper checkpoint for custom speakers")
        return self._whisper

    def _speaker(self, interface, reference_audio: bytes | None, voice_id: str | None) -> dict:
        if reference_audio is None:
            preset = voice_id or self.default_voice
            cached = self._preset_speakers.get(preset)
            if cached is not None:
                self._preset_speakers.move_to_end(preset)
                return cached
            speaker = interface.load_default_speaker(preset)
            self._preset_speakers[preset] = speaker
            if len(self._preset_speakers) > self.max_speaker_cache:
                self._preset_speakers.popitem(last=False)
            return speaker

        def _compute_ref(raw: bytes) -> dict:
            from outetts.utils.preprocessing import text_normalizations

            audio_16k, sr = decode_wav_bytes(raw, rate=16000)
            if len(audio_16k) > 20 * sr:
                raise ValueError(
                    "Speaker audio is longer than 20 seconds. Use a shorter clip for best results."
                )
            heard = self._load_whisper().transcribe(audio_16k, word_timestamps=True)
            words = [
                {
                    "word": word["word"].strip(),
                    "start": float(word["start"]),
                    "end": float(word["end"]),
                }
                for segment in heard["segments"]
                for word in segment["words"]
            ]
            return interface.audio_processor.create_speaker_from_dict(
                {
                    "audio": {"bytes": raw},
                    "text": text_normalizations(heard["text"]),
                    "words": words,
                }
            )

        return self._ref_speakers.get_or_compute(reference_audio, _compute_ref)

    def _decode_dac_batch(self, interface, all_codes: list[list[list[int]]]) -> list[bytes]:
        """Length-sorted batched DAC decoding across all rows in the batch."""
        import torch
        from outetts.dac.interface import process_audio_tensor

        codec = interface.audio_codec
        dac_model = codec.model
        hop_length = int(dac_model.hop_length)
        rate = int(codec.sr)
        device = dac_model.device

        order = sorted(range(len(all_codes)), key=lambda i: len(all_codes[i][0]))
        batch_size = len(order)
        n_codebooks = len(all_codes[order[0]])
        lengths = [len(all_codes[i][0]) for i in order]
        max_len = max(lengths)

        padded = torch.zeros((batch_size, n_codebooks, max_len), dtype=torch.int64, device=device)
        for pos, orig_idx in enumerate(order):
            row_len = lengths[pos]
            padded[pos, :, :row_len] = torch.tensor(all_codes[orig_idx], dtype=torch.int64, device=device)

        recons = []
        for start in range(0, max_len, DAC_CHUNK):
            chunk = padded[..., start : start + DAC_CHUNK]
            z = dac_model.quantizer.from_codes(chunk)[0]
            r = dac_model.decode(z)
            recons.append(codec.apply_fade(r))
        decoded = torch.cat(recons, dim=-1)

        outputs: list[bytes] = [b""] * len(all_codes)
        for pos, orig_idx in enumerate(order):
            n_samples = lengths[pos] * hop_length
            wav = decoded[pos : pos + 1, :, :n_samples]
            normalized = process_audio_tensor(wav, sample_rate=rate)
            samples = normalized.flatten().float().cpu().numpy()
            outputs[orig_idx] = encode_wav_bytes(samples, rate)
        return outputs

    def __call__(
        self,
        text: list[str],
        voice_id: list[str | None],
        reference_audio: list[bytes | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(voice_id) == len(reference_audio) == len(seed)):
            raise ValueError("All batched inputs to OuteTTS must have equal length")
        if not text:
            return []
        shared = shared_reference("outetts", reference_audio)

        import torch
        from outetts.utils.chunking import chunk_text

        interface = self._load()
        prompts, device = interface.prompt_processor, interface.model.device
        with gpu_inference_guard(self._device):
            custom = self._speaker(interface, shared, None) if shared is not None else None
            rows = []
            tokens: dict[int, list[list[int] | None]] = {}
            for at, (item_text, item_voice, ref_bytes, item_seed) in enumerate(
                zip(text, voice_id, reference_audio, seed, strict=True)
            ):
                speaker = custom if ref_bytes is not None else self._speaker(interface, None, item_voice)
                mine = []
                for chunk in chunk_text(item_text):
                    # `get_completion_prompt` mutates the speaker dict it is given.
                    prompt = prompts.get_completion_prompt(chunk, copy.deepcopy(speaker))
                    mine.append(prompts.tokenizer.encode(prompt, add_special_tokens=False))
                if not mine:
                    raise ValueError(f"OuteTTS received empty/non-chunkable text at row {at}")
                uniform = torch.rand(
                    (len(mine), self.max_length),
                    dtype=torch.float64,
                    device=device,
                    generator=torch.Generator(device).manual_seed(int(item_seed)),
                ).clamp_(1e-7, 1.0 - 1e-7)
                for chunk_idx, prompt in enumerate(mine):
                    rows.append((at, chunk_idx, prompt, uniform[chunk_idx]))
                tokens[at] = [None] * len(mine)

            if not rows:
                raise ValueError("OuteTTS received empty/non-chunkable text batch")

            # Sort chunks by prompt length so padded KV widths are tight across the batch.
            rows.sort(key=lambda row: len(row[2]))
            generated = _generate(
                interface.model.model,
                [prompt for _, _, prompt, _ in rows],
                torch.stack([draws for _, _, _, draws in rows]),
                self.max_length,
                temperature=self.temperature,
                repetition_penalty=self.repetition_penalty,
                top_k=self.top_k,
                top_p=self.top_p,
                min_p=self.min_p,
                use_cuda_graph=False,
            )
            for (at, chunk_idx, _, _), row_tokens in zip(rows, generated, strict=True):
                tokens[at][chunk_idx] = row_tokens

            all_codes: list[list[list[int]]] = []
            for at in range(len(text)):
                mine = tokens[at]
                if None in mine:
                    raise GenerationLimitError("OuteTTS reached its generation limit")
                codes = prompts.extract_audio_from_tokens([tok for row_toks in mine for tok in row_toks])
                if not codes or not codes[0]:
                    raise RuntimeError("OuteTTS returned no audio")
                all_codes.append(codes)

            return self._decode_dac_batch(interface, all_codes)
