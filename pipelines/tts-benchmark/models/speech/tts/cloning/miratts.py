"""MiraTTS: Yatharth Sharma's 0.5B BiCodec speech language model served by lmdeploy's
TurboMind and upsampled to 48 kHz (English and Chinese, zero-shot voice cloning).

Loads weights and codec decoders directly from `model_dir` (and optional `checkpoint` /
`codec_dir`), caches encoded reference audio contexts on `self` via `RefCache` in memory
without `/tmp` audio files, and runs batched TurboMind `pipe(prompts, gen_config=...)`
followed by length-bucketed batched BiCodec + upsampler decoding.
"""

from __future__ import annotations

import atexit
import os
import re
import tempfile
from pathlib import Path
from typing import Literal
from unittest.mock import patch

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    RefCache,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..inference import ordered, shared_reference

WEIGHTS = "model.safetensors"
SAMPLE_RATE = 48000
REF_SAMPLE_RATE = 16000
SUPPORTED_LANGUAGES = frozenset({"en", "zh"})
_SUPPORTED_PRECISIONS = ("bf16", "fp16")
_LMDEPLOY_DTYPES = {"bf16": "bfloat16", "fp16": "float16"}
_SPEECH_TOKEN_RE = re.compile(r"<\|speech_token_(\d+)\|>")
_CONTEXT_TOKEN_RE = re.compile(r"<\|context_token_(\d+)\|>")


class MiraTTS:
    """Stateful MiraTTS voice-cloning op: batched lmdeploy TurboMind + in-memory codec cache."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        codec_dir: Path | None = None,
        precision: Literal["bf16", "fp16"] = "bf16",
        temperature: float = 0.8,
        top_p: float = 0.95,
        top_k: int = 50,
        min_p: float = 0.05,
        repetition_penalty: float = 1.2,
        max_new_tokens: int = 1024,
        max_cache_entries: int = 64,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"MiraTTS TurboMind does not support precision {precision!r}; "
                f"expected one of {_SUPPORTED_PRECISIONS}"
            )
        if temperature <= 0:
            raise ValueError(f"temperature must be positive, got {temperature}")
        if not 0 < top_p <= 1.0:
            raise ValueError(f"top_p must be in (0, 1], got {top_p}")
        if top_k < 0:
            raise ValueError(f"top_k must be non-negative, got {top_k}")
        if not 0.0 <= min_p <= 1.0:
            raise ValueError(f"min_p must be in [0, 1], got {min_p}")
        if repetition_penalty <= 0:
            raise ValueError(f"repetition_penalty must be positive, got {repetition_penalty}")
        if max_new_tokens <= 0:
            raise ValueError(f"max_new_tokens must be positive, got {max_new_tokens}")
        if max_cache_entries <= 0:
            raise ValueError(f"max_cache_entries must be positive, got {max_cache_entries}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.codec_dir = Path(codec_dir) if codec_dir is not None else None
        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"MiraTTS model_dir not found: {self.model_dir}")
        resolved_codec_dir = self.codec_dir if self.codec_dir is not None else self.model_dir
        if not resolved_codec_dir.is_dir():
            raise FileNotFoundError(f"MiraTTS codec_dir not found: {resolved_codec_dir}")
        if self.checkpoint is not None:
            if not self.checkpoint.is_file():
                raise FileNotFoundError(f"MiraTTS checkpoint not found: {self.checkpoint}")
            if not (self.model_dir / WEIGHTS).is_file():
                raise FileNotFoundError(
                    f"MiraTTS checkpoint override requires {WEIGHTS!r} in {self.model_dir}; "
                    "sharded model directories are not supported for single-file checkpoint swap"
                )

        self.precision: Literal["bf16", "fp16"] = precision
        self.temperature = temperature
        self.top_p = top_p
        self.top_k = top_k
        self.min_p = min_p
        self.repetition_penalty = repetition_penalty
        self.max_new_tokens = max_new_tokens
        self.max_cache_entries = max_cache_entries

        self._device = None
        self._pipe = None
        self._codec = None
        self._gen_config_cls = None
        self._tempdir: tempfile.TemporaryDirectory | None = None
        self._contexts: RefCache[object] = RefCache(max_entries=max_cache_entries)

    def _cleanup_tempdir(self) -> None:
        if self._tempdir is not None:
            self._tempdir.cleanup()
            self._tempdir = None

    def __del__(self) -> None:
        self._cleanup_tempdir()

    def _load(self) -> None:
        import ncodec.codec
        from lmdeploy import GenerationConfig, TurbomindEngineConfig, pipeline

        device, _ = resolve_device_dtype(self.precision)
        if device.type != "cuda":
            raise RuntimeError("MiraTTS TurboMind requires a CUDA device")

        codec_path = self.codec_dir if self.codec_dir is not None else self.model_dir
        if not codec_path.is_dir():
            raise FileNotFoundError(f"MiraTTS codec directory not found: {codec_path}")

        load_dir = self.model_dir
        if self.checkpoint is not None:
            if not (self.model_dir / WEIGHTS).is_file():
                raise FileNotFoundError(
                    f"MiraTTS checkpoint override requires {WEIGHTS!r} in {self.model_dir}"
                )
            self._tempdir = tempfile.TemporaryDirectory(prefix="fg_miratts_")
            atexit.register(self._cleanup_tempdir)
            load_dir = Path(self._tempdir.name)
            for name in os.listdir(self.model_dir):
                target = self.checkpoint.resolve() if name == WEIGHTS else self.model_dir / name
                os.symlink(target, load_dir / name)

        # Load codec before TurboMind so KV cache reservation accounts for codec VRAM.
        with patch.object(ncodec.codec, "snapshot_download", lambda *_a, **_kw: str(codec_path)):
            self._codec = ncodec.codec.TTSCodec()

        backend_config = TurbomindEngineConfig(
            dtype=_LMDEPLOY_DTYPES[self.precision],
            cache_max_entry_count=0.4,
            enable_prefix_caching=False,
        )
        self._pipe = pipeline(str(load_dir), backend_config=backend_config)
        self._gen_config_cls = GenerationConfig
        self._device = device

    def _encode_context(self, ref_bytes: bytes):
        import io
        import tempfile

        try:
            return self._codec.encode(io.BytesIO(ref_bytes))
        except TypeError:
            with tempfile.NamedTemporaryFile(suffix=".wav", delete=True) as tmp:
                tmp.write(ref_bytes)
                tmp.flush()
                return self._codec.encode(tmp.name)

    def _context(self, ref_bytes: bytes):
        return self._contexts.get_or_compute(ref_bytes, self._encode_context)

    def _decode_responses(self, responses: list, contexts: list) -> list[bytes]:
        import torch

        parsed_speech: list[list[int]] = []
        parsed_context: list[list[int]] = []
        for response, ctx in zip(responses, contexts, strict=True):
            if response.finish_reason == "length":
                raise GenerationLimitError(
                    f"MiraTTS reached max_new_tokens={self.max_new_tokens} without stopping"
                )
            speech_ids = [int(tok) for tok in _SPEECH_TOKEN_RE.findall(response.text)]
            if not speech_ids:
                raise RuntimeError("MiraTTS returned no speech tokens")
            parsed_speech.append(speech_ids)
            parsed_context.append(
                [int(tok) for tok in _CONTEXT_TOKEN_RE.findall(ctx)] if isinstance(ctx, str) else []
            )

        decoded_bytes: list[bytes | None] = [None] * len(responses)
        audio_decoder = getattr(self._codec, "audio_decoder", None)
        can_batch_detokenize = audio_decoder is not None and hasattr(audio_decoder, "detokenize")

        buckets: dict[tuple[int, int], list[int]] = {}
        for idx, (s_ids, c_ids) in enumerate(zip(parsed_speech, parsed_context, strict=True)):
            buckets.setdefault((len(s_ids), len(c_ids)), []).append(idx)

        for (_s_len, c_len), bucket_indices in buckets.items():
            if can_batch_detokenize and c_len > 0:
                speech_batch = torch.tensor([parsed_speech[idx] for idx in bucket_indices], dtype=torch.long)
                context_batch = torch.tensor(
                    [parsed_context[idx] for idx in bucket_indices], dtype=torch.long
                )
                wav_batch = audio_decoder.detokenize(
                    speech_tokens=speech_batch,
                    context_tokens=context_batch,
                )
                wav_tensor = torch.as_tensor(wav_batch).detach().float().cpu()
                if wav_tensor.ndim == 3:
                    wav_tensor = wav_tensor.squeeze(1)
                elif wav_tensor.ndim == 1:
                    wav_tensor = wav_tensor.unsqueeze(0)
                wav_np = wav_tensor.numpy()
                for samples, idx in zip(wav_np, bucket_indices, strict=True):
                    decoded_bytes[idx] = encode_wav_bytes(samples, SAMPLE_RATE)
            else:
                raise NotImplementedError("MiraTTS requires a batch-capable audio decoder and context tokens")

        return ordered(decoded_bytes)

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
        shared = shared_reference("miratts", reference_audio)
        for row_lang in language:
            base = row_lang.strip().lower().split("-")[0]
            if base not in SUPPORTED_LANGUAGES:
                raise ValueError(
                    f"MiraTTS does not support language {row_lang!r}; "
                    f"supported: {sorted(SUPPORTED_LANGUAGES)}"
                )

        if self._pipe is None:
            self._load()

        n = len(text)
        order = sorted(range(n), key=lambda i: len(text[i]))
        outputs: list[bytes | None] = [None] * n

        with gpu_inference_guard(self._device):
            contexts = [self._context(shared)] * len(order)
            prompts = [
                self._codec.format_prompt(text[i], ctx, None) for i, ctx in zip(order, contexts, strict=True)
            ]
            gen_configs = [
                self._gen_config_cls(
                    random_seed=seed[i],
                    do_sample=True,
                    temperature=self.temperature,
                    top_p=self.top_p,
                    top_k=self.top_k,
                    min_p=self.min_p,
                    repetition_penalty=self.repetition_penalty,
                    max_new_tokens=self.max_new_tokens,
                )
                for i in order
            ]
            responses = self._pipe(prompts, gen_config=gen_configs, do_preprocess=False)
            ordered_wavs = self._decode_responses(responses, contexts)
            for orig_idx, wav_bytes in zip(order, ordered_wavs, strict=True):
                outputs[orig_idx] = wav_bytes

        return ordered(outputs)
