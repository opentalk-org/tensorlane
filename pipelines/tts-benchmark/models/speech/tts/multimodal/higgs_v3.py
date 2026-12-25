"""Higgs Audio v3 TTS: Boson AI's 4B Qwen3-based model with its codec at 24 kHz, 100 languages
(Polish and English included), Boson research licence (non-commercial), clones the voice of
a reference recording and its transcript. Run through mlx-audio's port on MLX's CUDA backend.
"""

import hashlib
import os
import tempfile
from contextlib import contextmanager
from pathlib import Path

from ....audio.wav import encode_wav_bytes
from ....common.runtime import GenerationLimitError, Precision, RefCache
from ..inference import ordered, shared_reference

_MAX_REF_CACHE = 64
_DEFAULT_MEMORY_LIMIT_GB = 16
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "int8", "fp32")


class HiggsV3:
    """Stateful Higgs Audio v3 op: loads MLX weights once from `model_dir` and batches incoming rows."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Precision = "bf16",
        temperature: float = 0.8,
        top_k: int = 50,
        max_new_tokens: int = 1024,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"HiggsV3 does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if temperature < 0.0:
            raise ValueError(f"HiggsV3 `temperature` must be >= 0, got {temperature!r}")
        if top_k < 1:
            raise ValueError(f"HiggsV3 `top_k` must be >= 1, got {top_k!r}")
        if max_new_tokens < 1:
            raise ValueError(f"HiggsV3 `max_new_tokens` must be >= 1, got {max_new_tokens!r}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: Precision = precision
        self.temperature = float(temperature)
        self.top_k = int(top_k)
        self.max_new_tokens = int(max_new_tokens)
        self._model = None
        self._orig_encode_ref = None
        self._ref_cache: RefCache[object] = RefCache(max_entries=_MAX_REF_CACHE)
        self._active_refs: dict[str, bytes] = {}

    def _load(self) -> None:
        os.environ["MLX_USE_CUDA_GRAPHS"] = "0"
        import mlx.core as mx
        from mlx import nn
        from mlx_audio.tts.utils import load

        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"HiggsV3 model directory not found at {self.model_dir}")
        if self.checkpoint is not None and not self.checkpoint.is_file():
            raise FileNotFoundError(f"HiggsV3 checkpoint not found at {self.checkpoint}")

        memory_limit_gb = int(os.environ.get("HIGGS_V3_MEMORY_LIMIT_GB", _DEFAULT_MEMORY_LIMIT_GB))
        mx.set_default_device(mx.gpu)
        mx.set_cache_limit(512 * 1024**2)
        mx.set_memory_limit(memory_limit_gb * 1024**3)
        model = load(str(self.model_dir))
        if self.checkpoint is not None:
            model.load_weights(list(model.sanitize(mx.load(str(self.checkpoint))).items()))
        if self.precision == "int8":
            nn.quantize(model, bits=8)
        else:
            dtype_map = {
                "bf16": mx.bfloat16,
                "fp16": mx.float16,
                "fp32": mx.float32,
            }
            model.set_dtype(dtype_map[self.precision])
        mx.eval(model.parameters())
        orig_encode = model.encode_reference_audio
        self._orig_encode_ref = orig_encode

        def cached_encode(path_or_key: str):
            ref_bytes = self._active_refs.get(path_or_key)
            if ref_bytes is None:
                ref_bytes = Path(path_or_key).read_bytes()
                return self._ref_cache.get_or_compute(ref_bytes, lambda _data: orig_encode(path_or_key))

            def encode_on_miss(data: bytes):
                with tempfile.NamedTemporaryFile(suffix=".wav") as tmp_file:
                    tmp_file.write(data)
                    tmp_file.flush()
                    return orig_encode(tmp_file.name)

            return self._ref_cache.get_or_compute(ref_bytes, encode_on_miss)

        model.encode_reference_audio = cached_encode
        self._model = model

    def __call__(
        self,
        text: list[str],
        reference_audio: list[bytes],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(reference_audio) == len(reference_text) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        shared_reference("Higgs", reference_audio)
        import mlx.core as mx
        import numpy as np

        if self._model is None:
            self._load()
        assert self._model is not None

        # Sort by text length to minimize decode padding waste, then restore original order.
        order = sorted(range(len(text)), key=lambda i: len(text[i]))
        sorted_text = [text[i] for i in order]
        sorted_ref_audio = [reference_audio[i] for i in order]
        sorted_ref_text = [reference_text[i] for i in order]
        sorted_seed = [seed[i] for i in order]

        ref_keys: list[str] = []
        self._active_refs.clear()
        for ref_bytes in sorted_ref_audio:
            ref_key = hashlib.sha256(ref_bytes).hexdigest()
            self._active_refs[ref_key] = ref_bytes
            ref_keys.append(ref_key)
        try:
            with _seeded(self._model, sorted_seed):
                results = list(
                    self._model.batch_generate(
                        sorted_text,
                        ref_audios=ref_keys,
                        ref_texts=sorted_ref_text,
                        temperature=self.temperature,
                        top_k=self.top_k,
                        max_new_tokens=self.max_new_tokens,
                    )
                )
            ordered_outputs: list[bytes | None] = [None] * len(text)
            for result in sorted(results, key=lambda item: item.sequence_idx):
                if result.token_count >= self.max_new_tokens:
                    raise GenerationLimitError("Higgs Audio v3 reached its generation limit")
                row = int(result.sequence_idx)
                if not 0 <= row < len(order) or ordered_outputs[order[row]] is not None:
                    raise RuntimeError(f"Invalid Higgs sequence index: {row}")
                orig_idx = order[row]
                ordered_outputs[orig_idx] = encode_wav_bytes(
                    np.asarray(result.audio), int(result.sample_rate)
                )
            if any(out is None for out in ordered_outputs):
                missing = [i for i, out in enumerate(ordered_outputs) if out is None]
                raise RuntimeError(f"Higgs Audio v3 batch_generate omitted outputs for rows {missing}")
            return ordered(ordered_outputs)
        finally:
            self._active_refs.clear()
            mx.clear_cache()


@contextmanager
def _seeded(model, seeds: list[int]):
    """Per-row deterministic sampling for `batch_generate`."""
    import mlx.core as mx
    from mlx_audio.tts.models.higgs_audio_v3 import generation
    from mlx_audio.tts.models.higgs_audio_v3 import model as upstream

    streams = [mx.random.key(row_seed) for row_seed in seeds]
    step = model._step_batch_sampler
    rows: dict[int, int] = {}
    next_row = 0

    def step_rows(logits, states, **sampling):
        nonlocal next_row
        for state in states:
            sid = id(state)
            if sid not in rows:
                row_idx = getattr(state, "sequence_idx", None)
                if row_idx is None:
                    row_idx = next_row
                    next_row += 1
                rows[sid] = int(row_idx)

        def sample(logits, *, temperature, top_p, top_k):
            logits_f32 = logits.astype(mx.float32)
            if temperature <= 1e-5 or top_k == 1:
                return mx.argmax(logits_f32, axis=-1).astype(mx.int32)
            logits_f32 = generation._apply_top_p(
                generation._apply_top_k(logits_f32 / float(temperature), top_k), top_p
            )
            sampled = []
            for at, state in enumerate(states):
                row = rows[id(state)]
                streams[row], key = mx.random.split(streams[row])
                sampled.append(mx.random.categorical(logits_f32[at], axis=-1, key=key))
            return mx.stack(sampled).astype(mx.int32)

        upstream.sample_batch = sample
        return step(logits, states, **sampling)

    sample_batch = upstream.sample_batch
    model._step_batch_sampler = step_rows
    try:
        yield
    finally:
        upstream.sample_batch = sample_batch
        del model._step_batch_sampler
