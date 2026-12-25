"""Hojo-TTS-Light 80M: HojoAI's 167M ONNX voice-cloning model (89.4M language model, 20.3M codec
encoder, 45.0M decoder, 12.0M speaker encoder) at 24 kHz, Chinese and English (no Polish),
Apache 2.0, clones the voice of a reference recording and its transcript.

Keeps ONNX KV caches resident on GPU via IO binding, limits ORT thread counts, and caches
encoded reference codes and speaker embeddings on `self` via `RefCache` so cache hits touch
zero temporary files.
"""

from __future__ import annotations

import tempfile
from pathlib import Path

from ....audio.wav import encode_wav_bytes
from ....common.runtime import GenerationLimitError, RefCache
from ..inference import single_only
from .hojo_40m import _load_hojo_onnx, _sample

WEIGHTS = "Hojo-TTS-Light-llm.onnx"
SUPPORTED_LANGUAGES = frozenset({"en", "zh"})
MAX_REF_CACHE = 64


class Hojo80M:
    """Stateful Hojo-TTS-Light 80M ONNX voice-cloning op with GPU KV-cache IO binding and
    instance-scoped `RefCache`."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        runtime_path: Path | None = None,
        max_new_tokens: int = 2048,
        min_new_tokens: int = 10,
        temperature: float = 0.8,
        top_p: float = 0.95,
        repetition_penalty: float = 1.1,
        intra_op_threads: int = 1,
        inter_op_threads: int = 1,
    ) -> None:
        if max_new_tokens <= 0:
            raise ValueError(f"max_new_tokens must be positive, got {max_new_tokens}")
        if min_new_tokens < 0 or min_new_tokens > max_new_tokens:
            raise ValueError(f"min_new_tokens must be in [0, {max_new_tokens}], got {min_new_tokens}")
        if temperature < 0.0:
            raise ValueError(f"temperature must be >= 0.0, got {temperature}")
        if not 0.0 < top_p <= 1.0:
            raise ValueError(f"top_p must be in (0.0, 1.0], got {top_p}")
        if repetition_penalty <= 0.0:
            raise ValueError(f"repetition_penalty must be > 0.0, got {repetition_penalty}")
        if intra_op_threads <= 0 or inter_op_threads <= 0:
            raise ValueError("intra_op_threads and inter_op_threads must be positive")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.runtime_path = Path(runtime_path) if runtime_path is not None else None
        self.max_new_tokens = max_new_tokens
        self.min_new_tokens = min_new_tokens
        self.temperature = temperature
        self.top_p = top_p
        self.repetition_penalty = repetition_penalty
        self.intra_op_threads = intra_op_threads
        self.inter_op_threads = inter_op_threads
        self._model = None
        self._runtime: dict | None = None
        self._orig_encode_ref = None
        self._orig_encode_spk = None
        self._ref_cache: RefCache[tuple[object, object]] = RefCache(MAX_REF_CACHE)
        self._active_ref_features: tuple[object, object] | None = None
        self._active_rng = None

    def _load(self) -> None:
        model, runtime = _load_hojo_onnx(
            self.model_dir,
            self.checkpoint,
            "hojo_onnx_model_80m",
            self.intra_op_threads,
            self.inter_op_threads,
            self.runtime_path,
        )
        self._orig_encode_ref = model._encode_ref_codes
        self._orig_encode_spk = model._encode_speaker

        def cached_ref_codes(path):
            if self._active_ref_features is not None:
                return self._active_ref_features[0]
            return self._orig_encode_ref(path)

        def cached_speaker(path):
            if self._active_ref_features is not None:
                return self._active_ref_features[1]
            return self._orig_encode_spk(path)

        model._encode_ref_codes = cached_ref_codes
        model._encode_speaker = cached_speaker
        model._generate_coarse_tokens = _tokens_on_gpu(model, lambda: self._active_rng)
        self._model = model
        self._runtime = runtime

    def _encode_reference(self, ref_bytes: bytes) -> tuple[object, object]:
        def compute(raw: bytes) -> tuple[object, object]:
            with tempfile.NamedTemporaryFile(suffix=".wav") as tmp:
                tmp.write(raw)
                tmp.flush()
                return self._orig_encode_ref(tmp.name), self._orig_encode_spk(tmp.name)

        return self._ref_cache.get_or_compute(ref_bytes, compute)

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        single_only("hojo_80m", text, language, reference_audio, reference_text, seed)
        if not (len(text) == len(language) == len(reference_audio) == len(reference_text) == len(seed)):
            raise ValueError("All batched input lists must have equal length")
        if not text:
            return []
        if self._model is None:
            self._load()

        import numpy as np

        model = self._model
        # Existing file path passed on cache hits so `model.generate` never writes a temp file;
        # our hooked `_encode_ref_codes` / `_encode_speaker` return cached numpy features directly.
        sentinel_path = str(self.model_dir / "config.json")
        row_text, row_lang, ref_bytes, ref_text, row_seed = (
            text[0],
            language[0],
            reference_audio[0],
            reference_text[0],
            seed[0],
        )
        lang_base = row_lang.lower().split("-", 1)[0]
        if lang_base not in SUPPORTED_LANGUAGES:
            raise ValueError(f"Hojo-TTS-Light 80M does not support language {row_lang!r}")
        if not ref_bytes:
            raise ValueError("Hojo-TTS-Light 80M requires non-empty reference_audio bytes")

        self._active_ref_features = self._encode_reference(ref_bytes)
        masked_seed = int(row_seed) & 0xFFFFFFFF
        self._active_rng = np.random.RandomState(masked_seed)
        try:
            samples = model.generate(
                row_text,
                seed=masked_seed,
                prompt_speech=sentinel_path,
                prompt_text=ref_text or "",
                max_new_tokens=self.max_new_tokens,
                min_new_tokens=self.min_new_tokens,
                temperature=self.temperature,
                top_p=self.top_p,
                repetition_penalty=self.repetition_penalty,
            )
        finally:
            self._active_ref_features = None
            self._active_rng = None
        return [encode_wav_bytes(samples, int(model.sample_rate))]


def _tokens_on_gpu(model, get_rng):
    """`_generate_coarse_tokens` with ONNX KV cache kept resident on GPU and per-row RNG."""
    import numpy as np

    outputs = [output.name for output in model.lm.get_outputs()]
    cache_at = model._lm_past_start
    on_gpu = model.lm.get_providers()[0] == "CUDAExecutionProvider"
    cache_inputs = [
        f"past_key_values.{layer}.{part}" for layer in range(model.num_layers) for part in ("key", "value")
    ]

    def step(token_ids, position: int, cached):
        binding = model.lm.io_binding()
        binding.bind_cpu_input("inputs_embeds", model.token_embedding[token_ids].astype(np.float32))
        positions = np.arange(position, position + token_ids.shape[1], dtype=np.int64)[None, :]
        binding.bind_cpu_input("position_ids", positions)
        for at, name in enumerate(cache_inputs):
            if cached is None:
                binding.bind_cpu_input(name, np.zeros((1, 1, 0, 128), dtype=np.float32))
            else:
                binding.bind_ortvalue_input(name, cached[at])
        for at, name in enumerate(outputs):
            binding.bind_output(name, "cuda" if on_gpu and at >= cache_at else "cpu")
        model.lm.run_with_iobinding(binding)
        made = binding.get_outputs()
        return (
            made[model._lm_logits_index].numpy(),
            made[model._lm_hidden_index].numpy(),
            made[cache_at:],
        )

    def generate(
        input_ids,
        *,
        max_new_tokens: int,
        min_new_tokens: int,
        temperature: float = 0.8,
        top_p: float = 0.95,
        repetition_penalty: float = 1.1,
    ):
        rng = get_rng() or np.random.RandomState(0)
        length = input_ids.shape[1]
        logits, hidden, cached = step(input_ids, 0, None)
        hidden_states, generated = [hidden], []
        ended = False
        while True:
            token = _sample(
                logits[0, -1],
                generated,
                rng,
                temperature=temperature,
                top_p=top_p,
                repetition_penalty=repetition_penalty,
            )
            generated.append(token)
            ended = len(generated) >= min_new_tokens and token == model.speech_end_id
            if ended or len(generated) >= max_new_tokens:
                break
            logits, hidden, cached = step(
                np.array([[token]], dtype=np.int64), length + len(generated) - 1, cached
            )
            hidden_states.append(hidden)
        if not ended:
            raise GenerationLimitError("Hojo-TTS-Light 80M reached its generation limit")
        return np.array(generated, dtype=np.int64), np.concatenate(hidden_states, axis=1)

    return generate
