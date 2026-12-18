"""Audio8's published MLX checkpoint on MLX's CUDA backend."""

from pathlib import Path

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import GenerationLimitError, Precision, RefCache
from ..autoregressive import validate_references

MAX_REF_CACHE = 64
_VALID_PRECISIONS = ("bf16", "fp16", "int8", "fp32")


class Audio8:
    """Stateful Audio8 MLX op: loads weights from `model_dir` once per worker and caches
    encoded reference codes on CPU keyed by content hash."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Precision = "bf16",
        temperature: float = 0.7,
        top_p: float = 0.9,
        top_k: int = 50,
        max_new_tokens: int = 1024,
    ) -> None:
        if precision not in _VALID_PRECISIONS:
            raise ValueError(f"Unsupported precision {precision!r}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision = precision
        self.temperature = temperature
        self.top_p = top_p
        self.top_k = top_k
        self.max_new_tokens = max_new_tokens
        self.model = None
        self._ref_cache: RefCache[tuple[object, object]] = RefCache(max_entries=MAX_REF_CACHE)

    def _load(self) -> None:
        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"Audio8 model_dir not found locally: {self.model_dir}")
        import mlx.core as mx
        from mlx import nn
        from mlx_audio.tts.utils import load

        mx.set_default_device(mx.gpu)
        mx.set_cache_limit(512 * 1024**2)
        mx.set_memory_limit(16 * 1024**3)
        model = load(str(self.model_dir))
        if self.checkpoint is not None:
            model.load_weights(str(self.checkpoint))
        if self.precision == "int8":
            nn.quantize(model, bits=8)
        else:
            dtype = {
                "bf16": mx.bfloat16,
                "fp16": mx.float16,
                "fp32": mx.float32,
            }[self.precision]
            model.set_dtype(dtype)
        self.model = model

    def _reference_codes(self, references):
        import mlx.core as mx
        import numpy as np

        def encode(missing):
            waves = [decode_wav_bytes(data, rate=self.model.sample_rate)[0] for data in missing]
            padded = np.zeros((len(waves), max(map(len, waves))), dtype=np.float32)
            for i, wave in enumerate(waves):
                padded[i, : len(wave)] = wave
            words, lengths = self.model.codec.encode(mx.array(padded), mx.array(list(map(len, waves))))
            mx.eval(words, lengths)
            return [
                row[:, :count].copy()
                for row, count in zip(np.asarray(words), np.asarray(lengths), strict=True)
            ]

        return self._ref_cache.get_many(references, encode)

    def __call__(
        self,
        text: list[str],
        reference_audio: list[bytes | None],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(reference_audio) == len(reference_text) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        validate_references(reference_audio, reference_text)
        if self.model is None:
            self._load()

        import mlx.core as mx
        import numpy as np

        model = self.model
        n = len(text)
        outputs: list[bytes | None] = [None] * n
        groups: dict[bool, list[int]] = {}
        for i in range(n):
            groups.setdefault(bool(reference_audio[i]), []).append(i)

        # MLX worker env has no PyTorch; release MLX GPU cache on exit (including OOM).
        try:
            for referenced, indices in groups.items():
                # Sort by text length to minimize padding waste, then restore original indices.
                ordered = sorted(indices, key=lambda i: len(text[i]))
                prompts = [model._prompt_segments(text[i], reference_text[i], referenced) for i in ordered]
                codes, lengths = None, None
                if referenced:
                    codes = self._reference_codes([reference_audio[i] for i in ordered])
                    lengths = np.asarray([code.shape[-1] for code in codes])
                model.model._sample = _sampler([seed[i] for i in ordered])
                try:
                    generated = model.model.generate_codes(
                        [prefix for prefix, _ in prompts],
                        [suffix for _, suffix in prompts],
                        codes,
                        lengths,
                        max_new_tokens=self.max_new_tokens,
                        temperature=self.temperature,
                        top_p=self.top_p,
                        top_k=self.top_k,
                        seed=0,
                    )
                finally:
                    if hasattr(model.model, "_sample"):
                        del model.model._sample
                counts = np.asarray((generated[:, 0] >= 0).sum(axis=-1))
                if (counts <= 0).any():
                    raise RuntimeError("Audio8 returned no audio")
                if (counts >= self.max_new_tokens).any():
                    raise GenerationLimitError("Audio8 reached its audio-token limit")
                waves = np.asarray(model.codec.decode(mx.maximum(generated, 0)).astype(mx.float32))
                if waves.shape != (
                    len(ordered),
                    generated.shape[-1] * model.codec.frame_length,
                ):
                    raise ValueError("Unexpected Audio8 codec output shape")
                for i, wave, count in zip(ordered, waves, counts, strict=True):
                    outputs[i] = encode_wav_bytes(
                        wave[: int(count) * model.codec.frame_length],
                        int(model.sample_rate),
                    )
        finally:
            mx.clear_cache()
        return [out for out in outputs if out is not None]


def _sampler(seeds: list[int]):
    """The model's categorical sampler with one random stream per row, not one per batch."""
    import mlx.core as mx

    streams = [mx.random.key(seed) for seed in seeds]
    eps = 1e-7

    def sample(scores, _):
        rows = []
        for row in range(len(streams)):
            streams[row], key = mx.random.split(streams[row])
            rows.append(mx.random.uniform(low=eps, high=1.0 - eps, shape=scores.shape[1:], key=key))
        probs = mx.softmax(scores.astype(mx.float32), axis=-1)
        return mx.argmax(probs / -mx.log(mx.stack(rows)), axis=-1).astype(mx.int64)

    return sample
