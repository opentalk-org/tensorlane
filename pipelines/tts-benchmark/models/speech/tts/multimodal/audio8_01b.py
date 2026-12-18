"""Audio8 TTS Preview 0.1B: a 170M dual-autoregressive model on a Falcon-H1 (Mamba and
attention) backbone with the 44.1 kHz Audio8 codec. Runs batched Transformers generation
with per-row RNG streams under `gpu_inference_guard`.
"""

from pathlib import Path

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    Precision,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..autoregressive import decode_audio8
from .audio8_fast import _maybe_quantize_int8
from .audio8_realistic import _sampler

_VALID_PRECISIONS = ("bf16", "fp16", "int8", "fp32")


class Audio8_01B:
    """Stateful Audio8 0.1B op (Falcon-H1 hybrid backbone) with batched Transformers decoding."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Precision = "bf16",
        max_new_tokens: int = 1024,
        temperature: float = 0.7,
        top_p: float = 0.9,
        top_k: int = 50,
    ) -> None:
        if precision not in _VALID_PRECISIONS:
            raise ValueError(f"Unsupported precision {precision!r}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision = precision
        self.max_new_tokens = max_new_tokens
        self.temperature = temperature
        self.top_p = top_p
        self.top_k = top_k
        self.model = None
        self.processor = None
        self._device = None
        self._dtype = None

    def _load(self) -> None:
        from transformers import AutoModel, AutoProcessor

        device, dtype = resolve_device_dtype(self.precision)
        self.processor = AutoProcessor.from_pretrained(
            str(self.model_dir), trust_remote_code=True, local_files_only=True
        )
        model = (
            AutoModel.from_pretrained(
                str(self.model_dir),
                trust_remote_code=True,
                dtype=dtype,
                local_files_only=True,
            )
            .eval()
            .to(device)
        )
        if self.checkpoint is not None:
            from safetensors.torch import load_file

            model.load_state_dict(load_file(str(self.checkpoint)))
        _maybe_quantize_int8(model, self.precision)
        self.model = model
        self._device = device
        self._dtype = dtype

    def __call__(
        self,
        text: list[str],
        seed: list[int],
    ) -> list[bytes]:
        if not text:
            return []
        if len(text) != len(seed):
            raise ValueError("Mismatched batch lengths")
        if self.model is None:
            self._load()

        model, processor = self.model, self.processor
        n = len(text)
        outputs: list[bytes | None] = [None] * n
        ordered = sorted(range(n), key=lambda i: len(text[i]))

        with gpu_inference_guard(self._device):
            model._sample = _sampler([seed[i] for i in ordered], model.device)
            try:
                inputs = {
                    name: value.to(model.device)
                    for name, value in processor(text=[text[i] for i in ordered]).items()
                }
                with autocast_ctx(self._device, self._dtype):
                    generated = model.generate(
                        **inputs,
                        do_sample=True,
                        return_dict_in_generate=True,
                        max_new_tokens=self.max_new_tokens,
                        temperature=self.temperature,
                        top_p=self.top_p,
                        top_k=self.top_k,
                    )
                waveforms, lengths = decode_audio8(model, generated.codes)
            finally:
                if hasattr(model, "_sample"):
                    del model._sample

            for row, i in enumerate(ordered):
                if not bool(generated.finished[row]):
                    raise GenerationLimitError("Audio8 0.1B reached its generation limit")
                samples = waveforms[row, : int(lengths[row])].float().cpu().numpy()
                outputs[i] = encode_wav_bytes(samples, int(model.config.codec_sample_rate))
        return [out for out in outputs if out is not None]
