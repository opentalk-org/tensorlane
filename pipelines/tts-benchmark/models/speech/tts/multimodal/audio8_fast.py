"""Audio8 TTS 0.6B (compiled): the 601M Audio8 TTS Preview 0.6B weights, a dual-autoregressive
model with its own 44.1 kHz codec. 11 languages (Polish and English included), Apache 2.0,
clones the voice of a reference recording and its transcript.

Runs the model's dual-AR decoding loop over upstream's modules (`Steps`) with batched KV cache
and optional CUDA graph capture, sized dynamically to the incoming batch. Each take
attends to its own prompt only and draws from its own per-row RNG seed.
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
from ..autoregressive import (
    decode_audio8,
    reference_codes,
    validate_references,
)
from .audio8_steps import Steps

MAX_REF_CACHE = 64
_VALID_PRECISIONS = ("bf16", "fp16", "int8", "fp32")


def _maybe_quantize_int8(model, precision: str) -> None:
    if precision != "int8":
        return
    from torchao.quantization import int8_weight_only, quantize_

    quantize_(model, int8_weight_only())


class Audio8Fast:
    """Stateful Audio8 0.6B op with batched KV-cache GPU decoding and CPU-offloaded reference cache."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Precision = "bf16",
        max_new_tokens: int = 1024,
        temperature: float = 0.7,
        top_p: float = 0.9,
        top_k: int = 50,
        compile_step: bool = False,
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
        self.compile_step = compile_step
        self.model = None
        self.processor = None
        self._device = None
        self._dtype = None
        self._steps: Steps | None = None
        self._ref_cache: RefCache[object] = RefCache(max_entries=MAX_REF_CACHE)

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

    def _reference_codes(self, references):
        rate = int(self.model.config.codec_sample_rate)
        with autocast_ctx(self._device, self._dtype):
            return reference_codes(self._ref_cache, references, self.model.encode_audio, rate, self._device)

    def _prompt(self, text: str, codes, ref_text: str | None):
        words: dict[str, object] = {"text": [text]}
        if codes is not None:
            words.update(reference_text=[ref_text], reference_codes=[codes.long()])
        (prompt,), _ = self.model._prepare_prompt(**self.processor(**words))
        if prompt.shape[1] >= self.model.config.max_seq_len:
            raise ValueError(
                f"Prompt length {prompt.shape[1]} must be smaller than {self.model.config.max_seq_len}"
            )
        return prompt

    def _get_steps(self, rows: int, prompt_width: int) -> "Steps":
        # Padding occupies physical slots but must never shorten another row's context.
        width = max(self.model.config.max_seq_len, prompt_width + self.max_new_tokens)
        if self._steps is None or self._steps.rows != rows or self._steps.keys[0].shape[2] < width:
            # Free previous KV-cache/CUDA-graph buffers before allocating new ones.
            self._steps = None
            if self._device is not None and self._device.type == "cuda":
                import torch

                torch.cuda.empty_cache()
            self._steps = Steps(
                self.model,
                rows=rows,
                cache_width=width,
                max_new_tokens=self.max_new_tokens,
                temperature=self.temperature,
                top_p=self.top_p,
                top_k=self.top_k,
                use_cuda_graph=self.compile_step,
            )
        return self._steps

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

        model = self.model
        n = len(text)
        outputs: list[bytes | None] = [None] * n
        with gpu_inference_guard(self._device):
            refs = self._reference_codes(reference_audio)
            prompts = [self._prompt(text[i], refs[i], reference_text[i]) for i in range(n)]
            steps = self._get_steps(n, max(prompt.shape[1] for prompt in prompts))
            try:
                made = steps.generate(prompts, seed)
                if any(row is None for row in made):
                    raise GenerationLimitError("Audio8 reached its generation limit")
                waves, lengths = decode_audio8(model, made)
                for i, (wave, size) in enumerate(zip(waves, lengths, strict=True)):
                    outputs[i] = encode_wav_bytes(wave[:size], int(model.config.codec_sample_rate))
            except BaseException:
                self._steps = None
                raise
        return [out for out in outputs if out is not None]
