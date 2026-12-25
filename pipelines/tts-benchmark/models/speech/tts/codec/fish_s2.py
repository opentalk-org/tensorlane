"""Fish Speech S2-Pro: Fish Audio's 4B dual-autoregressive model with a DAC codec at 44.1 kHz,
80+ languages (Polish and English included), research licence (non-commercial),
clones the voice of a reference recording and its transcript.

Runs the model's dual-AR decoding loop over the incoming batch with dynamic KV-cache
growth, optional CUDA graph capture (`Steps`), per-row RNG, and CPU-offloaded reference codes cache.
"""

from pathlib import Path

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    Precision,
    RefCache,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..autoregressive import reference_codes, validate_references
from ..multimodal.audio8_fast import _maybe_quantize_int8
from .fish_s2_decode import (
    _codes,
    _conversation,
    _decode_batch,
    _prompt,
)

# The chunks of a take draw from seeds this far apart.
CHUNK_SEED = 1_000_003
MAX_REF_CACHE = 64
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "int8", "fp32")


class FishS2:
    """Stateful Fish Speech S2-Pro op with batched dual-AR KV-cache engine and CPU-offloaded
    reference codes cache."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        codec_path: Path | None = None,
        precision: Precision = "bf16",
        max_new_tokens: int = 1024,
        top_p: float = 0.7,
        top_k: int = 30,
        temperature: float = 0.7,
        chunk_length: int = 200,
        compile_step: bool = False,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"FishS2 does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if max_new_tokens < 1:
            raise ValueError(f"FishS2 `max_new_tokens` must be >= 1, got {max_new_tokens!r}")
        if not (0.0 < top_p <= 1.0):
            raise ValueError(f"FishS2 `top_p` must be in (0, 1], got {top_p!r}")
        if top_k < 1:
            raise ValueError(f"FishS2 `top_k` must be >= 1, got {top_k!r}")
        if temperature < 0.0:
            raise ValueError(f"FishS2 `temperature` must be >= 0, got {temperature!r}")
        if chunk_length < 1:
            raise ValueError(f"FishS2 `chunk_length` must be >= 1, got {chunk_length!r}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.codec_path = Path(codec_path) if codec_path is not None else self.model_dir / "codec.pth"
        self.precision: Precision = precision
        self.max_new_tokens = int(max_new_tokens)
        self.top_p = float(top_p)
        self.top_k = int(top_k)
        self.temperature = float(temperature)
        self.chunk_length = int(chunk_length)
        self.compile_step = bool(compile_step)
        self.transformer = None
        self._codec = None
        self._device = None
        self.sample_rate: int = 44100
        self._ref_cache: RefCache[object] = RefCache(max_entries=MAX_REF_CACHE)

    def _load(self) -> None:
        import torch
        from fish_speech.models.text2semantic.inference import load_codec_model
        from fish_speech.models.text2semantic.llama import DualARTransformer

        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"FishS2 model directory not found at {self.model_dir}")
        if not self.codec_path.is_file():
            raise FileNotFoundError(f"FishS2 codec checkpoint not found at {self.codec_path}")
        if self.checkpoint is not None and not self.checkpoint.is_file():
            raise FileNotFoundError(f"FishS2 checkpoint not found at {self.checkpoint}")

        device, dtype = resolve_device_dtype(self.precision)
        model = DualARTransformer.from_pretrained(self.model_dir, load_weights=True)
        codec = load_codec_model(self.codec_path, "cpu", dtype)
        # Drop upstream's large causal masks; the adapter masks by position.
        if hasattr(model, "causal_mask"):
            del model.causal_mask
        for module in codec.modules():
            if "causal_mask" in module._buffers:
                del module.causal_mask
        if self.checkpoint is not None:
            from safetensors.torch import load_file

            model.load_state_dict(load_file(str(self.checkpoint)))
        # Cast weights on CPU before moving to CUDA to avoid an fp32+bf16 VRAM spike.
        model = model.to(dtype=dtype).to(device=device).eval()
        _maybe_quantize_int8(model, self.precision)
        with torch.inference_mode():
            codec = codec.to(device).eval()
        self.transformer = model
        self._codec = codec
        self._device = device
        self.sample_rate = int(codec.sample_rate)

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
        if self.transformer is None or self._codec is None:
            self._load()

        import torch
        from fish_speech.content_sequence import TextPart, VQPart
        from fish_speech.conversation import Message
        from fish_speech.models.text2semantic.inference import (
            group_turns_into_batches,
            split_text_by_speaker,
        )

        transformer = self.transformer
        n = len(text)
        device = transformer.norm.weight.device

        with gpu_inference_guard(self._device):
            refs = reference_codes(
                self._ref_cache,
                reference_audio,
                self._codec.encode,
                self.sample_rate,
                device,
                next(self._codec.parameters()).dtype,
            )
            conversations = []
            chunks: list[list[str]] = []
            spoken: list[list] = [[] for _ in range(n)]
            for at in range(n):
                codes = refs[at]
                conversations.append(_conversation(reference_text[at], codes))
                turns = split_text_by_speaker(text[at])
                chunks.append(
                    group_turns_into_batches(turns, max_speakers=5, max_bytes=self.chunk_length)
                    if turns
                    else [text[at]]
                )

            max_chunks = max((len(c) for c in chunks), default=0)
            for chunk in range(max_chunks):
                rows = [at for at in range(n) if chunks[at]]
                rows.sort(key=lambda at: len(chunks[at][0]))
                prompts = []
                for at in rows:
                    part = chunks[at].pop(0)
                    conversations[at].append(Message(role="user", parts=[TextPart(text=part)]))
                    prompts.append(_prompt(transformer, conversations[at]))
                seeds = [seed[at] + CHUNK_SEED * chunk for at in rows]
                made = _codes(
                    transformer,
                    prompts,
                    [torch.Generator(device).manual_seed(s) for s in seeds],
                    max_new_tokens=self.max_new_tokens,
                    top_p=self.top_p,
                    top_k=self.top_k,
                    temperature=self.temperature,
                    use_cuda_graph=self.compile_step,
                )
                for at, codes in zip(rows, made, strict=True):
                    if codes is None:
                        raise GenerationLimitError("Fish Speech S2-Pro reached its generation limit")
                    if codes.shape[1]:
                        answer = [VQPart(codes=codes.cpu())]
                        conversations[at].append(Message(role="assistant", parts=answer, modality="voice"))
                        spoken[at].append(codes)
                    else:
                        conversations[at].messages.pop()

            wavs = _decode_batch(self._codec, spoken)
            return [encode_wav_bytes(samples, self.sample_rate) for samples in wavs]
