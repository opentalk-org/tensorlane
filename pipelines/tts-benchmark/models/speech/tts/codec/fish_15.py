"""Fish Speech 1.5: Fish Audio's ~500M dual-autoregressive text-to-semantic model with the
Firefly GAN codec at 44.1 kHz, 13 languages (Polish and English included), CC-BY-NC-SA 4.0,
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
from .fish_15_decode import _decode_batch, _frames, _recent

WEIGHTS = "model.pth"
CODEC = "firefly-gan-vq-fsq-8x1024-21hz-generator.pth"
# The chunks of a take draw from seeds this far apart.
CHUNK_SEED = 1_000_003
MAX_REF_CACHE = 64
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "int8", "fp32")


class Fish15:
    """Stateful Fish Speech 1.5 op with batched dual-AR KV-cache engine and CPU-offloaded
    reference codes cache."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        codec_path: Path | None = None,
        precision: Precision = "bf16",
        max_new_tokens: int = 1024,
        top_p: float = 0.7,
        repetition_penalty: float = 1.2,
        temperature: float = 0.7,
        chunk_length: int = 200,
        compile_step: bool = False,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"Fish15 does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if max_new_tokens < 1:
            raise ValueError(f"Fish15 `max_new_tokens` must be >= 1, got {max_new_tokens!r}")
        if not (0.0 < top_p <= 1.0):
            raise ValueError(f"Fish15 `top_p` must be in (0, 1], got {top_p!r}")
        if repetition_penalty <= 0.0:
            raise ValueError(f"Fish15 `repetition_penalty` must be positive, got {repetition_penalty!r}")
        if temperature < 0.0:
            raise ValueError(f"Fish15 `temperature` must be >= 0, got {temperature!r}")
        if chunk_length < 1:
            raise ValueError(f"Fish15 `chunk_length` must be >= 1, got {chunk_length!r}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.codec_path = Path(codec_path) if codec_path is not None else self.model_dir / CODEC
        self.precision: Precision = precision
        self.max_new_tokens = int(max_new_tokens)
        self.top_p = float(top_p)
        self.repetition_penalty = float(repetition_penalty)
        self.temperature = float(temperature)
        self.chunk_length = int(chunk_length)
        self.compile_step = bool(compile_step)
        self.model = None
        self.codec = None
        self._device = None
        self._ref_cache: RefCache[object] = RefCache(max_entries=MAX_REF_CACHE)

    def _load(self) -> None:
        import torch
        from fish_speech.models.text2semantic.llama import BaseTransformer
        from tools.vqgan.inference import load_model as load_codec

        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"Fish15 model directory not found at {self.model_dir}")
        if not self.codec_path.is_file():
            raise FileNotFoundError(f"Fish15 codec checkpoint not found at {self.codec_path}")
        if self.checkpoint is not None and not self.checkpoint.is_file():
            raise FileNotFoundError(f"Fish15 checkpoint not found at {self.checkpoint}")

        device, dtype = resolve_device_dtype(self.precision)
        model = BaseTransformer.from_pretrained(str(self.model_dir), load_weights=True)
        if self.checkpoint is not None:
            model.load_state_dict(torch.load(str(self.checkpoint), map_location="cpu", weights_only=True))
        # Cast weights on CPU before moving to CUDA to avoid an fp32+bf16 VRAM spike.
        model = model.to(dtype=dtype).to(device=device).eval()
        _maybe_quantize_int8(model, self.precision)
        self.model = model
        self.codec = load_codec("firefly_gan_vq", str(self.codec_path), device=str(device))
        self._device = device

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
        if self.model is None or self.codec is None:
            self._load()

        import torch
        from fish_speech.conversation import Conversation, Message, TextPart
        from fish_speech.text import split_text
        from tools.llama.generate import encode_tokens

        model, codec = self.model, self.codec
        n = len(text)
        device = model.norm.weight.device
        encoded = {
            "tokenizer": model.tokenizer,
            "num_codebooks": model.config.num_codebooks,
        }
        system = Message(
            role="system",
            parts=[TextPart(text="Speak out the provided text.")],
            cal_loss=False,
        )
        system_t = Conversation(messages=[system]).encode_for_inference(**encoded).to(device)

        with gpu_inference_guard(self._device):
            refs = reference_codes(
                self._ref_cache,
                reference_audio,
                codec.encode,
                int(codec.spec_transform.sample_rate),
                device,
                next(codec.parameters()).dtype,
            )
            opening: list[list] = [[] for _ in range(n)]
            chunks: list[list] = [[] for _ in range(n)]
            said: list[list] = [[] for _ in range(n)]
            spoken: list[list] = [[] for _ in range(n)]
            for at in range(n):
                if reference_audio[at]:
                    codes = refs[at].to(device)
                    reference = encode_tokens(
                        string=reference_text[at] or "",
                        device=device,
                        prompt_tokens=codes,
                        **encoded,
                    )
                    opening[at] = [system_t, reference]
                chunks[at] = [
                    encode_tokens(string=part, device=device, **encoded)
                    for part in split_text(text[at], self.chunk_length)
                ]

            max_chunks = max((len(c) for c in chunks), default=0)
            for chunk in range(max_chunks):
                rows = [at for at in range(n) if len(chunks[at]) > chunk]
                rows.sort(key=lambda at: chunks[at][chunk].shape[1])
                prompts = []
                for at in rows:
                    said[at].append(chunks[at][chunk])
                    ref_len = sum(part.shape[1] for part in opening[at][1:])
                    prompts.append(
                        torch.cat(
                            opening[at] + _recent(said[at], system_t.shape[1] + ref_len),
                            dim=1,
                        )
                    )
                seeds = [seed[at] + CHUNK_SEED * chunk for at in rows]
                made = _frames(
                    model,
                    prompts,
                    [torch.Generator(device).manual_seed(s) for s in seeds],
                    max_new_tokens=self.max_new_tokens,
                    top_p=self.top_p,
                    repetition_penalty=self.repetition_penalty,
                    temperature=self.temperature,
                    use_cuda_graph=self.compile_step,
                )
                for at, frames in zip(rows, made, strict=True):
                    if frames is None:
                        raise GenerationLimitError("Fish Speech 1.5 reached its generation limit")
                    said[at].append(frames)
                    spoken[at].append(frames[1:, 1:])

            sample_rate = int(codec.spec_transform.sample_rate)
            wavs = _decode_batch(codec, spoken)
            return [encode_wav_bytes(samples, sample_rate) for samples in wavs]
