"""Coqui XTTS-v2 in its studio speakers: the 58 named voices of `speakers_xtts.pth`, each the
conditioning XTTS computes from a reference recording, stored on CPU. Reuses `coqui.py`'s
batched GPT KV-cache decoding engine and batches HiFi-GAN vocoding across sentences.
"""

from pathlib import Path

from ....audio.wav import encode_wav_bytes
from ....common.runtime import GenerationLimitError, Precision, gpu_inference_guard
from .coqui import (
    SENTENCE_SEED,
    _latents,
    _load_xtts,
    _prefixes,
)
from .coqui_decoder import decode

SPEAKERS = "speakers_xtts.pth"
_SUPPORTED_PRECISIONS: tuple[Precision, ...] = ("bf16", "fp16", "int8", "fp32")

__all__ = ["CoquiSpeakers"]


class CoquiSpeakers:
    """Stateful Coqui XTTS-v2 built-in studio speaker op with batched GPT + HiFi-GAN decoding."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Precision = "bf16",
        default_voice: str = "Ana Florence",
        temperature: float = 0.75,
        repetition_penalty: float = 5.0,
        top_k: int = 50,
        top_p: float = 0.85,
        compile_step: bool = False,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"Coqui XTTS-v2 does not support precision {precision!r}; "
                f"expected one of {_SUPPORTED_PRECISIONS}"
            )
        if temperature <= 0:
            raise ValueError(f"temperature must be > 0, got {temperature}")
        if repetition_penalty <= 0:
            raise ValueError(f"repetition_penalty must be > 0, got {repetition_penalty}")
        if top_k < 1:
            raise ValueError(f"top_k must be >= 1, got {top_k}")
        if not 0 < top_p <= 1.0:
            raise ValueError(f"top_p must be in (0, 1], got {top_p}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: Precision = precision
        self.default_voice = default_voice
        self.temperature = temperature
        self.repetition_penalty = repetition_penalty
        self.top_k = top_k
        self.top_p = top_p
        self.compile_step = compile_step
        self.model = None
        self._device = None
        self._speakers: dict | None = None

    def _load(self) -> None:
        import torch

        self.model, self._device = _load_xtts(self.model_dir, self.checkpoint, self.precision)
        self._speakers = torch.load(self.model_dir / SPEAKERS, map_location="cpu", weights_only=True)

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        if self.model is None or self._speakers is None:
            self._load()

        import torch

        model = self.model
        speakers = self._speakers
        n = len(text)
        sentences: list[tuple] = []
        with gpu_inference_guard(self._device):
            for at in range(n):
                name = voice_id[at] or self.default_voice
                if name not in speakers:
                    raise ValueError(f"XTTS-v2 has no speaker named {name!r}")
                speaker = speakers[name]
                for index, prefix in enumerate(
                    _prefixes(model, text[at], language[at], speaker["gpt_cond_latent"])
                ):
                    sentences.append((at, index, speaker["speaker_embedding"], prefix))
            sentences.sort(key=lambda sentence: len(sentence[3]))
            made = _latents(
                model.gpt,
                [prefix for _, _, _, prefix in sentences],
                [seed[at] + SENTENCE_SEED * index for at, index, _, _ in sentences],
                temperature=self.temperature,
                repetition_penalty=self.repetition_penalty,
                top_k=self.top_k,
                top_p=self.top_p,
                use_cuda_graph=self.compile_step,
            )
            for latents in made:
                if latents is None:
                    raise GenerationLimitError("XTTS-v2 reached its generation limit")

            # Sort by generated latent length for minimal padding in batched HiFi-GAN vocoding.
            vocode_order = sorted(range(len(sentences)), key=lambda i: int(made[i].shape[0]))
            decoded = decode(
                model.hifigan_decoder,
                [made[i] for i in vocode_order],
                [sentences[i][2] for i in vocode_order],
            )
            waves: dict[tuple[int, int], object] = {}
            for pos, wave in zip(vocode_order, decoded, strict=True):
                at, index, _, _ = sentences[pos]
                waves[at, index] = wave

            outputs: list[bytes] = []
            sample_rate = int(model.config.audio.output_sample_rate)
            for at in range(n):
                parts = [waves[key] for key in sorted(waves) if key[0] == at]
                if not parts:
                    raise RuntimeError("XTTS-v2 returned no audio")
                samples = torch.cat(parts).cpu().numpy()
                outputs.append(encode_wav_bytes(samples, sample_rate))
        return outputs
