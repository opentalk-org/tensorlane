"""Maya1: Maya Research's 3B Llama-style model that writes SNAC codec tokens, English, no
Polish, Apache 2.0. It does not clone: a text description designs the voice (`voice_id`).
"""

from __future__ import annotations

from collections import defaultdict
from pathlib import Path
from typing import Literal

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..inference import ordered, torch_override

Precision = Literal["bf16", "fp16", "fp32"]
_SUPPORTED_PRECISIONS: tuple[Precision, ...] = ("bf16", "fp16", "fp32")
_SUPPORTED_LANGUAGES = ("en",)

DESCRIPTION = (
    "Realistic male voice in the 30s age with american accent. "
    "Normal pitch, warm timbre, conversational pacing."
)
CODE_START, CODE_END, CODE_MIN, CODE_MAX = 128257, 128258, 128266, 156937
SOH, EOH, SOA, TEXT_EOT = 128259, 128260, 128261, 128009
FRAME_TOKENS, WARM_UP = 7, 2048


class Maya1:
    """Stateful Maya1 op: loads LLM and SNAC codec offline and batches both LLM and SNAC decode."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Precision = "bf16",
        codec_dir: Path | None = None,
        max_new_tokens: int = 2048,
        min_new_tokens: int = 28,
        temperature: float = 0.4,
        top_p: float = 0.9,
        repetition_penalty: float = 1.1,
        default_description: str = DESCRIPTION,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"Maya1 does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if max_new_tokens < 1:
            raise ValueError(f"max_new_tokens must be >= 1, got {max_new_tokens}")
        if min_new_tokens < 0 or min_new_tokens > max_new_tokens:
            raise ValueError(f"min_new_tokens must be in [0, {max_new_tokens}], got {min_new_tokens}")
        if temperature <= 0:
            raise ValueError(f"temperature must be > 0, got {temperature}")
        if not 0 < top_p <= 1.0:
            raise ValueError(f"top_p must be in (0, 1], got {top_p}")
        if repetition_penalty <= 0:
            raise ValueError(f"repetition_penalty must be > 0, got {repetition_penalty}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: Precision = precision
        self.codec_dir = Path(codec_dir) if codec_dir is not None else self.model_dir / "snac"
        self.max_new_tokens = max_new_tokens
        self.min_new_tokens = min_new_tokens
        self.temperature = temperature
        self.top_p = top_p
        self.repetition_penalty = repetition_penalty
        self.default_description = default_description
        self._tokenizer = None
        self._model = None
        self._codec = None
        self._device = None

    def _load(self) -> None:
        import torch
        from snac import SNAC
        from transformers import AutoModelForCausalLM, AutoTokenizer

        device, dtype = resolve_device_dtype(self.precision)
        # Load directly in target dtype on CPU before moving to CUDA to avoid VRAM spikes.
        model = AutoModelForCausalLM.from_pretrained(
            str(self.model_dir),
            torch_dtype=dtype,
            local_files_only=True,
        )
        if self.checkpoint is not None:
            from safetensors.torch import load_file

            state_dict = load_file(str(self.checkpoint), device="cpu")
            model.load_state_dict(state_dict)
            del state_dict
        model = model.to(dtype=dtype).to(device).eval()

        codec_cfg = self.codec_dir / "config.json"
        codec_bin = self.codec_dir / "pytorch_model.bin"
        if not (codec_cfg.exists() and codec_bin.exists()):
            raise FileNotFoundError(f"Maya1 SNAC codec files not found in {self.codec_dir}; pass `codec_dir`")
        codec = SNAC.from_config(str(codec_cfg))
        codec_state = torch.load(str(codec_bin), map_location="cpu", weights_only=True)
        codec.load_state_dict(codec_state)
        del codec_state
        codec = codec.to(device).eval()

        self._tokenizer = AutoTokenizer.from_pretrained(
            str(self.model_dir),
            local_files_only=True,
        )
        self._model = model
        self._codec = codec
        self._device = device

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        import torch

        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        for lang in language:
            norm = lang.split("-")[0].lower()
            if norm not in _SUPPORTED_LANGUAGES:
                raise ValueError(f"Maya1 only supports languages {_SUPPORTED_LANGUAGES}, got {lang!r}")
        if self._model is None:
            self._load()
        assert (
            self._tokenizer is not None
            and self._model is not None
            and self._codec is not None
            and self._device is not None
        )
        tokenizer, model, codec = self._tokenizer, self._model, self._codec
        order = sorted(range(len(text)), key=lambda idx: len(text[idx]))
        frame = "".join(tokenizer.decode([token]) for token in (TEXT_EOT, EOH, SOA, CODE_START))
        prompts = [
            tokenizer(
                tokenizer.decode([SOH])
                + tokenizer.bos_token
                + f'<description="{voice_id[idx] or self.default_description}"> {text[idx]}'
                + frame,
                add_special_tokens=False,
            )["input_ids"]
            for idx in order
        ]
        width = max(len(prompt) for prompt in prompts)
        ids = [[TEXT_EOT] * (width - len(prompt)) + prompt for prompt in prompts]
        mask = [[0] * (width - len(prompt)) + [1] * len(prompt) for prompt in prompts]

        # A neighbouring request must never change this row's token budget.
        batch_max_new_tokens = self.max_new_tokens
        sampler = _sampler([seed[idx] for idx in order], batch_max_new_tokens, model.device)
        outputs: list[bytes | None] = [None] * len(text)

        with gpu_inference_guard(self._device):
            with torch_override(torch.multinomial, sampler):
                output = model.generate(
                    input_ids=torch.tensor(ids, device=model.device),
                    attention_mask=torch.tensor(mask, device=model.device),
                    do_sample=True,
                    eos_token_id=CODE_END,
                    pad_token_id=TEXT_EOT,
                    max_new_tokens=batch_max_new_tokens,
                    min_new_tokens=self.min_new_tokens,
                    temperature=self.temperature,
                    top_p=self.top_p,
                    repetition_penalty=self.repetition_penalty,
                )

            per_row_levels: list[list[object]] = []
            frame_counts: list[int] = []
            for generated in output[:, width:].tolist():
                if CODE_END not in generated and len(generated) >= batch_max_new_tokens:
                    raise GenerationLimitError("Maya1 reached its generation limit")
                levels = _levels(generated, model.device)
                n_frames = int(levels[0].shape[0])
                if n_frames == 0:
                    raise RuntimeError("Maya1 returned no audio")
                per_row_levels.append(levels)
                frame_counts.append(n_frames)

            # Bucket by equal frame length so SNAC convolutions never see codebook-0 padding bleed.
            buckets: dict[int, list[int]] = defaultdict(list)
            for b, n_frames in enumerate(frame_counts):
                buckets[n_frames].append(b)

            sample_rate = int(codec.sampling_rate)
            for bucket in buckets.values():
                batched_levels = [
                    torch.stack([per_row_levels[b][lvl] for b in bucket], dim=0) for lvl in range(3)
                ]
                waveforms = codec.decode(batched_levels)[:, 0].float()
                for local_idx, b in enumerate(bucket):
                    samples = waveforms[local_idx, WARM_UP:]
                    if not samples.numel():
                        raise RuntimeError("Maya1 returned no audio after warm-up trim")
                    outputs[order[b]] = encode_wav_bytes(samples, sample_rate)
            return ordered(outputs)


def _sampler(seeds: list[int], steps: int, device):
    """Per-row deterministic `torch.multinomial` in float32/float64 independent of batch size."""
    import torch

    uniform = torch.stack(
        [
            torch.rand(
                steps,
                dtype=torch.float64,
                device=device,
                generator=torch.Generator(device).manual_seed(row_seed),
            )
            for row_seed in seeds
        ]
    ).clamp(1e-7, 1.0 - 1e-7)
    step = iter(range(steps))

    def multinomial(probabilities, num_samples, *args, **kwargs):
        if num_samples != 1 or probabilities.ndim != 2 or probabilities.shape[0] != len(seeds):
            raise RuntimeError("Maya1 expects one sample per active stream")
        probs = probabilities.float().clamp_min(0.0)
        cumulative = probs.double().cumsum(dim=-1)
        target = uniform[:, next(step), None] * cumulative[:, -1:].clamp_min(1e-12)
        return torch.searchsorted(cumulative, target, right=True).clamp(max=probabilities.shape[-1] - 1)

    return multinomial


def _levels(generated: list[int], device):
    """SNAC's three code levels (1, 2, 4 codes per frame) from the 7 tokens per frame."""
    import torch

    if CODE_END in generated:
        generated = generated[: generated.index(CODE_END)]
    codes = [token for token in generated if CODE_MIN <= token <= CODE_MAX]
    usable = len(codes) // FRAME_TOKENS * FRAME_TOKENS
    frames = torch.tensor(codes[:usable], dtype=torch.long, device=device)
    frames = (frames.reshape(-1, FRAME_TOKENS) - CODE_MIN) % 4096
    return [frames[:, slots].reshape(-1) for slots in ([0], [1, 4], [2, 3, 5, 6])]
