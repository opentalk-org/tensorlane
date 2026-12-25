"""VibeVoice 1.5B: Microsoft's next-token diffusion model on a Qwen2.5 1.5B language model,
English and Chinese, no Polish, MIT. Clones the voice of a reference recording (no transcript
used) with length-sorted batched diffusion generation, zero-sync GPU per-row deterministic
RNG, explicit precision support (bf16/fp16/int8/fp32), and a bounded CPU reference-audio cache.
"""

from __future__ import annotations

from copy import copy
from pathlib import Path

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    Precision,
    RefCache,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..inference import torch_override
from ..provider_batches import complete
from .vibevoice_prefill import (
    _load_kwargs,
    _sample_speech_tokens_batched,
    _stateless_randn_gpu,
)

SAMPLE_RATE = 24000
SUPPORTED_LANGUAGES = frozenset({"en", "zh"})


def _reference_encoder(encode, seeds):
    """Reserve negative step numbers for the reference VAE, separate from speech generation."""
    import torch

    def scale(count, *, device, dtype):
        if count != len(seeds):
            raise RuntimeError("Unexpected VibeVoice reference scale batch")
        return _stateless_randn_gpu(seeds, -torch.ones_like(seeds), 1, device).flatten().to(dtype)

    def latent(mean):
        if mean.ndim != 3 or mean.size(0) != len(seeds):
            raise RuntimeError("Unexpected VibeVoice reference latent batch")
        rows, frames, channels = mean.shape
        # Address individual frames so right-padding never changes noise on a valid prefix.
        steps = -2 - torch.arange(frames, device=mean.device)
        values = _stateless_randn_gpu(
            seeds.repeat_interleave(frames), steps.repeat(rows), channels, mean.device
        )
        return values.reshape_as(mean).to(mean.dtype)

    def process(*args, **kwargs):
        with torch_override(torch.randn, scale), torch_override(torch.randn_like, latent):
            return encode(*args, **kwargs)

    return process


def _generation_batches(texts: list[str], prompt_lengths: list[int], capacity: int):
    """Preserve each singleton's budget, even when a long padded prefix would exhaust it."""
    limits = []
    for row, (text, length) in enumerate(zip(texts, prompt_lengths, strict=True)):
        if not 0 < length < capacity:
            raise ValueError(f"VibeVoice row {row} has {length} prompt tokens for {capacity} positions")
        # The pinned generator also caps generation at twice the unpadded prefix length.
        limits.append(min(capacity - length, 2 * length, max(64, 4 * len(text))))

    group = []
    for row in sorted(range(len(limits)), key=prompt_lengths.__getitem__, reverse=True):
        if group and prompt_lengths[group[0]] + limits[row] > capacity:
            yield group, prompt_lengths[group[0]], [limits[i] for i in group]
            group = []
        group.append(row)
    if group:
        yield group, prompt_lengths[group[0]], [limits[i] for i in group]


def _check_finished(outputs, width: int, limits: list[int], eos: int) -> None:
    """The upstream loop can exhaust its global range without setting a per-row flag."""
    import torch

    generated = outputs.sequences[:, width:]
    valid = torch.arange(generated.shape[1], device=generated.device) < generated.new_tensor(limits)[:, None]
    stopped = (generated.eq(eos) & valid).any(dim=1) & ~outputs.reach_max_step_sample
    if not bool(stopped.all()):
        raise GenerationLimitError("VibeVoice 1.5B reached its generation limit")


class VibeVoice15B:
    """Stateful VibeVoice 1.5B voice-cloning op with batched generation and CPU-cached refs."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        tokenizer_dir: Path | None = None,
        precision: Precision = "bf16",
        cfg_scale: float = 1.3,
        ddpm_steps: int = 10,
        max_cache_entries: int = 64,
    ) -> None:
        if precision not in ("bf16", "fp16", "int8", "fp32"):
            raise ValueError(f"Unsupported VibeVoice 1.5B precision {precision!r}")
        if precision == "int8" and checkpoint is not None:
            raise ValueError(
                "Cannot load an unquantized checkpoint override into an int8 VibeVoice 1.5B model"
            )
        if cfg_scale <= 0.0:
            raise ValueError(f"cfg_scale must be positive, got {cfg_scale!r}")
        if ddpm_steps <= 0:
            raise ValueError(f"ddpm_steps must be positive, got {ddpm_steps!r}")
        if max_cache_entries <= 0:
            raise ValueError(f"max_cache_entries must be positive, got {max_cache_entries!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = None if checkpoint is None else Path(checkpoint)
        self.tokenizer_dir = None if tokenizer_dir is None else Path(tokenizer_dir)
        self.precision: Precision = precision
        self.cfg_scale = float(cfg_scale)
        self.ddpm_steps = int(ddpm_steps)
        self.max_cache_entries = int(max_cache_entries)

        self.processor = None
        self.model = None
        self._device = None
        self._dtype = None
        self._ref_cache: RefCache[object] = RefCache(max_entries=self.max_cache_entries)

    def _load(self) -> None:
        from vibevoice.modular.modeling_vibevoice_inference import (
            VibeVoiceForConditionalGenerationInference,
        )
        from vibevoice.processor.vibevoice_processor import VibeVoiceProcessor

        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"VibeVoice 1.5B model directory not found at {self.model_dir}")
        tokenizer_root = self.tokenizer_dir or self.model_dir
        if not tokenizer_root.is_dir():
            raise FileNotFoundError(f"VibeVoice 1.5B tokenizer directory not found at {tokenizer_root}")
        if self.checkpoint is not None and not self.checkpoint.is_file():
            raise FileNotFoundError(f"VibeVoice 1.5B checkpoint not found at {self.checkpoint}")

        device, dtype = resolve_device_dtype(self.precision)
        try:
            processor = VibeVoiceProcessor.from_pretrained(
                str(self.model_dir),
                language_model_pretrained_name=str(tokenizer_root),
                local_files_only=True,
            )
        except OSError:
            from vibevoice.modular.modular_vibevoice_text_tokenizer import (
                VibeVoiceTextTokenizerFast,
            )
            from vibevoice.processor.vibevoice_tokenizer_processor import (
                VibeVoiceTokenizerProcessor,
            )

            tokenizer = VibeVoiceTextTokenizerFast.from_pretrained(str(tokenizer_root), local_files_only=True)
            processor = VibeVoiceProcessor(
                tokenizer=tokenizer,
                audio_processor=VibeVoiceTokenizerProcessor(),
            )

        model = VibeVoiceForConditionalGenerationInference.from_pretrained(
            str(self.model_dir),
            attn_implementation="sdpa",
            local_files_only=True,
            **_load_kwargs(self.precision, device, dtype),
        )
        if self.checkpoint is not None:
            from safetensors.torch import load_file

            state = load_file(str(self.checkpoint), device="cpu")
            state = {k: v.to(dtype=dtype) if v.is_floating_point() else v for k, v in state.items()}
            model.load_state_dict(state)
        model = model.eval().requires_grad_(False)
        model.set_ddpm_inference_steps(num_steps=self.ddpm_steps)
        self.processor = processor
        self.model = model
        self._device = device
        self._dtype = dtype

    def _decode_ref(self, ref_bytes: bytes, rate: int):
        return self._ref_cache.get_or_compute(
            ref_bytes,
            lambda raw: decode_wav_bytes(raw, rate=rate)[0],
            salt=str(rate),
        )

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(reference_audio) == len(seed)):
            raise ValueError("All batched inputs to VibeVoice 1.5B must have the same length")
        if not text:
            return []
        for lang in language:
            if lang.lower().split("-")[0] not in SUPPORTED_LANGUAGES:
                raise ValueError(f"VibeVoice 1.5B supports English and Chinese only, not {lang!r}")

        import torch

        if self.model is None:
            self._load()

        assert self.processor is not None and self.model is not None
        processor = self.processor
        model = self.model
        rate = int(processor.audio_processor.sampling_rate)

        scripts = ["Speaker 1: " + t.replace("\n", " ") for t in text]
        voice_samples = [[self._decode_ref(raw, rate)] for raw in reference_audio]
        results: list[bytes | None] = [None] * len(text)
        with gpu_inference_guard(self._device):
            raw_inputs = processor(
                text=scripts,
                voice_samples=voice_samples,
                padding=True,
                return_tensors="pt",
                return_attention_mask=True,
            )
            lengths = raw_inputs["attention_mask"].sum(dim=1).tolist()
            capacity = int(model.config.decoder_config.max_position_embeddings)
            for rows, width, limits in _generation_batches(scripts, lengths, capacity):
                # Each script has one speaker. Only text tensors are left-padded to the prompt width.
                inputs = {}
                for key, tensor in raw_inputs.items():
                    if torch.is_tensor(tensor):
                        if key in {"input_ids", "attention_mask", "speech_input_mask"}:
                            tensor = tensor[:, -width:]
                        inputs[key] = tensor[rows].to(model.device)
                audio = self._generate(inputs, [seed[i] for i in rows], limits)
                for row, wave in zip(rows, audio, strict=True):
                    if wave is None:
                        raise RuntimeError(f"VibeVoice 1.5B returned no audio for row {row}")
                    results[row] = encode_wav_bytes(wave.float().cpu().numpy(), SAMPLE_RATE)

        return complete(results)

    def _generate(self, inputs, seeds: list[int], limits: list[int]):
        import torch

        # Keep call-specific sampling methods off the shared model. The parameters stay shared.
        model = copy(self.model)
        tokenizer = self.processor.tokenizer
        row_seeds = torch.tensor([int(s) & 0xFFFFFFFF for s in seeds], dtype=torch.long, device=model.device)
        row_steps = torch.zeros_like(row_seeds)
        drawing = None

        def note(_embedding, tokens):
            nonlocal drawing
            if tokens[0].dim() == 1:
                drawing = tokens[0] == tokenizer.speech_diffusion_id

        def sample(condition, neg_condition, cfg_scale=3.0):
            if drawing is None:
                raise RuntimeError("Missing VibeVoice diffusion token mask")
            active_steps = row_steps[drawing]
            row_steps[drawing] = active_steps + 1
            return _sample_speech_tokens_batched(
                self.model, condition, neg_condition, cfg_scale, row_seeds[drawing], active_steps
            )

        model._process_speech_inputs = _reference_encoder(self.model._process_speech_inputs, row_seeds)
        model.sample_speech_tokens = sample
        hook = model.get_input_embeddings().register_forward_pre_hook(note)
        try:
            # Apply the per-row limits below. A second upstream cap based on the padded width
            # would change its active diffusion mask before the embedding hook sees the token.
            outputs = model.generate(
                **inputs,
                max_new_tokens=max(limits),
                max_length_times=max(limits),
                cfg_scale=self.cfg_scale,
                tokenizer=tokenizer,
                generation_config={"do_sample": False},
                show_progress_bar=False,
            )
        finally:
            hook.remove()

        _check_finished(outputs, inputs["input_ids"].shape[1], limits, tokenizer.eos_token_id)
        return outputs.speech_outputs
