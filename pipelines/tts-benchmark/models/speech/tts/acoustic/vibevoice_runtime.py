"""Local checkpoint loading and the CPU preset cache for VibeVoice Realtime."""

from __future__ import annotations

from pathlib import Path

from ....common.runtime import resolve_device_dtype
from .vibevoice_prefill import _load_kwargs


class _VibeVoiceRuntime:
    def _load(self) -> None:
        from vibevoice.modular.modeling_vibevoice_streaming_inference import (
            VibeVoiceStreamingForConditionalGenerationInference,
        )
        from vibevoice.processor.vibevoice_streaming_processor import (
            VibeVoiceStreamingProcessor,
        )

        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"VibeVoice Realtime model directory not found at {self.model_dir}")
        tokenizer_root = self.tokenizer_dir or self.model_dir
        if not tokenizer_root.is_dir():
            raise FileNotFoundError(f"VibeVoice Realtime tokenizer directory not found at {tokenizer_root}")
        if self.checkpoint is not None and not self.checkpoint.is_file():
            raise FileNotFoundError(f"VibeVoice Realtime checkpoint not found at {self.checkpoint}")

        device, dtype = resolve_device_dtype(self.precision)
        try:
            processor = VibeVoiceStreamingProcessor.from_pretrained(
                str(self.model_dir),
                language_model_pretrained_name=str(tokenizer_root),
                local_files_only=True,
            )
        except OSError:
            from vibevoice.modular.modular_vibevoice_text_tokenizer import (
                VibeVoiceTextTokenizerFast,
            )

            tokenizer = VibeVoiceTextTokenizerFast.from_pretrained(str(tokenizer_root), local_files_only=True)
            processor = VibeVoiceStreamingProcessor(tokenizer=tokenizer)

        model = VibeVoiceStreamingForConditionalGenerationInference.from_pretrained(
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

    def _voice_cpu(self, name: str):
        import torch

        cached = self._voice_cache.get(name)
        if cached is not None:
            self._voice_cache.move_to_end(name)
            return cached

        voices_root = self.voices_dir if self.voices_dir is not None else self.model_dir / "voices"
        if not name or Path(name).name != name or name in (".", ".."):
            raise ValueError("Invalid voice name")
        path = voices_root if voices_root.is_file() else voices_root / f"{name}.pt"
        if not path.is_file():
            raise FileNotFoundError(f"VibeVoice Realtime preset {name!r} not found at {path}")
        preset_cpu = torch.load(str(path), map_location="cpu", weights_only=True)
        self._voice_cache[name] = preset_cpu
        if len(self._voice_cache) > self.max_cache_entries:
            self._voice_cache.popitem(last=False)
        return preset_cpu
