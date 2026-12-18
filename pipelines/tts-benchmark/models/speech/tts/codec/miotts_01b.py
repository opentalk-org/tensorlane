"""MioTTS 0.1B: Aratako's 0.1B Falcon-H1 language model that writes MioCodec tokens, English
and Japanese, no Polish, Falcon-LLM licence. Clones the voice of a reference recording (no
transcript used) or uses a preset voice embedding from `voices_dir`.
"""

from __future__ import annotations

import re
from pathlib import Path

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    Precision,
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..inference import exact_groups, ordered, torch_override

REFERENCE_S = 20
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "int8", "fp32")
_SUPPORTED_LANGUAGES = frozenset({"en", "ja"})


class MioTTS01B:
    """Stateful MioTTS 0.1B op with batched per-row-seeded LM + codec decode and CPU-offloaded voice cache."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        codec_dir: Path | None = None,
        voices_dir: Path | None = None,
        precision: Precision = "bf16",
        temperature: float = 0.8,
        top_p: float = 1.0,
        max_new_tokens: int = 700,
        repetition_penalty: float = 1.0,
        max_cache_entries: int = 64,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"MioTTS does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if precision == "int8" and checkpoint is not None:
            raise ValueError("MioTTS does not support loading an external checkpoint with precision='int8'")
        if temperature <= 0:
            raise ValueError(f"temperature must be positive, got {temperature}")
        if not 0 < top_p <= 1.0:
            raise ValueError(f"top_p must be in (0, 1], got {top_p}")
        if max_new_tokens <= 0:
            raise ValueError(f"max_new_tokens must be positive, got {max_new_tokens}")
        if repetition_penalty <= 0:
            raise ValueError(f"repetition_penalty must be positive, got {repetition_penalty}")
        if max_cache_entries <= 0:
            raise ValueError(f"max_cache_entries must be positive, got {max_cache_entries}")

        self.model_dir = Path(model_dir)
        self.checkpoint = None if checkpoint is None else Path(checkpoint)
        self.codec_dir = None if codec_dir is None else Path(codec_dir)
        self.voices_dir = None if voices_dir is None else Path(voices_dir)
        self.precision: Precision = precision
        self.temperature = temperature
        self.top_p = top_p
        self.max_new_tokens = max_new_tokens
        self.repetition_penalty = repetition_penalty
        self.max_cache_entries = max_cache_entries

        self._device = None
        self._dtype = None
        self.tokenizer = None
        self.model = None
        self.codec = None
        self._voice_cache: RefCache[object] = RefCache(max_entries=max_cache_entries)

    def _load(self) -> None:
        from miocodec import MioCodecModel
        from transformers import AutoModelForCausalLM, AutoTokenizer

        device, dtype = resolve_device_dtype(self.precision)
        if self.precision == "int8":
            if device.type != "cuda":
                raise ValueError("MioTTS precision='int8' requires a CUDA device")
            from transformers import BitsAndBytesConfig

            load_kwargs: dict[str, object] = {
                "quantization_config": BitsAndBytesConfig(load_in_8bit=True),
                "device_map": {"": device},
            }
        else:
            load_kwargs = {"dtype": dtype}

        model = AutoModelForCausalLM.from_pretrained(
            str(self.model_dir), local_files_only=True, **load_kwargs
        )
        if self.checkpoint is not None:
            from safetensors.torch import load_file

            state_dict = load_file(str(self.checkpoint))
            if self.precision != "int8":
                state_dict = {
                    k: v.to(dtype=dtype) if v.is_floating_point() else v for k, v in state_dict.items()
                }
            model.load_state_dict(state_dict)
        if self.precision != "int8":
            model = model.to(device)
        model = model.eval().requires_grad_(False)

        codec_path = self.codec_dir if self.codec_dir is not None else self.model_dir / "codec"
        if not codec_path.exists():
            codec_path = self.model_dir
        codec_cfg = next(codec_path.glob("*.yaml"), codec_path / "config.yaml")
        codec_wts = next(codec_path.glob("*.safetensors"), codec_path / "model.safetensors")
        codec = (
            MioCodecModel.from_pretrained(
                config_path=str(codec_cfg),
                weights_path=str(codec_wts),
            )
            .to(device)
            .eval()
            .requires_grad_(False)
        )
        tokenizer = AutoTokenizer.from_pretrained(str(self.model_dir), local_files_only=True)

        self._device = device
        self._dtype = dtype
        self.tokenizer = tokenizer
        self.model = model
        self.codec = codec

    def _encode_refs(self, refs):
        """Use MioCodec's batched SSL and global encoder below its single-clip encode API."""
        import torch

        rate = self.codec.config.sample_rate
        clips = [
            torch.from_numpy(decode_wav_bytes(raw, rate=rate)[0][: REFERENCE_S * rate].copy()) for raw in refs
        ]
        output = [None] * len(refs)
        for group in exact_groups(len(x) for x in clips):
            waveforms = torch.stack([clips[i] for i in group]).to(self._device)
            padding = self.codec._calculate_waveform_padding(waveforms.size(-1))
            _, features = self.codec.forward_ssl_features(waveforms, padding=padding)
            with autocast_ctx(self._device, torch.bfloat16):
                embeddings = self.codec.forward_global(features).detach().cpu()
            for idx, emb in zip(group, embeddings, strict=True):
                output[idx] = emb
        return output

    def _voice_embeddings(self, refs, voices):
        import torch

        root = self.voices_dir if self.voices_dir is not None else self.model_dir / "voices"
        embeddings = [None] * len(voices)
        waveforms = {}
        for idx, (raw, voice) in enumerate(zip(refs, voices, strict=True)):
            if raw is not None:
                waveforms[idx] = raw
                continue
            if voice is None:
                raise ValueError("MioTTS requires either reference_audio or voice_id")
            if Path(voice).name != voice:
                raise ValueError("Expected a voice ID, not a path")
            paths = [root / f"{voice}.pt", root / f"{voice}.wav"]
            if voice in ("default", ""):
                paths.extend(sorted(root.glob("*.pt")))
                paths.extend(sorted(root.glob("*.wav")))
            preset = next((p for p in paths if p.is_file()), None)
            if preset is None:
                raise FileNotFoundError(f"MioTTS voice preset {voice!r} not found in {root}")
            if preset.suffix == ".pt":
                embeddings[idx] = self._voice_cache.get_or_compute(
                    str(preset).encode(),
                    lambda _, path=preset: torch.load(path, map_location="cpu", weights_only=True),
                    salt="voice",
                )
            else:
                waveforms[idx] = preset.read_bytes()
        encoded = self._voice_cache.get_many(list(waveforms.values()), self._encode_refs, salt="ref")
        for idx, emb in zip(waveforms, encoded, strict=True):
            embeddings[idx] = emb
        return torch.stack([emb.reshape(-1) for emb in embeddings]).to(self._device)

    def _decode_tokens(self, tokens, embeddings):
        """The pinned MioCodec decode_batch loops over waveforms. Batch forward_wave directly."""
        import torch

        if not self.codec.config.use_wave_decoder:
            raise ValueError("MioTTS needs a waveform MioCodec checkpoint")
        output = [None] * len(tokens)
        for group in exact_groups(len(row) for row in tokens):
            codes = torch.tensor([tokens[i] for i in group], dtype=torch.long, device=self._device)
            content = self.codec.decode_token_indices(codes)
            samples = self.codec._calculate_original_audio_length(content.size(1))
            frames = self.codec._calculate_target_stft_length(samples)
            with autocast_ctx(self._device, torch.bfloat16):
                waveforms = self.codec.forward_wave(content, embeddings[group], stft_length=frames)
            if waveforms.ndim != 2 or waveforms.size(0) != len(group):
                raise RuntimeError("MioCodec must return one waveform per row")
            for idx, waveform in zip(group, waveforms.detach().float().cpu().numpy(), strict=True):
                output[idx] = encode_wav_bytes(waveform, self.codec.config.sample_rate)
        return ordered(output)

    def _speech_tokens(self, texts: list[str], seeds: list[int]) -> list[list[int] | None]:
        import numpy as np
        import torch

        tokenizer = self.tokenizer
        model = self.model
        prompts = [
            tokenizer.apply_chat_template(
                [{"role": "user", "content": item.strip()}],
                add_generation_prompt=True,
                return_tensors="pt",
            )[0]
            for item in texts
        ]
        ends = np.atleast_1d(model.generation_config.eos_token_id).tolist()
        width = max(len(prompt) for prompt in prompts)
        steps = self.max_new_tokens
        padded = torch.full((len(prompts), width), ends[0], dtype=torch.long)
        mask = torch.zeros_like(padded)
        for row, prompt in enumerate(prompts):
            padded[row, width - len(prompt) :] = prompt
            mask[row, width - len(prompt) :] = 1
        uniform = (
            torch.stack(
                [
                    torch.rand(
                        steps,
                        dtype=torch.float32,
                        generator=torch.Generator().manual_seed(row_seed),
                    )
                    for row_seed in seeds
                ]
            )
            .clamp(1e-6, 1.0 - 1e-6)
            .to(model.device)
        )
        step = iter(range(steps))

        def multinomial(probabilities, num_samples=1, **_kwargs):
            if num_samples != 1:
                raise ValueError(f"MioTTS sampler only supports num_samples=1, got {num_samples}")
            cumulative = probabilities.float().cumsum(dim=-1)
            target = uniform[:, next(step), None] * cumulative[:, -1:].clamp_min(1e-12)
            return torch.searchsorted(cumulative, target, right=True).clamp(max=probabilities.shape[-1] - 1)

        settings = {
            "temperature": self.temperature,
            "top_p": self.top_p,
            "max_new_tokens": self.max_new_tokens,
            "repetition_penalty": self.repetition_penalty,
        }
        padded_dev = padded.to(model.device)
        mask_dev = mask.to(model.device)
        try:
            with (
                autocast_ctx(self._device, self._dtype),
                torch_override(torch.multinomial, multinomial),
            ):
                output = model.generate(
                    padded_dev,
                    attention_mask=mask_dev,
                    do_sample=True,
                    pad_token_id=ends[0],
                    **settings,
                )
        finally:
            del padded_dev, mask_dev

        speech: list[list[int] | None] = []
        for row in output[:, width:].tolist():
            end = next((at for at, token in enumerate(row) if token in ends), None)
            speech.append(
                None
                if end is None
                else [int(token) for token in re.findall(r"<\|s_(\d+)\|>", tokenizer.decode(row[:end]))]
            )
        return speech

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        reference_audio: list[bytes | None],
        seed: list[int],
    ) -> list[bytes]:

        if not (len(text) == len(language) == len(voice_id) == len(reference_audio) == len(seed)):
            raise ValueError(
                f"Mismatched batch lengths: text={len(text)}, language={len(language)}, "
                f"voice_id={len(voice_id)}, reference_audio={len(reference_audio)}, "
                f"seed={len(seed)}"
            )
        if not text:
            return []
        for lang in language:
            base = lang.strip().lower().split("-")[0]
            if base not in _SUPPORTED_LANGUAGES:
                raise ValueError(
                    f"MioTTS does not support language {lang!r}; supported: {sorted(_SUPPORTED_LANGUAGES)}"
                )
        if self.model is None:
            self._load()

        n = len(text)
        order_idx = sorted(range(n), key=lambda i: len(text[i]))
        ordered_texts = [text[i] for i in order_idx]
        ordered_seeds = [seed[i] for i in order_idx]
        results: list[bytes | None] = [None] * n

        with gpu_inference_guard(self._device):
            speech = self._speech_tokens(ordered_texts, ordered_seeds)
            token_lists: list[list[int]] = []
            for tokens in speech:
                if tokens is None:
                    raise GenerationLimitError("MioTTS reached its generation limit")
                if not tokens:
                    raise RuntimeError("MioTTS returned no audio tokens")
                token_lists.append(tokens)

            embeddings = self._voice_embeddings(reference_audio, voice_id)
            waves = self._decode_tokens(token_lists, embeddings[order_idx])
            for idx, wav in zip(order_idx, waves, strict=True):
                results[idx] = wav

        return ordered(results)
