"""OmniVoice: k2-fsa's ~1B masked diffusion speech model (600+ languages, Apache 2.0 code).

Loads weights and audio tokenizer strictly from local directories (`local_files_only=True`,
zero runtime downloads), caches CPU-offloaded voice-clone prompts in `RefCache` using
in-memory WAV decoding (zero `/tmp` files), and runs true length-sorted batched diffusion
with per-row `torch.Generator` float32-clamped Gumbel sampling.
"""

from __future__ import annotations

import math
from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..provider_batches import by_shape

OmniVoicePrecision = Literal["bf16", "fp16", "fp32"]


def _gumbel_sample_seeded(logits, temperature: float, generator):
    """Add float32-clamped Gumbel noise from a per-row `torch.Generator`."""
    import torch

    logits_f32 = logits.float()
    u = torch.empty(logits_f32.shape, dtype=torch.float32, device=logits_f32.device).uniform_(
        generator=generator
    )
    u.clamp_(1e-6, 1.0 - 1e-6)
    gumbel_noise = -torch.log(-torch.log(u))
    return logits_f32 / float(temperature) + gumbel_noise


def _predict_tokens_seeded(model, c_logits, u_logits, gen_config, generator):
    """Compute CFG log-probs and sample/argmax tokens in float32 using a per-row generator."""
    import torch.nn.functional as F
    from omnivoice.models.omnivoice import _filter_top_k

    c_f32 = c_logits.float()
    if gen_config.guidance_scale != 0:
        c_log_probs = F.log_softmax(c_f32, dim=-1)
        u_log_probs = F.log_softmax(u_logits.float(), dim=-1)
        log_probs = F.log_softmax(
            c_log_probs + gen_config.guidance_scale * (c_log_probs - u_log_probs),
            dim=-1,
        )
    else:
        log_probs = F.log_softmax(c_f32, dim=-1)

    log_probs[..., model.config.audio_mask_id] = -float("inf")

    if gen_config.class_temperature > 0.0:
        filtered = _filter_top_k(log_probs, ratio=0.1)
        pred_tokens = _gumbel_sample_seeded(filtered, gen_config.class_temperature, generator).argmax(dim=-1)
    else:
        pred_tokens = log_probs.argmax(dim=-1)

    confidence_scores = log_probs.max(dim=-1)[0]
    return pred_tokens, confidence_scores


class OmniVoice:
    """Stateful batched OmniVoice op: offline weights, in-memory prompts, per-row RNG."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        audio_tokenizer_dir: Path | None = None,
        precision: OmniVoicePrecision = "fp16",
        num_step: int = 32,
        guidance_scale: float = 2.0,
        t_shift: float = 0.1,
        position_temperature: float = 5.0,
        class_temperature: float = 0.0,
        max_prompt_cache: int = 64,
    ) -> None:
        if precision not in ("bf16", "fp16", "fp32"):
            raise ValueError(f"Unsupported OmniVoice precision {precision!r}")
        if num_step <= 0:
            raise ValueError(f"OmniVoice num_step must be positive, got {num_step!r}")
        if guidance_scale < 0:
            raise ValueError(f"OmniVoice guidance_scale must be non-negative, got {guidance_scale!r}")
        if t_shift <= 0:
            raise ValueError(f"OmniVoice t_shift must be positive, got {t_shift!r}")
        if position_temperature < 0:
            raise ValueError(
                f"OmniVoice position_temperature must be non-negative, got {position_temperature!r}"
            )
        if class_temperature < 0:
            raise ValueError(f"OmniVoice class_temperature must be non-negative, got {class_temperature!r}")
        if max_prompt_cache <= 0:
            raise ValueError(f"OmniVoice max_prompt_cache must be positive, got {max_prompt_cache!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.audio_tokenizer_dir = (
            Path(audio_tokenizer_dir)
            if audio_tokenizer_dir is not None
            else self.model_dir / "audio_tokenizer"
        )
        self.precision: OmniVoicePrecision = precision
        self.num_step = int(num_step)
        self.guidance_scale = float(guidance_scale)
        self.t_shift = float(t_shift)
        self.position_temperature = float(position_temperature)
        self.class_temperature = float(class_temperature)
        self._model = None
        self._config = None
        self._device = None
        self._dtype = None
        self._prompt_cache: RefCache[object] = RefCache(max_entries=max_prompt_cache)

    def _load(self) -> None:
        from omnivoice import OmniVoice as OmniVoiceModel
        from omnivoice import OmniVoiceGenerationConfig
        from omnivoice.utils.duration import RuleDurationEstimator
        from transformers import (
            AutoFeatureExtractor,
            AutoTokenizer,
            HiggsAudioV2TokenizerModel,
            PreTrainedModel,
        )

        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"OmniVoice model directory not found: {self.model_dir}")
        if not self.audio_tokenizer_dir.is_dir():
            raise FileNotFoundError(
                f"OmniVoice audio_tokenizer directory not found: {self.audio_tokenizer_dir}"
            )
        if self.checkpoint is not None and not self.checkpoint.is_file():
            raise FileNotFoundError(f"OmniVoice checkpoint not found: {self.checkpoint}")

        device, dtype = resolve_device_dtype(self.precision)

        # Load strictly offline on CPU in target dtype before moving to GPU (avoids fp32+bf16 spike).
        model = PreTrainedModel.from_pretrained.__func__(
            OmniVoiceModel,
            str(self.model_dir),
            dtype=dtype,
            local_files_only=True,
        )
        if self.checkpoint is not None:
            from safetensors.torch import load_file

            state = {
                k: v.to(dtype=dtype) if v.is_floating_point() else v
                for k, v in load_file(str(self.checkpoint), device="cpu").items()
            }
            model.load_state_dict(state, strict=False)
        model.to(dtype=dtype)
        model.to(device=device)
        model.eval()

        model.text_tokenizer = AutoTokenizer.from_pretrained(str(self.model_dir), local_files_only=True)
        model.audio_tokenizer = (
            HiggsAudioV2TokenizerModel.from_pretrained(str(self.audio_tokenizer_dir), local_files_only=True)
            .to(device=device)
            .eval()
        )
        model.feature_extractor = AutoFeatureExtractor.from_pretrained(
            str(self.audio_tokenizer_dir), local_files_only=True
        )
        model.sampling_rate = int(model.feature_extractor.sampling_rate)
        model.duration_estimator = RuleDurationEstimator()

        self._device = device
        self._dtype = dtype
        self._model = model
        self._config = OmniVoiceGenerationConfig(
            num_step=self.num_step,
            guidance_scale=self.guidance_scale,
            t_shift=self.t_shift,
            position_temperature=self.position_temperature,
            class_temperature=self.class_temperature,
        )

    def _encode_references(self, clips):
        """Encode all equally long clips together. HiggsAudioV2 has no sample mask."""
        import numpy as np
        import torch
        from omnivoice.utils.audio import remove_silence

        model = self._model
        codec = model.audio_tokenizer
        hop = codec.config.hop_length
        rate = int(model.sampling_rate)

        def prepare(raw):
            samples, _ = decode_wav_bytes(raw, rate=rate)
            rms = float(np.sqrt(np.mean(samples**2)))
            wave = samples[None]
            if 0 < rms < 0.1:
                wave = wave * 0.1 / rms
            if self._config.preprocess_prompt:
                wave = remove_silence(wave, rate, mid_sil=200, lead_sil=100, trail_sil=200)
            length = wave.shape[-1] // hop * hop
            if not length:
                raise ValueError("OmniVoice reference is shorter than one codec frame")
            return torch.from_numpy(wave[:, :length]), rms

        def forward(group):
            batch = torch.stack([wave for wave, _ in group]).to(codec.device)
            codes = codec.encode(batch).audio_codes.detach().cpu()
            return [(row, rms) for row, (_, rms) in zip(codes, group, strict=True)]

        return by_shape([prepare(raw) for raw in clips], lambda pair: pair[0].shape, forward)

    def _prepare_task(self, text, language, voices, references, transcripts):
        # The upstream helper tests only the first row to determine whether
        # every prompt is a clone. Prepare text once and attach individual
        # reference tokens afterwards so mixed requests preserve both modes.
        model = self._model
        speakers = [v if raw is None else None for v, raw in zip(voices, references, strict=True)]
        task = model._preprocess_all(text=text, language=language, instruct=speakers)
        positions = [i for i, raw in enumerate(references) if raw is not None]
        if not positions:
            return task
        from omnivoice.utils.text import add_punctuation

        prompts = self._prompt_cache.get_many([references[i] for i in positions], self._encode_references)
        for i, (codes, rms) in zip(positions, prompts, strict=True):
            phrase = transcripts[i].strip()
            if self._config.preprocess_prompt:
                phrase = add_punctuation(phrase)
            task.ref_texts[i] = phrase
            task.ref_audio_tokens[i] = codes.to(self._device)
            task.ref_rms[i] = rms
            task.target_lens[i] = model._estimate_target_tokens(task.texts[i], phrase, codes.size(-1))
        return task

    def _generate_iterative_batched(self, task, seeds: list[int]):
        """True batched masked-diffusion loop with per-row `torch.Generator` streams."""
        import torch
        from omnivoice.models.omnivoice import _get_time_steps

        assert self._model is not None and self._config is not None
        assert self._device is not None and self._dtype is not None
        model = self._model
        gen_config = self._config
        device = self._device
        batch_size = task.batch_size

        inputs_list = [
            model._prepare_inference_inputs(
                task.texts[i],
                task.target_lens[i],
                task.ref_texts[i],
                task.ref_audio_tokens[i],
                task.langs[i],
                task.instructs[i],
                gen_config.denoise,
            )
            for i in range(batch_size)
        ]

        c_lens = [int(inp["input_ids"].size(2)) for inp in inputs_list]
        max_c_len = max(c_lens)
        num_cb = int(model.config.num_audio_codebook)
        mask_id = int(model.config.audio_mask_id)

        batch_input_ids = torch.full(
            (2 * batch_size, num_cb, max_c_len),
            mask_id,
            dtype=torch.long,
            device=device,
        )
        batch_audio_mask = torch.zeros((2 * batch_size, max_c_len), dtype=torch.bool, device=device)
        batch_attention_mask = torch.zeros(
            (2 * batch_size, 1, max_c_len, max_c_len), dtype=torch.bool, device=device
        )

        for i, inp in enumerate(inputs_list):
            c_len, u_len = c_lens[i], int(task.target_lens[i])
            batch_input_ids[i, :, :c_len] = inp["input_ids"]
            batch_audio_mask[i, :c_len] = inp["audio_mask"]
            batch_attention_mask[i, :, :c_len, :c_len] = True
            if max_c_len > c_len:
                pad_diag = torch.arange(c_len, max_c_len, device=device)
                batch_attention_mask[i, :, pad_diag, pad_diag] = True

            batch_input_ids[batch_size + i, :, :u_len] = inp["input_ids"][..., -u_len:]
            batch_audio_mask[batch_size + i, :u_len] = inp["audio_mask"][..., -u_len:]
            batch_attention_mask[batch_size + i, :, :u_len, :u_len] = True
            if max_c_len > u_len:
                pad_diag = torch.arange(u_len, max_c_len, device=device)
                batch_attention_mask[batch_size + i, :, pad_diag, pad_diag] = True

        tokens = torch.full(
            (batch_size, num_cb, max(task.target_lens)),
            mask_id,
            dtype=torch.long,
            device=device,
        )

        timesteps = _get_time_steps(
            t_start=0.0,
            t_end=1.0,
            num_step=gen_config.num_step,
            t_shift=gen_config.t_shift,
        ).tolist()
        schedules: list[list[int]] = []
        for t_len in task.target_lens:
            total_mask = int(t_len) * num_cb
            rem = total_mask
            sched: list[int] = []
            for step in range(gen_config.num_step):
                num = (
                    rem
                    if step == gen_config.num_step - 1
                    else min(
                        math.ceil(total_mask * (timesteps[step + 1] - timesteps[step])),
                        rem,
                    )
                )
                sched.append(int(num))
                rem -= int(num)
            schedules.append(sched)

        layer_ids = torch.arange(num_cb, device=device, dtype=torch.float32).view(1, -1, 1)
        generators = [torch.Generator(device=device).manual_seed(int(s)) for s in seeds]

        for step in range(gen_config.num_step):
            with autocast_ctx(device, self._dtype):
                batch_logits = model(
                    input_ids=batch_input_ids,
                    audio_mask=batch_audio_mask,
                    attention_mask=batch_attention_mask,
                ).logits.to(torch.float32)

            for i in range(batch_size):
                k = schedules[i][step]
                if k <= 0:
                    continue
                c_len, t_len = c_lens[i], int(task.target_lens[i])
                c_logits = batch_logits[i : i + 1, :, c_len - t_len : c_len, :]
                u_logits = batch_logits[batch_size + i : batch_size + i + 1, :, :t_len, :]

                pred_tokens, scores = _predict_tokens_seeded(
                    model, c_logits, u_logits, gen_config, generators[i]
                )
                scores = scores - (layer_ids * gen_config.layer_penalty_factor)
                if gen_config.position_temperature > 0.0:
                    scores = _gumbel_sample_seeded(scores, gen_config.position_temperature, generators[i])

                sample_tokens = tokens[i : i + 1, :, :t_len]
                scores.masked_fill_(sample_tokens != mask_id, -float("inf"))

                _, topk_idx = torch.topk(scores.flatten(), k)
                flat_tokens = sample_tokens.flatten()
                flat_tokens[topk_idx] = pred_tokens.flatten()[topk_idx]
                sample_tokens.copy_(flat_tokens.view_as(sample_tokens))

                tokens[i : i + 1, :, :t_len] = sample_tokens
                batch_input_ids[i : i + 1, :, c_len - t_len : c_len] = sample_tokens
                batch_input_ids[batch_size + i : batch_size + i + 1, :, :t_len] = sample_tokens

        return [tokens[i, :, : int(task.target_lens[i])] for i in range(batch_size)]

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        reference_audio: list[bytes | None],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (
            len(text)
            == len(language)
            == len(voice_id)
            == len(reference_audio)
            == len(reference_text)
            == len(seed)
        ):
            raise ValueError("All batched inputs to OmniVoice must have equal length")
        if not text:
            return []
        for raw, phrase in zip(reference_audio, reference_text, strict=True):
            if raw is not None and not (phrase or "").strip():
                raise ValueError("OmniVoice cloning requires a nonempty reference_text")

        if self._model is None:
            self._load()
        assert self._model is not None and self._config is not None

        model = self._model
        gen_config = self._config
        sample_rate = int(model.sampling_rate)

        with gpu_inference_guard(self._device):
            full_task = self._prepare_task(text, language, voice_id, reference_audio, reference_text)

            # Length-sort rows by target token count to minimize attention padding waste.
            order = sorted(range(full_task.batch_size), key=lambda i: full_task.target_lens[i])
            sorted_task = full_task.slice_task(order)
            sorted_seeds = [int(seed[i]) for i in order]

            token_results = self._generate_iterative_batched(sorted_task, sorted_seeds)

            # Bucket equal-length token sequences and batch HiggsAudioV2TokenizerModel.decode.
            import torch

            tok_device = model.audio_tokenizer.device
            buckets: dict[int, list[tuple[int, object]]] = {}
            for sorted_pos, orig_idx in enumerate(order):
                tok = token_results[sorted_pos]
                buckets.setdefault(int(tok.shape[-1]), []).append((orig_idx, tok))

            decoded_raw: dict[int, object] = {}
            for entries in buckets.values():
                batch_toks = torch.stack([tok.to(tok_device) for _, tok in entries], dim=0)
                audio_vals = model.audio_tokenizer.decode(batch_toks).audio_values.float().cpu().numpy()
                for b_pos, (orig_idx, _) in enumerate(entries):
                    decoded_raw[orig_idx] = audio_vals[b_pos]

        outputs: list[bytes] = [b""] * len(text)
        for orig_idx in range(len(text)):
            samples = model._post_process_audio(
                decoded_raw[orig_idx],
                ref_rms=full_task.ref_rms[orig_idx],
                gen_config=gen_config,
            ).squeeze(0)
            outputs[orig_idx] = encode_wav_bytes(samples, sample_rate)
        return outputs
