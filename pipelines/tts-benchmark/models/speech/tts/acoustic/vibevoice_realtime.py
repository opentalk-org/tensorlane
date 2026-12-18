"""VibeVoice Realtime 0.5B: Microsoft's streaming-text diffusion model on a Qwen2.5 0.5B
language model, trained on English only, no Polish, MIT. Uses precomputed voice preset
tensors (`en-Emma_woman`, `en-Carter_man`, ...) stored in `voices_dir` (or `model_dir / "voices"`).

Groups requests by voice preset and runs true length-sorted batched streaming generation
(batched `forward_lm`, batched `forward_tts_lm` with full `(B, W)` `tts_text_masks` and
exhausted-text protection, batched CFG diffusion with zero-sync GPU per-row RNG, batched
`acoustic_tokenizer.decode`, and periodic window-level EOS checks).
"""

from __future__ import annotations

from collections import OrderedDict
from pathlib import Path

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    Precision,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..provider_batches import complete
from .vibevoice_prefill import (
    _expand_prefilled_tree,
    _load_kwargs,
    _sample_speech_tokens_batched,
)

SAMPLE_RATE = 24000
DEFAULT_VOICE = "en-Emma_woman"
TTS_TEXT_WINDOW_SIZE = 5
TTS_SPEECH_WINDOW_SIZE = 6


class VibeVoiceRealtime:
    """Stateful batched VibeVoice Realtime 0.5B op with CPU-offloaded bounded preset KV cache."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        voices_dir: Path | None = None,
        tokenizer_dir: Path | None = None,
        precision: Precision = "bf16",
        cfg_scale: float = 1.5,
        ddpm_steps: int = 5,
        default_voice: str = DEFAULT_VOICE,
        max_cache_entries: int = 32,
    ) -> None:
        if precision not in ("bf16", "fp16", "int8", "fp32"):
            raise ValueError(f"Unsupported VibeVoice Realtime precision {precision!r}")
        if precision == "int8" and checkpoint is not None:
            raise ValueError(
                "Cannot load an unquantized checkpoint override into an int8 VibeVoice Realtime model"
            )
        if cfg_scale <= 0.0:
            raise ValueError(f"cfg_scale must be positive, got {cfg_scale!r}")
        if ddpm_steps <= 0:
            raise ValueError(f"ddpm_steps must be positive, got {ddpm_steps!r}")
        if max_cache_entries <= 0:
            raise ValueError(f"max_cache_entries must be positive, got {max_cache_entries!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = None if checkpoint is None else Path(checkpoint)
        self.voices_dir = None if voices_dir is None else Path(voices_dir)
        self.tokenizer_dir = None if tokenizer_dir is None else Path(tokenizer_dir)
        self.precision: Precision = precision
        self.cfg_scale = float(cfg_scale)
        self.ddpm_steps = int(ddpm_steps)
        self.default_voice = default_voice
        self.max_cache_entries = int(max_cache_entries)

        self.processor = None
        self.model = None
        self._device = None
        self._dtype = None
        self._voice_cache: OrderedDict[str, object] = OrderedDict()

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

    def _generate_voice_group(self, voice_name: str, texts: list[str], seeds: list[int]) -> list[bytes]:
        """True batched streaming generation for all rows sharing a voice preset."""
        import torch
        from vibevoice.modular.modeling_vibevoice_streaming_inference import (
            _update_model_kwargs_for_generation,
        )
        from vibevoice.modular.modular_vibevoice_tokenizer import (
            VibeVoiceTokenizerStreamingCache,
        )

        assert self.processor is not None and self.model is not None
        processor = self.processor
        model = self.model
        tokenizer = processor.tokenizer
        device = model.device
        batch_size = len(texts)

        preset_cpu = self._voice_cpu(voice_name)
        prefilled = _expand_prefilled_tree(preset_cpu, batch_size, device, self._dtype)

        token_lists = [tokenizer.encode(t.strip() + "\n", add_special_tokens=False) for t in texts]
        for idx, toks in enumerate(token_lists):
            if not toks:
                raise ValueError(f"VibeVoice Realtime received empty/non-tokenizable text at row {idx}")

        max_text_len = max(len(toks) for toks in token_lists)
        pad_id = tokenizer.pad_id
        tts_text_ids = torch.full((batch_size, max_text_len), pad_id, dtype=torch.long, device=device)
        tts_text_valid = torch.zeros((batch_size, max_text_len), dtype=torch.bool, device=device)
        for i, toks in enumerate(token_lists):
            tts_text_ids[i, : len(toks)] = torch.tensor(toks, dtype=torch.long, device=device)
            tts_text_valid[i, : len(toks)] = True

        lm_len = prefilled["lm"].last_hidden_state.size(1)
        tts_lm_len = prefilled["tts_lm"].last_hidden_state.size(1)
        neg_text_input_id = tokenizer.convert_tokens_to_ids("<|image_pad|>")
        max_pos = int(model.config.decoder_config.max_position_embeddings)
        max_new_tokens = max(1, min(max_pos - tts_lm_len, max(64, max_text_len * 8)))

        input_ids_init = torch.full((batch_size, lm_len), pad_id, dtype=torch.long, device=device)
        attention_mask_init = torch.ones((batch_size, lm_len), dtype=torch.long, device=device)
        tts_lm_input_ids_init = torch.full((batch_size, tts_lm_len), pad_id, dtype=torch.long, device=device)
        tts_lm_attention_mask_init = torch.ones((batch_size, tts_lm_len), dtype=torch.long, device=device)

        _, model_kwargs, input_ids = model._build_generate_config_model_kwargs(
            {"do_sample": False},
            None,
            tokenizer,
            return_processors=False,
            input_ids=input_ids_init,
            attention_mask=attention_mask_init,
            max_new_tokens=max_new_tokens,
        )
        tts_lm_gen_cfg, tts_lm_model_kwargs, tts_lm_input_ids = model._build_generate_config_model_kwargs(
            None,
            None,
            tokenizer,
            return_processors=False,
            input_ids=tts_lm_input_ids_init,
            attention_mask=tts_lm_attention_mask_init,
            max_new_tokens=max_new_tokens,
        )
        _, tts_lm_neg_model_kwargs, tts_lm_neg_input_ids = model._build_generate_config_model_kwargs(
            None,
            None,
            tokenizer,
            return_processors=False,
            input_ids=torch.full((batch_size, 1), neg_text_input_id, dtype=torch.long, device=device),
            attention_mask=torch.ones((batch_size, 1), dtype=torch.long, device=device),
            max_new_tokens=max_new_tokens,
        )

        first_window = min(TTS_TEXT_WINDOW_SIZE, max_text_len)
        outputs = prefilled["lm"]
        tts_lm_outputs = prefilled["tts_lm"]
        tts_lm_neg_outputs = prefilled["neg_tts_lm"]

        model_kwargs = _update_model_kwargs_for_generation(outputs, model_kwargs, num_new_tokens=first_window)
        tts_lm_model_kwargs = _update_model_kwargs_for_generation(
            tts_lm_outputs, tts_lm_model_kwargs, num_new_tokens=first_window
        )
        tts_lm_neg_model_kwargs = model._update_model_kwargs_for_generation(
            tts_lm_neg_outputs, tts_lm_neg_model_kwargs, is_encoder_decoder=False
        )

        acoustic_cache = VibeVoiceTokenizerStreamingCache()
        all_indices = torch.arange(batch_size, dtype=torch.long, device=device)
        acoustic_indices = all_indices.to(model.model.acoustic_tokenizer.device)
        finished_tags = torch.zeros(batch_size, dtype=torch.bool, device=device)
        reach_max_step = torch.zeros(batch_size, dtype=torch.bool, device=device)
        row_seeds = torch.tensor([int(s) & 0xFFFFFFFF for s in seeds], dtype=torch.int64, device=device)
        row_steps = torch.zeros(batch_size, dtype=torch.int64, device=device)

        pos_cond_state = tts_lm_outputs.last_hidden_state[:, -1, :]
        neg_cond_state = tts_lm_neg_outputs.last_hidden_state[:, -1, :]

        # Record `(audio_chunk, active_mask)` per speech step without per-step GPU->CPU syncs.
        step_audio_records: list[tuple[object, object]] = []
        win_idx = 0

        try:
            while True:
                start = win_idx * TTS_TEXT_WINDOW_SIZE
                end = (win_idx + 1) * TTS_TEXT_WINDOW_SIZE
                next_end = (win_idx + 2) * TTS_TEXT_WINDOW_SIZE
                cur_text = tts_text_ids[:, start:end]
                cur_valid = tts_text_valid[:, start:end]
                next_window = tts_text_ids[:, end:next_end].shape[1]
                win_idx += 1

                if cur_text.shape[1] > 0:
                    input_ids = torch.cat([input_ids, cur_text], dim=-1)
                    tts_lm_input_ids = torch.cat([tts_lm_input_ids, cur_text], dim=-1)
                    if tts_lm_input_ids.shape[1] > tts_lm_gen_cfg.max_length:
                        reach_max_step |= ~finished_tags
                        break

                    # Mask padded text slots for shorter/exhausted rows and pass full (B, W) tts_text_masks.
                    valid_long = cur_valid.long()
                    model_kwargs["attention_mask"][:, -cur_text.shape[1] :] = valid_long
                    tts_lm_model_kwargs["attention_mask"][:, -cur_text.shape[1] :] = valid_long

                    model_inputs = model.prepare_inputs_for_generation(input_ids, **model_kwargs)
                    outputs = model.forward_lm(
                        **model_inputs,
                        return_dict=True,
                        output_attentions=False,
                        output_hidden_states=False,
                    )
                    model_kwargs = _update_model_kwargs_for_generation(
                        outputs, model_kwargs, num_new_tokens=next_window
                    )

                    tts_inputs = model.prepare_inputs_for_generation(tts_lm_input_ids, **tts_lm_model_kwargs)
                    tts_lm_outputs = model.forward_tts_lm(
                        **tts_inputs,
                        tts_text_masks=valid_long,
                        lm_last_hidden_state=outputs.last_hidden_state,
                        return_dict=True,
                        output_attentions=False,
                        output_hidden_states=False,
                    )
                    tts_lm_model_kwargs = model._update_model_kwargs_for_generation(
                        tts_lm_outputs, tts_lm_model_kwargs, is_encoder_decoder=False
                    )

                    # Only update conditioning from the last non-PAD text token of rows with remaining text;
                    # exhausted-text rows keep their prior valid speech hidden state.
                    valid_counts = valid_long.sum(dim=1)
                    has_text = valid_counts > 0
                    last_valid_idx = (valid_counts - 1).clamp(min=0)
                    new_cond = tts_lm_outputs.last_hidden_state[all_indices, last_valid_idx, :]
                    pos_cond_state = torch.where(has_text.unsqueeze(-1), new_cond, pos_cond_state)

                for cur_speech_index in range(TTS_SPEECH_WINDOW_SIZE):
                    active_mask = ~finished_tags
                    speech_latent = _sample_speech_tokens_batched(
                        model,
                        pos_cond_state,
                        neg_cond_state,
                        self.cfg_scale,
                        row_seeds,
                        row_steps,
                    ).unsqueeze(1)
                    row_steps = row_steps + active_mask.to(torch.int64)

                    scaled_latent = speech_latent / model.model.speech_scaling_factor.to(
                        speech_latent.device
                    ) - model.model.speech_bias_factor.to(speech_latent.device)
                    audio_chunk = model.model.acoustic_tokenizer.decode(
                        scaled_latent.to(model.model.acoustic_tokenizer.device),
                        cache=acoustic_cache,
                        sample_indices=acoustic_indices,
                        use_cache=True,
                        debug=False,
                    )
                    step_audio_records.append((audio_chunk, active_mask.clone()))

                    acoustic_embed = model.model.acoustic_connector(speech_latent)
                    ones_tok = torch.ones((batch_size, 1), dtype=tts_lm_input_ids.dtype, device=device)
                    tts_lm_input_ids = torch.cat([tts_lm_input_ids, ones_tok], dim=-1)
                    if tts_lm_input_ids.shape[1] > tts_lm_gen_cfg.max_length:
                        break

                    tts_inputs = model.prepare_inputs_for_generation(tts_lm_input_ids, **tts_lm_model_kwargs)
                    tts_lm_outputs = model.forward_tts_lm(
                        **tts_inputs,
                        tts_text_masks=torch.zeros((batch_size, 1), dtype=torch.long, device=device),
                        lm_last_hidden_state=acoustic_embed,
                        return_dict=True,
                        output_attentions=False,
                        output_hidden_states=False,
                    )
                    if cur_speech_index == TTS_SPEECH_WINDOW_SIZE - 1 and next_window > 0:
                        tts_lm_model_kwargs = _update_model_kwargs_for_generation(
                            tts_lm_outputs,
                            tts_lm_model_kwargs,
                            num_new_tokens=next_window,
                        )
                    else:
                        tts_lm_model_kwargs = model._update_model_kwargs_for_generation(
                            tts_lm_outputs,
                            tts_lm_model_kwargs,
                            is_encoder_decoder=False,
                        )

                    tts_lm_neg_input_ids = torch.cat([tts_lm_neg_input_ids, ones_tok], dim=-1)
                    neg_inputs = model.prepare_inputs_for_generation(
                        tts_lm_neg_input_ids, **tts_lm_neg_model_kwargs
                    )
                    tts_lm_neg_outputs = model.forward_tts_lm(
                        **neg_inputs,
                        tts_text_masks=torch.zeros((batch_size, 1), dtype=torch.long, device=device),
                        lm_last_hidden_state=acoustic_embed,
                        return_dict=True,
                        output_attentions=False,
                        output_hidden_states=False,
                    )
                    tts_lm_neg_model_kwargs = model._update_model_kwargs_for_generation(
                        tts_lm_neg_outputs,
                        tts_lm_neg_model_kwargs,
                        is_encoder_decoder=False,
                    )

                    pos_cond_state = tts_lm_outputs.last_hidden_state[:, -1, :]
                    neg_cond_state = tts_lm_neg_outputs.last_hidden_state[:, -1, :]
                    eos_probs = torch.sigmoid(model.tts_eos_classifier(pos_cond_state).float()).squeeze(-1)
                    finished_tags |= eos_probs > 0.5

                if tts_lm_input_ids.shape[1] > tts_lm_gen_cfg.max_length:
                    reach_max_step |= ~finished_tags
                    break
                # Check completion once per speech window instead of every step.
                if bool(finished_tags.all()):
                    break
        finally:
            del prefilled, acoustic_cache

        audio_chunks: list[list[object]] = [[] for _ in range(batch_size)]
        for chunk_batch, active_mask in step_audio_records:
            active_cpu = active_mask.cpu().tolist()
            for row_idx, is_active in enumerate(active_cpu):
                if is_active:
                    audio_chunks[row_idx].append(chunk_batch[row_idx])

        group_outputs: list[bytes] = []
        reach_cpu = reach_max_step.cpu().tolist()
        for row_idx in range(batch_size):
            if reach_cpu[row_idx]:
                raise GenerationLimitError("VibeVoice Realtime reached its generation limit")
            if not audio_chunks[row_idx]:
                raise RuntimeError("VibeVoice Realtime returned no audio")
            audio = torch.cat(audio_chunks[row_idx], dim=-1)
            group_outputs.append(encode_wav_bytes(audio.float().cpu().numpy(), SAMPLE_RATE))
        return group_outputs

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not text:
            return []
        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError("All batched inputs to VibeVoice Realtime must have the same length")
        for lang in language:
            if lang.lower().split("-")[0] != "en":
                raise ValueError(f"VibeVoice Realtime speaks English only, not {lang!r}")

        if self.model is None:
            self._load()

        # Group by voice preset, then length-sort within each group for tight batching.
        groups: dict[str, list[int]] = {}
        for idx, item_voice in enumerate(voice_id):
            vname = item_voice or self.default_voice
            groups.setdefault(vname, []).append(idx)

        results: list[bytes | None] = [None] * len(text)
        with gpu_inference_guard(self._device):
            for vname, indices in groups.items():
                ordered = sorted(indices, key=lambda i: len(text[i]))
                group_wavs = self._generate_voice_group(
                    vname,
                    [text[i] for i in ordered],
                    [seed[i] for i in ordered],
                )
                for orig_idx, wav_bytes in zip(ordered, group_wavs, strict=True):
                    results[orig_idx] = wav_bytes

        return complete(results)
