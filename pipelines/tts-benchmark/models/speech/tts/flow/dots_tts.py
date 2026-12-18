"""dots.tts (soar): rednote-hilab's 2B continuous autoregressive model (an LLM with a
flow-matching head over a 48 kHz audio VAE), 24 languages (Polish and English included),
Apache 2.0. It clones the voice of a reference recording, with its transcript (continuation)
or without (speaker embedding only).

Batches LLM prefill, continuous AR decode (DiT ODE + patch encoder + KV-cached LLM), and
BigVGAN/VAE vocoding across the incoming batch with per-row `torch.Generator` seeds.
"""

from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from .dots_flow import _solve_fm_step_batched

_MAX_REF_CACHE = 64
_SUPPORTED_PRECISIONS: tuple[Literal["bf16", "fp16", "fp32"], ...] = (
    "bf16",
    "fp16",
    "fp32",
)


class DotsTTS:
    """Stateful dots.tts op with batched LLM, batched DiT flow matching, and batched vocoding."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Literal["bf16", "fp16", "fp32"] = "bf16",
        num_steps: int = 10,
        guidance_scale: float = 1.2,
        speaker_scale: float = 1.5,
        eos_threshold: float = 0.8,
        compile_step: bool = False,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"dots.tts does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if num_steps < 1:
            raise ValueError(f"num_steps must be >= 1, got {num_steps}")
        if guidance_scale < 0:
            raise ValueError(f"guidance_scale must be >= 0, got {guidance_scale}")
        if speaker_scale < 0:
            raise ValueError(f"speaker_scale must be >= 0, got {speaker_scale}")
        if not 0.0 < eos_threshold <= 1.0:
            raise ValueError(f"eos_threshold must be in (0, 1], got {eos_threshold}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: Literal["bf16", "fp16", "fp32"] = precision
        self.num_steps = num_steps
        self.guidance_scale = guidance_scale
        self.speaker_scale = speaker_scale
        self.eos_threshold = eos_threshold
        self.compile_step = compile_step
        self._runtime = None
        self._device = None
        self._dtype = None
        self._ref_cache: RefCache[object] = RefCache(max_entries=_MAX_REF_CACHE)

    def _load(self) -> None:
        import torch
        from dots_tts.models.dots_tts.model import DotsTtsModel
        from dots_tts.runtime import DotsTtsRuntime
        from transformers import AutoTokenizer

        if not self.model_dir.exists():
            raise FileNotFoundError(f"dots.tts model directory not found: {self.model_dir}")
        device, dtype = resolve_device_dtype(self.precision)
        precision_name = {
            torch.bfloat16: "bfloat16",
            torch.float16: "float16",
            torch.float32: "float32",
        }[dtype]

        validated_dir = DotsTtsModel._validate_pretrained_directory(self.model_dir)
        config = DotsTtsModel._load_pretrained_config(validated_dir)
        llm_config = DotsTtsModel._load_llm_config(validated_dir / DotsTtsModel.LLM_CONFIG_FILENAME)
        tokenizer = AutoTokenizer.from_pretrained(str(validated_dir), local_files_only=True)
        loaded_model = DotsTtsModel(
            config,
            tokenizer=tokenizer,
            latent_stats_path=validated_dir / DotsTtsModel.LATENT_STATS_FILENAME,
            llm_config=llm_config,
        )
        loaded_model._load_pretrained_artifacts(validated_dir)
        if self.checkpoint is not None:
            loaded_model._load_artifact_module(loaded_model.core, str(self.checkpoint))
        runtime = DotsTtsRuntime(
            model=loaded_model,
            pretrained_path=validated_dir,
            precision=precision_name,
            optimize=self.compile_step and device.type == "cuda",
            warmup_on_optimize=False,
        )
        self._runtime = runtime
        self._device = device
        self._dtype = dtype

    def _load_prompt_audio_bytes(self, ref_bytes: bytes):
        import librosa
        import torch
        from dots_tts.utils.audio import high_quality_resample

        assert self._runtime is not None
        samples, sr = decode_wav_bytes(ref_bytes)
        trimmed = librosa.effects.trim(samples, top_db=30)[0]
        audio = torch.from_numpy(trimmed.copy()).unsqueeze(0)
        audio = high_quality_resample(audio, orig_sr=sr, target_sr=self._runtime.sample_rate)
        if audio.ndim == 1:
            audio = audio.unsqueeze(0)
        return audio

    def _prompt_conditioning(self, ref_bytes: bytes, use_prompt_prefill: bool):
        def compute(data: bytes):
            assert self._runtime is not None
            audio = self._load_prompt_audio_bytes(data)
            cond = self._runtime.model._prepare_prompt_conditioning(
                audio,
                use_prompt_prefill=use_prompt_prefill,
                speaker_scale=self.speaker_scale,
            )
            return (
                cond.prompt_patches.cpu() if cond.prompt_patches is not None else None,
                cond.prompt_latents.cpu() if cond.prompt_latents is not None else None,
                cond.g_cond.cpu() if cond.g_cond is not None else None,
            )

        return self._ref_cache.get_or_compute(
            ref_bytes, compute, salt=f"{int(use_prompt_prefill)}:{self.speaker_scale}"
        )

    def _run_group(self, group: list[dict], solver_mode: str, audio_placeholder_ids: set[int]):
        import torch

        assert self._runtime is not None
        runtime = self._runtime
        model = runtime.model
        core = model.core
        device, dtype = self._device, self._dtype
        b = len(group)
        patch_size = int(core.latent_patch_size)

        # 1. Batched left-padded LLM prefill.
        pref_lens = [int(item["prefill_embeds"].shape[0]) for item in group]
        max_pref = max(pref_lens)
        llm_dim = int(group[0]["prefill_embeds"].shape[1])
        padded_pref = torch.zeros((b, max_pref, llm_dim), dtype=dtype, device=device)
        attn_mask = torch.zeros((b, max_pref), dtype=torch.long, device=device)
        for i, (item, plen) in enumerate(zip(group, pref_lens, strict=True)):
            padded_pref[i, max_pref - plen :] = item["prefill_embeds"].to(dtype)
            attn_mask[i, max_pref - plen :] = 1

        llm_out = core._llm_base_model()(
            inputs_embeds=padded_pref,
            attention_mask=attn_mask,
            use_cache=True,
            return_dict=True,
        )
        llm_hiddens_all = core._last_hidden_state(llm_out)
        llm_cache = llm_out.past_key_values
        last_hidden = llm_hiddens_all[:, -1, :]

        # 2. Build per-row initial FM history sequences from prefill hiddens + prompt patches.
        fm_seqs: list[torch.Tensor] = []
        fm_cfg_seqs: list[torch.Tensor] = []
        for i, (item, plen) in enumerate(zip(group, pref_lens, strict=True)):
            offset = max_pref - plen
            row_h = llm_hiddens_all[i : i + 1, offset : offset + plen, :]
            chunks_c: list[torch.Tensor] = []
            chunks_u: list[torch.Tensor] = []
            cursor = 0
            for p_idx, span_pos in enumerate(item["prompt_span_positions"].tolist()):
                if span_pos > cursor:
                    h_slice = row_h[:, span_pos - 1 : span_pos, :]
                    chunks_c.append(core.hidden_proj(h_slice)[0])
                    chunks_u.append(core.hidden_proj(torch.zeros_like(h_slice))[0])
                hist = core.latent_proj(item["p_patches"][:, p_idx])[0]
                chunks_c.append(hist)
                chunks_u.append(hist)
                if model._next_token_is_audio_span(
                    item["schedule"],
                    position=span_pos,
                    audio_placeholder_ids=audio_placeholder_ids,
                ):
                    h_slice = row_h[:, span_pos : span_pos + 1, :]
                    chunks_c.append(core.hidden_proj(h_slice)[0])
                    chunks_u.append(core.hidden_proj(torch.zeros_like(h_slice))[0])
                cursor = span_pos + 1
            if item["prefill_end"] > cursor:
                h_slice = row_h[:, item["prefill_end"] - 1 : item["prefill_end"], :]
                chunks_c.append(core.hidden_proj(h_slice)[0])
                chunks_u.append(core.hidden_proj(torch.zeros_like(h_slice))[0])
            fm_seqs.append(torch.cat(chunks_c, dim=0))
            fm_cfg_seqs.append(torch.cat(chunks_u, dim=0))

        g_cond_batch = (
            torch.cat([item["g_cond"] for item in group], dim=0) if group[0]["g_cond"] is not None else None
        )

        # 3. Uniform unpadded prompt latent history for causal patch_encoder (all rows share p_lat_len).
        if group[0]["p_latents"] is not None and group[0]["p_latents"].shape[1] > 0:
            lat_hist = torch.cat([item["p_latents"] for item in group], dim=0)
        else:
            lat_hist = torch.zeros((b, 0, core.latent_dim), dtype=dtype, device=device)

        # 4. Batched continuous autoregressive decode loop (never runs FM on already-finished rows).
        max_steps = min(
            max(item["max_decode_steps"] for item in group),
            int(runtime.max_generate_length),
        )
        generators = [torch.Generator(device=device).manual_seed(item["seed"]) for item in group]
        has_prefill = [item["has_prefill"] for item in group]
        max_steps_row = [item["max_decode_steps"] for item in group]
        finished = [False] * b
        row_patches: list[list[torch.Tensor]] = [[] for _ in range(b)]
        ones_col = torch.ones((b, 1), dtype=torch.long, device=device)

        for step in range(max_steps):
            active = [i for i in range(b) if not finished[i]]
            if not active:
                break

            eos_probs = core.eos_proj(last_hidden).float().softmax(dim=-1)[:, 1].tolist()
            stop_after_patch = [
                (eos_probs[i] > self.eos_threshold and not (step == 0 and has_prefill[i]))
                or (step + 1 >= max_steps_row[i])
                for i in range(b)
            ]

            active_g = g_cond_batch[active] if g_cond_batch is not None else None
            active_patch = _solve_fm_step_batched(
                core,
                device,
                dtype,
                self.num_steps,
                self.guidance_scale,
                [fm_seqs[i] for i in active],
                [fm_cfg_seqs[i] for i in active],
                active_g,
                [generators[i] for i in active],
                solver_mode,
            )

            audio_patch = torch.zeros((b, patch_size, core.latent_dim), dtype=dtype, device=device)
            for pos, i in enumerate(active):
                patch_i = active_patch[pos : pos + 1]
                audio_patch[i] = patch_i[0]
                row_patches[i].append(core.io_helper.denormalize(patch_i))
                if stop_after_patch[i]:
                    finished[i] = True

            if all(finished) or step + 1 >= max_steps:
                break

            # Batched patch encoder + batched LLM 1-token KV step.
            pe_patch = model._prepare_patch_encoder_input(audio_patch, already_normalized=True).to(dtype)
            lat_hist = torch.cat([lat_hist, pe_patch], dim=1)
            llm_emb = core.patch_encoder(lat_hist)[:, -1:, :].to(dtype)

            attn_mask = torch.cat([attn_mask, ones_col], dim=1)
            llm_out = core._llm_base_model()(
                inputs_embeds=llm_emb,
                attention_mask=attn_mask,
                past_key_values=llm_cache,
                use_cache=True,
                return_dict=True,
            )
            llm_cache = llm_out.past_key_values
            last_hidden = core._last_hidden_state(llm_out)[:, -1, :]

            hist_proj = core.latent_proj(audio_patch)
            hid_proj = core.hidden_proj(last_hidden.unsqueeze(1))
            null_hid_proj = core.hidden_proj(torch.zeros_like(last_hidden.unsqueeze(1)))
            for i in active:
                if not finished[i]:
                    fm_seqs[i] = torch.cat([fm_seqs[i], hist_proj[i], hid_proj[i]], dim=0)
                    fm_cfg_seqs[i] = torch.cat([fm_cfg_seqs[i], hist_proj[i], null_hid_proj[i]], dim=0)

        # 5. Collect per-row payload latents (dropping regenerated prompt tail if prefilled).
        row_latents: list[tuple[dict, torch.Tensor]] = []
        for i, item in enumerate(group):
            start_step = 1 if item["has_prefill"] else 0
            payload = row_patches[i][start_step:]
            if not payload:
                raise RuntimeError("dots.tts produced no decodable audio latents")
            row_latents.append((item, torch.cat(payload, dim=1)[0]))
        return row_latents

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        reference_text: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        import torch

        if not (len(text) == len(language) == len(reference_audio) == len(reference_text) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        if self._runtime is None:
            self._load()
        assert self._runtime is not None

        runtime = self._runtime
        model = runtime.model
        core = model.core
        device, dtype = self._device, self._dtype
        n = len(text)
        rate = int(runtime.sample_rate)
        patch_samples = int(model.config.patch_size * model.hop_size)
        audio_placeholder_ids = set(core.audio_span_token_ids)
        sampling_cfg = model.config.sampling
        solver_mode = sampling_cfg.solver if sampling_cfg is not None else core.mode

        with gpu_inference_guard(device), autocast_ctx(device, dtype):
            # 1. Prepare per-row schedules & cached speaker/prompt conditioning.
            prepared: list[dict] = []
            for i in range(n):
                lang = runtime._resolve_language(language[i], text=text[i])
                proc_text, _ = runtime._process_text(text[i], language=lang, normalize=False)
                proc_prompt = runtime._process_prompt_text(reference_text[i], language=lang)
                use_prefill = bool(proc_prompt)
                p_patches, p_latents, g_cond = self._prompt_conditioning(
                    reference_audio[i], use_prompt_prefill=use_prefill
                )
                p_patch_count = 0 if p_patches is None else int(p_patches.shape[1])
                sched_spec = runtime._build_runtime_generation_schedule(
                    template_name="tts",
                    text=proc_text,
                    prompt_text=proc_prompt,
                    prompt_audio_patch_count=p_patch_count,
                )
                schedule = torch.tensor(
                    sched_spec["schedule_ids"], dtype=torch.long, device=device
                ).unsqueeze(0)
                span_positions = model._find_audio_span_positions(
                    schedule, audio_placeholder_ids=audio_placeholder_ids
                )
                prefill_end, prompt_span_positions = model._locate_prefill_boundary(
                    span_positions=span_positions, prompt_patch_count=p_patch_count
                )
                prompt_patch_embs = None
                if p_latents is not None and p_latents.shape[1] > 0:
                    pe_in = model._prepare_patch_encoder_input(p_latents.to(device))
                    prompt_patch_embs = core.patch_encoder(pe_in.to(dtype))
                prefill_embeds = model._build_prefill_inputs_embeds(
                    schedule[:, :prefill_end],
                    prompt_patch_embeddings=prompt_patch_embs,
                    prompt_span_positions=prompt_span_positions,
                )[0]
                prepared.append(
                    {
                        "orig_idx": i,
                        "seed": seed[i],
                        "schedule": schedule,
                        "prefill_end": prefill_end,
                        "prompt_span_positions": prompt_span_positions,
                        "prefill_embeds": prefill_embeds,
                        "p_patches": p_patches.to(device=device, dtype=dtype)
                        if p_patches is not None
                        else None,
                        "p_latents": p_latents.to(device=device, dtype=dtype)
                        if p_latents is not None
                        else None,
                        "p_lat_len": int(p_latents.shape[1]) if p_latents is not None else 0,
                        "g_cond": g_cond.to(device=device, dtype=dtype) if g_cond is not None else None,
                        "p_patch_count": p_patch_count,
                        "has_prefill": use_prefill and p_patches is not None,
                        "max_decode_steps": int(span_positions.numel()) - p_patch_count,
                    }
                )

            # 2. Group by (has_g_cond, p_lat_len) so g_cond is never dropped and patch_encoder
            #    never sees zero-padded prompt latents.
            groups: dict[tuple[bool, int], list[dict]] = {}
            for item in prepared:
                key = (item["g_cond"] is not None, item["p_lat_len"])
                groups.setdefault(key, []).append(item)

            all_latents: list[tuple[dict, torch.Tensor]] = []
            for group in groups.values():
                group.sort(key=lambda item: int(item["prefill_embeds"].shape[0]))
                all_latents.extend(self._run_group(group, solver_mode, audio_placeholder_ids))

            # 3. Batched vocoder decode bucketed by equal frame count (zero padding bleed).
            voc_buckets: dict[int, list[tuple[dict, torch.Tensor]]] = {}
            for item, lat in all_latents:
                voc_buckets.setdefault(int(lat.shape[0]), []).append((item, lat))

            outputs: list[bytes | None] = [None] * n
            vocoder = model._get_vocoder_inference()
            for flen, bucket in voc_buckets.items():
                batch_lat = torch.stack([lat for _, lat in bucket], dim=0)
                wav_batch = vocoder.decode_latents(batch_lat)
                if wav_batch.ndim == 3:
                    wav_batch = wav_batch.squeeze(1)
                expected_samples = min(flen * int(model.hop_size), wav_batch.shape[-1])
                for pos, (item, _) in enumerate(bucket):
                    arr = wav_batch[pos, :expected_samples].float().cpu().numpy().reshape(-1)
                    if arr.size / patch_samples + item["p_patch_count"] >= runtime.max_generate_length - 1:
                        raise GenerationLimitError("dots.tts reached its generation limit")
                    outputs[item["orig_idx"]] = encode_wav_bytes(arr, rate)

        return [out for out in outputs if out is not None]
