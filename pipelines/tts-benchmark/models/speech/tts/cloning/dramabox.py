"""DramaBox: Resemble AI's expressive dialogue model, a fine-tune of the 3.3B audio half of
LTX-2.3 with a Gemma 3 12B prompt encoder, 48 kHz, English only, no Polish, LTX-2 Community
License (non-commercial). It clones the voice of a reference recording (no transcript used);
without one the prompt alone decides the voice.

Batches Gemma prompt encoding, LTX-2.3 DiT Euler CFG/STG denoising, and Audio VAE+BWE decoding
across incoming rows with per-row `torch.Generator` seeds and CPU-offloaded caches.
"""

from collections import OrderedDict
from dataclasses import replace
from pathlib import Path
from typing import Literal
from unittest.mock import patch

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import RefCache, gpu_inference_guard

WEIGHTS = "dramabox-dit-v1.safetensors"
COMPONENTS = "dramabox-audio-components.safetensors"
DEFAULT_PROMPT = 'A person speaks clearly, "{}"'
_MAX_PROMPT_CACHE = 64
_MAX_REF_CACHE = 64
_MAX_CHUNK_DURATION = 45.0
_TARGET_CHUNK_DURATION = 37.0
_CROSSFADE_MS = 50.0
_REF_DURATION = 10.0
_FPS = 25.0
_SUPPORTED_PRECISIONS: tuple[Literal["bf16", "fp16"], ...] = ("bf16", "fp16")
_SUPPORTED_LANGUAGES = ("en",)


def _host(module):
    """A module's weights, each with a copy in host memory that stays there."""
    return [(weight, weight.data.cpu()) for weight in (*module.parameters(), *module.buffers())]


def _place(weights, device=None):
    """Puts the weights on a device, or back on their host copies without extra allocations."""
    for weight, host in weights:
        weight.data = host if device is None else host.to(device)


class _Prompts:
    """Bounded CPU-offloaded prompt encoder cache. Gemma (8 GB) and the transformer (7 GB)
    take turns on the GPU: Gemma is moved to GPU only while encoding unseen prompts in one batch."""

    def __init__(self, server):
        self.device = server.device
        self.encode = server._prompt_encoder
        self.transformer = _host(server._velocity_model)
        self.known: OrderedDict[str, object] = OrderedDict()

    def _to_cpu(self, value):
        if hasattr(value, "cpu"):
            return value.cpu()
        if isinstance(value, tuple):
            return tuple(self._to_cpu(v) for v in value)
        if isinstance(value, list):
            return [self._to_cpu(v) for v in value]
        if isinstance(value, dict):
            return {k: self._to_cpu(v) for k, v in value.items()}
        return value

    def _to_device(self, value):
        if hasattr(value, "to"):
            return value.to(self.device)
        if isinstance(value, tuple):
            return tuple(self._to_device(v) for v in value)
        if isinstance(value, list):
            return [self._to_device(v) for v in value]
        if isinstance(value, dict):
            return {k: self._to_device(v) for k, v in value.items()}
        return value

    def __call__(self, prompts, **_):
        import torch

        missing = [prompt for prompt in dict.fromkeys(prompts) if prompt not in self.known]
        batch_encoded: dict[str, object] = {}
        if missing:
            try:
                _place(self.transformer)
                _place(self.encode.gemma, self.device)
                with torch.inference_mode():
                    encoded_batch = self.encode(missing)
                    for prompt, encoded in zip(missing, encoded_batch, strict=True):
                        batch_encoded[prompt] = self._to_cpu(encoded)
            finally:
                _place(self.encode.gemma)
                if str(self.device).startswith("cuda"):
                    torch.cuda.empty_cache()
                _place(self.transformer, self.device)

        results = []
        for prompt in prompts:
            if prompt in batch_encoded:
                cpu_val = batch_encoded[prompt]
            else:
                self.known.move_to_end(prompt)
                cpu_val = self.known[prompt]
            results.append(self._to_device(cpu_val))

        # Populate bounded LRU cache after extracting all current-batch results (safe for >64 prompts).
        for prompt, cpu_val in batch_encoded.items():
            self.known[prompt] = cpu_val
            self.known.move_to_end(prompt)
            if len(self.known) > _MAX_PROMPT_CACHE:
                self.known.popitem(last=False)
        return results


def _pad_audio_encodings(encodings: list, device, dtype):
    """Pad variable-length audio prompt context tensors (1, T_i, D) to (B, max_T, D)."""
    import torch

    max_len = max(enc.shape[1] for enc in encodings)
    dim = encodings[0].shape[2]
    padded = torch.zeros((len(encodings), max_len, dim), device=device, dtype=dtype)
    for i, enc in enumerate(encodings):
        padded[i, : enc.shape[1]] = enc[0].to(device=device, dtype=dtype)
    return padded


class DramaBox:
    """Stateful DramaBox op with batched Gemma prompt encoding, DiT denoising, and VAE decoding."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Literal["bf16", "fp16"] = "bf16",
        encoder_dir: Path | None = None,
        cfg_scale: float = 2.5,
        stg_scale: float = 1.5,
        duration_multiplier: float = 1.1,
        num_steps: int = 30,
        compile_step: bool = False,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"DramaBox does not support precision {precision!r}; expected one of {_SUPPORTED_PRECISIONS}"
            )
        if cfg_scale < 1.0:
            raise ValueError(f"cfg_scale must be >= 1.0, got {cfg_scale}")
        if stg_scale < 0:
            raise ValueError(f"stg_scale must be >= 0, got {stg_scale}")
        if duration_multiplier <= 0:
            raise ValueError(f"duration_multiplier must be > 0, got {duration_multiplier}")
        if num_steps < 1:
            raise ValueError(f"num_steps must be >= 1, got {num_steps}")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: Literal["bf16", "fp16"] = precision
        self.encoder_dir = Path(encoder_dir) if encoder_dir is not None else self.model_dir / "gemma"
        self.cfg_scale = cfg_scale
        self.stg_scale = stg_scale
        self.duration_multiplier = duration_multiplier
        self.num_steps = num_steps
        self.compile_step = compile_step
        self._server = None
        self._device = None
        self._ref_cache: RefCache[object] = RefCache(max_entries=_MAX_REF_CACHE)

    def _load(self) -> None:

        import inference_server
        import torch

        device_str = "cuda" if torch.cuda.is_available() else "cpu"
        device = torch.device(device_str)
        build = inference_server.PromptEncoder

        def parked(*args, **settings):
            encoder = build(*args, **settings)
            encoder.gemma = _host(encoder._warm_text_encoder.model)
            _place(encoder.gemma)
            if device.type == "cuda":
                torch.cuda.empty_cache()
            return encoder

        dit_path = str(self.checkpoint if self.checkpoint is not None else self.model_dir / WEIGHTS)
        with patch.object(inference_server, "PromptEncoder", parked):
            server = inference_server.TTSServer(
                checkpoint=dit_path,
                full_checkpoint=str(self.model_dir / COMPONENTS),
                gemma_root=str(self.encoder_dir),
                device=device_str,
                dtype=self.precision,
                compile_model=self.compile_step,
            )
        server._prompt_encoder = _Prompts(server)
        server._prompt_encoder([inference_server.DEFAULT_NEG])
        self._server = server
        self._device = device

    def _encode_ref_latent(self, ref_bytes: bytes):
        import torch
        from ltx_core.model.audio_vae import encode_audio as vae_encode_audio
        from ltx_core.types import Audio

        assert self._server is not None
        samples, sr = decode_wav_bytes(ref_bytes)
        w = torch.from_numpy(samples.copy()).unsqueeze(0).repeat(2, 1).unsqueeze(0).to(self._device)
        target_samples = int(_REF_DURATION * sr)
        if w.shape[-1] < target_samples:
            w = w.repeat(1, 1, (target_samples // w.shape[-1]) + 1)
        w = w[..., :target_samples]
        peak = w.abs().max()
        if peak > 0:
            w = w * (10 ** (-4.0 / 20) / peak)
        voice = Audio(waveform=w, sampling_rate=int(sr))
        ref_latent = self._server._audio_conditioner(lambda enc: vae_encode_audio(voice, enc, None))
        return ref_latent.cpu()

    def _ref_latent(self, ref_bytes: bytes | None):
        if ref_bytes is None:
            return None
        return self._ref_cache.get_or_compute(ref_bytes, self._encode_ref_latent)

    def _denoise_and_decode_group(self, group: list[dict], neg_ctx):
        import inference_server
        import torch
        from audio_conditioning import AudioConditionByReferenceLatent
        from ltx_core.components.diffusion_steps import EulerDiffusionStep
        from ltx_core.components.guiders import MultiModalGuider, MultiModalGuiderParams
        from ltx_core.components.schedulers import LTX2Scheduler
        from ltx_core.model.transformer.model import X0Model
        from ltx_core.tools import AudioLatentTools
        from ltx_core.types import AudioLatentShape, VideoPixelShape
        from ltx_pipelines.utils.denoisers import GuidedDenoiser
        from ltx_pipelines.utils.samplers import euler_denoising_loop

        assert self._server is not None
        server = self._server
        device, dtype = server.device, server.dtype
        b = len(group)

        max_n_frames = max(item["n_frames"] for item in group)
        pixel_shape = VideoPixelShape(batch=b, frames=max_n_frames, height=64, width=64, fps=_FPS)
        target_shape = AudioLatentShape.from_video_pixel_shape(pixel_shape)
        audio_tools = AudioLatentTools(patchifier=server.patchifier, target_shape=target_shape)
        state = audio_tools.create_initial_state(device=device, dtype=dtype)

        if group[0]["ref_latent"] is not None:
            ref_batch = torch.cat(
                [item["ref_latent"].to(device=device, dtype=dtype) for item in group],
                dim=0,
            )
            cond = AudioConditionByReferenceLatent(latent=ref_batch, strength=1.0)
            state = cond.apply_to(state, audio_tools)

        # Per-row deterministic Gaussian noise independent of batch composition.
        noise = torch.stack(
            [
                torch.randn(
                    state.latent.shape[1:],
                    device=device,
                    dtype=state.latent.dtype,
                    generator=torch.Generator(device=device).manual_seed(item["seed"]),
                )
                for item in group
            ]
        )
        scaled_mask = state.denoise_mask
        state = replace(
            state,
            latent=(noise * scaled_mask + state.latent * (1.0 - scaled_mask)).to(state.latent.dtype),
        )

        a_ctx = _pad_audio_encodings([item["a_ctx"] for item in group], device, dtype)
        a_ctx_neg = neg_ctx.expand(b, -1, -1).to(device=device, dtype=dtype) if neg_ctx is not None else None

        resc = inference_server.auto_rescale_for_cfg(self.cfg_scale)
        guider = MultiModalGuider(
            params=MultiModalGuiderParams(
                cfg_scale=self.cfg_scale,
                stg_scale=self.stg_scale,
                stg_blocks=[29],
                rescale_scale=resc,
                modality_scale=1.0,
            ),
            negative_context=a_ctx_neg,
        )
        denoiser = GuidedDenoiser(
            v_context=None,
            a_context=a_ctx,
            video_guider=None,
            audio_guider=guider,
        )
        sigmas = LTX2Scheduler().execute(steps=self.num_steps, latent=state.latent).to(device)
        x0 = X0Model(server._velocity_model)
        _, audio_state = euler_denoising_loop(
            sigmas=sigmas,
            video_state=None,
            audio_state=state,
            stepper=EulerDiffusionStep(),
            transformer=x0,
            denoiser=denoiser,
        )

        audio_state = audio_tools.clear_conditioning(audio_state)
        audio_state = audio_tools.unpatchify(audio_state)
        latent = audio_state.latent
        if latent.shape[2] > 513:
            patched = latent.clone()
            for f in (512, 513):
                t_interp = (f - 511) / 3.0
                patched[:, :, f, :] = (1.0 - t_interp) * latent[:, :, 511, :] + t_interp * latent[
                    :, :, 514, :
                ]
            latent = patched

        decoded = server._audio_decoder(latent)
        wav_batch = decoded.waveform.float().cpu()
        out_sr = int(decoded.sampling_rate)
        if wav_batch.ndim == 2:
            wav_batch = wav_batch.unsqueeze(0)

        results = []
        for i, item in enumerate(group):
            target_len = min(round(item["duration"] * out_sr), wav_batch.shape[-1])
            results.append((wav_batch[i, :, :target_len], out_sr))
        return results

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        reference_audio: list[bytes | None],
        seed: list[int],
    ) -> list[bytes]:
        import inference_server
        from text_chunker import chunk_prompt_for_duration

        if not (len(text) == len(language) == len(voice_id) == len(reference_audio) == len(seed)):
            raise ValueError("Mismatched batch lengths")
        if not text:
            return []
        for lang in language:
            norm = lang.split("-")[0].lower()
            if norm not in _SUPPORTED_LANGUAGES:
                raise ValueError(f"DramaBox only supports languages {_SUPPORTED_LANGUAGES}, got {lang!r}")
        if self._server is None:
            self._load()
        assert self._server is not None

        n = len(text)
        prompts = [
            f'{voice}, "{item_text}"' if voice else DEFAULT_PROMPT.format(item_text)
            for item_text, voice in zip(text, voice_id, strict=True)
        ]

        # Split any long-form prompts into chunks so every chunk runs in batched denoising.
        chunks: list[dict] = []
        for row_idx, prompt in enumerate(prompts):
            est_dur = inference_server.estimate_duration(prompt, self.duration_multiplier)
            if est_dur > _MAX_CHUNK_DURATION:
                split_chunks = chunk_prompt_for_duration(
                    prompt,
                    max_duration_s=_MAX_CHUNK_DURATION,
                    target_duration_s=_TARGET_CHUNK_DURATION,
                    duration_multiplier=self.duration_multiplier,
                )
                for chunk_idx, ch in enumerate(split_chunks):
                    dur = max(3.0, round(float(ch.est_duration_s), 1))
                    n_frames = ((round(dur * _FPS) + 4) // 8) * 8 + 1
                    chunks.append(
                        {
                            "row_idx": row_idx,
                            "chunk_idx": chunk_idx,
                            "prompt": ch.text,
                            "duration": dur,
                            "n_frames": n_frames,
                            "has_ref": reference_audio[row_idx] is not None,
                            "ref_bytes": reference_audio[row_idx],
                            "seed": seed[row_idx],
                        }
                    )
            else:
                n_frames = ((round(est_dur * _FPS) + 4) // 8) * 8 + 1
                chunks.append(
                    {
                        "row_idx": row_idx,
                        "chunk_idx": 0,
                        "prompt": prompt,
                        "duration": est_dur,
                        "n_frames": n_frames,
                        "has_ref": reference_audio[row_idx] is not None,
                        "ref_bytes": reference_audio[row_idx],
                        "seed": seed[row_idx],
                    }
                )

        with gpu_inference_guard(self._device):
            # 1. Single batched Gemma prompt encode across all unique chunks + negative prompt.
            all_prompts = [ch["prompt"] for ch in chunks]
            if self.cfg_scale > 1.0:
                encoded_all = self._server._prompt_encoder([*all_prompts, inference_server.DEFAULT_NEG])
                neg_ctx = encoded_all[-1].audio_encoding
                encoded_chunks = encoded_all[:-1]
            else:
                encoded_chunks = self._server._prompt_encoder(all_prompts)
                neg_ctx = None

            for ch, enc in zip(chunks, encoded_chunks, strict=True):
                ch["a_ctx"] = enc.audio_encoding
                ch["ref_latent"] = self._ref_latent(ch["ref_bytes"])

            # 2. Bucket by (has_ref, n_frames, ctx_len) so every batched DiT group shares the
            #    exact same latent shape, sigma schedule, and unpadded Gemma context length.
            groups: dict[tuple[bool, int, int], list[dict]] = {}
            for ch in chunks:
                key = (ch["has_ref"], ch["n_frames"], int(ch["a_ctx"].shape[1]))
                groups.setdefault(key, []).append(ch)

            chunk_waves: dict[tuple[int, int], tuple[object, int]] = {}
            for group in groups.values():
                decoded_group = self._denoise_and_decode_group(group, neg_ctx)
                for ch, (wav, sr) in zip(group, decoded_group, strict=True):
                    chunk_waves[(ch["row_idx"], ch["chunk_idx"])] = (wav, sr)

            # 3. Reassemble per-row waveforms (equal-power crossfade for multi-chunk rows).
            outputs: list[bytes] = []
            for row_idx in range(n):
                row_keys = sorted(k for k in chunk_waves if k[0] == row_idx)
                wav, sr = chunk_waves[row_keys[0]]
                for key in row_keys[1:]:
                    nxt_wav, nxt_sr = chunk_waves[key]
                    if nxt_sr != sr:
                        raise RuntimeError(f"Sample-rate mismatch between chunks: {sr} vs {nxt_sr}")
                    wav = inference_server._equal_power_crossfade(wav, nxt_wav, sr, fade_ms=_CROSSFADE_MS)
                mono = wav.mean(dim=0).numpy() if wav.ndim == 2 else wav.numpy()
                outputs.append(encode_wav_bytes(mono, sr))
        return outputs
