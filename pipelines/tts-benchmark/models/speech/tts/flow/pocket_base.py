"""Pocket TTS: Kyutai's published 100M English model, CC BY 4.0.

Clones the voice of a reference recording without a transcript. Loads weights strictly from
`model_dir` (and optional `checkpoint`) after validating/rewriting `config.yaml` paths to
local files inside `model_dir` (zero `hf://` fallback), casts weights on CPU before moving to
CUDA to avoid VRAM spikes, caches CPU-offloaded voice conditioning in a bounded `RefCache`,
and runs true batched right-aligned FlowLM generation with per-row `torch.Generator` noise
and batched Mimi decoding. Polish: no.
"""

from __future__ import annotations

import inspect
import tempfile
from collections import defaultdict
from functools import partial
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
from ..provider_batches import by_shape

PocketPrecision = Literal["bf16", "fp16", "fp32"]
_SUPPORTED_PRECISIONS = ("bf16", "fp16", "fp32")
_STOP_CHECK_INTERVAL = 8


def _rewrite_config_paths_local(obj: object, model_dir: Path, config_dir: Path) -> object:
    """Resolve/rewrite any weight or tokenizer paths in `config.yaml` strictly inside `model_dir`."""
    if isinstance(obj, dict):
        return {k: _rewrite_config_paths_local(v, model_dir, config_dir) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_rewrite_config_paths_local(v, model_dir, config_dir) for v in obj]
    if isinstance(obj, str):
        if obj.startswith(("hf://", "http://", "https://")):
            stripped = obj.split("@", 1)[0]
            rel_name = Path(stripped).name
            candidates = [model_dir / rel_name, config_dir / rel_name]
            matches = [p for p in candidates if p.is_file()]
            if not matches:
                matches = [p for p in model_dir.rglob(rel_name) if p.is_file()]
            if not matches:
                raise FileNotFoundError(
                    f"Pocket TTS config references remote URI {obj!r}, "
                    f"but local file {rel_name!r} was not found under {model_dir}"
                )
            return str(matches[0].resolve())
        if any(obj.endswith(ext) for ext in (".safetensors", ".pt", ".pth", ".bin", ".model", ".json")):
            candidate = Path(obj)
            if not candidate.is_absolute():
                for base in (config_dir, model_dir):
                    resolved = (base / candidate).resolve()
                    if resolved.is_file():
                        return str(resolved)
                raise FileNotFoundError(
                    f"Pocket TTS config references local file {obj!r}, not found under {model_dir}"
                )
            if not candidate.is_file():
                raise FileNotFoundError(f"Pocket TTS config references missing file: {candidate}")
    return obj


def _sample_per_row_noise(
    ldim: int,
    std: float,
    noise_clamp: float | None,
    generators: list,
    device,
):
    """Sample `[B, ldim]` float32 noise using isolated per-row `torch.Generator`s."""
    import torch

    rows = []
    for gen in generators:
        row = torch.empty((1, ldim), dtype=torch.float32, device=device)
        if noise_clamp is None:
            row.normal_(mean=0.0, std=std, generator=gen)
        else:
            torch.nn.init.trunc_normal_(row, mean=0.0, std=std, a=-noise_clamp, b=noise_clamp, generator=gen)
        rows.append(row)
    return torch.cat(rows, dim=0)


def _decode_flow_batch(flow_lm, cond, noise, num_steps: int):
    """Run Pocket TTS flow decoding on `[B, ldim]`."""
    from pocket_tts.models.flow_lm import (
        drifting_decode,
        lsd_decode,
        ot_decode,
        pointwise_decode,
    )

    flow_dtype = next(flow_lm.flow_net.parameters()).dtype
    conditioned = partial(flow_lm.flow_net, cond.to(flow_dtype))
    x0 = noise.to(flow_dtype)
    flow_type = getattr(flow_lm, "flow_type", "lsd")
    if flow_type == "lsd":
        out = lsd_decode(conditioned, x0, num_steps)
    elif flow_type == "flow_matching":
        out = ot_decode(conditioned, x0, num_steps)
    elif flow_type == "drifting":
        out = drifting_decode(conditioned, x0, num_steps)
    elif flow_type == "pointwise":
        out = pointwise_decode(conditioned, x0, num_steps)
    else:
        raise ValueError(f"Unsupported Pocket TTS flow_type {flow_type!r}")
    return out.float()


class PocketBase:
    """Stateful batched Kyutai Pocket TTS op with CPU-offloaded voice conditioning cache."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: PocketPrecision = "bf16",
        temperature: float = 0.3,
        reference_seconds: float = 10.0,
        max_prompt_cache: int = 64,
    ) -> None:
        if precision not in _SUPPORTED_PRECISIONS:
            raise ValueError(
                f"PocketBase does not support precision {precision!r}; "
                f"expected one of {_SUPPORTED_PRECISIONS}"
            )
        if temperature <= 0:
            raise ValueError(f"temperature must be positive, got {temperature!r}")
        if reference_seconds <= 0:
            raise ValueError(f"reference_seconds must be positive, got {reference_seconds!r}")
        if max_prompt_cache < 1:
            raise ValueError(f"max_prompt_cache must be >= 1, got {max_prompt_cache!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: PocketPrecision = precision
        self.temperature = float(temperature)
        self.reference_seconds = float(reference_seconds)
        self.max_prompt_cache = int(max_prompt_cache)
        self._model = None
        self._device = None
        self._dtype = None
        self._prompts: RefCache[object] = RefCache(max_entries=self.max_prompt_cache)

    def _resolve_config_path(self) -> Path:
        config_path = self.model_dir / "config.yaml"
        if config_path.is_file():
            return config_path
        yamls = sorted(self.model_dir.glob("*.yaml")) + sorted(self.model_dir.glob("*.yml"))
        if yamls:
            return yamls[0]
        import pocket_tts

        pkg_cfg_dir = Path(pocket_tts.__file__).resolve().parent / "config"
        if pkg_cfg_dir.is_dir():
            pkg_yamls = sorted(pkg_cfg_dir.glob("*.yaml"))
            if pkg_yamls:
                return pkg_yamls[0]
        raise FileNotFoundError(f"Pocket TTS config YAML not found in {self.model_dir}")

    def _load(self):
        if self._model is not None:
            return self._model
        import torch
        import yaml
        from pocket_tts import TTSModel

        device, dtype = resolve_device_dtype(self.precision)
        config_path = self._resolve_config_path()
        raw_cfg = yaml.safe_load(config_path.read_text(encoding="utf-8"))
        local_cfg = _rewrite_config_paths_local(raw_cfg, self.model_dir, config_path.parent)

        sig = inspect.signature(TTSModel.load_model)
        with tempfile.TemporaryDirectory() as tmpdir:
            local_yaml = Path(tmpdir) / "config.yaml"
            local_yaml.write_text(yaml.safe_dump(local_cfg), encoding="utf-8")
            if "config" in sig.parameters:
                model = TTSModel.load_model(config=str(local_yaml), temp=self.temperature)
            else:
                model = TTSModel.load_model(str(local_yaml), temp=self.temperature)

        if self.checkpoint is not None:
            if not self.checkpoint.is_file():
                raise FileNotFoundError(f"Pocket TTS checkpoint not found: {self.checkpoint}")
            if self.checkpoint.suffix == ".safetensors":
                from safetensors.torch import load_file

                state = load_file(str(self.checkpoint))
            else:
                state = torch.load(str(self.checkpoint), map_location="cpu", weights_only=True)
            model.load_state_dict(state)

        # Cast FlowLM weights on CPU before moving to CUDA to avoid an fp32+bf16 VRAM spike;
        # keep Mimi codec in float32 for clean waveform reconstruction.
        model.flow_lm.to(dtype=dtype).to(device=device)
        model.mimi.to(dtype=torch.float32).to(device=device)
        model.eval()
        self._device = device
        self._dtype = dtype
        self._model = model
        return model

    def _encode_references(self, model, references: list[bytes]):
        import torch
        from pocket_tts.data.audio_utils import end_on_pause

        rate = int(model.sample_rate)

        def waveform(raw):
            audio, _ = decode_wav_bytes(raw, rate=rate)
            wav = torch.from_numpy(audio[: int(self.reference_seconds * rate)]).float()[None]
            return end_on_pause(wav, rate)

        def encode(group):
            encoded = model.mimi.encode_to_latent(torch.stack(group).to(self._device))
            proj_w = model.flow_lm.speaker_proj_weight
            prompt = torch.nn.functional.linear(encoded.to(dtype=proj_w.dtype), proj_w)
            if getattr(model.flow_lm, "insert_bos_before_voice", False):
                bos = model.flow_lm.bos_before_voice.to(prompt.device, prompt.dtype)
                prompt = torch.cat([bos.expand(len(group), -1, -1), prompt], dim=1)
            return prompt.detach().to(dtype=self._dtype, device="cpu").unbind()

        def misses(clips):
            return by_shape([waveform(data) for data in clips], lambda wav: wav.shape, encode)

        return self._prompts.get_many(references, misses)

    def _run_batch_group(self, model, group: list[tuple[object, object, int, int, int]]):
        """Run one right-aligned batched FlowLM + Mimi decode pass over `group`."""
        import torch
        from pocket_tts.modules.stateful_module import increment_steps, init_states

        device = self._device
        dtype = self._dtype
        flow_lm = model.flow_lm
        batch_size = len(group)

        prefixes = []
        prefix_lens = []
        max_gen_lens = []
        frames_after_eos_list = []
        seeds = []
        token_rows = [entry[1].squeeze(0) for entry in group]
        tokens = torch.nn.utils.rnn.pad_sequence(token_rows, batch_first=True)
        text_embeds = flow_lm.conditioner(tokens.to(device)).to(dtype=dtype)
        for i, (
            audio_cond_cpu,
            text_tokens,
            chunk_seed,
            max_gen_len,
            frames_after_eos,
        ) in enumerate(group):
            text_emb = text_embeds[i, : text_tokens.shape[1]]
            audio_emb = audio_cond_cpu.to(device=device, dtype=dtype)
            combined = torch.cat([audio_emb, text_emb], dim=0)
            prefixes.append(combined)
            prefix_lens.append(int(combined.shape[0]))
            max_gen_lens.append(max_gen_len)
            frames_after_eos_list.append(frames_after_eos)
            seeds.append(chunk_seed)

        max_prefix = max(prefix_lens)
        max_gen = max(max_gen_lens)
        dim = prefixes[0].shape[1]
        padded_prefix = torch.zeros((batch_size, max_prefix, dim), dtype=dtype, device=device)
        pad_lens = torch.zeros(batch_size, dtype=torch.long, device=device)
        for i, pref in enumerate(prefixes):
            pad = max_prefix - pref.shape[0]
            pad_lens[i] = pad
            padded_prefix[i, pad:, :] = pref

        model_state = init_states(flow_lm, batch_size=batch_size, sequence_length=max_prefix + max_gen + 1)
        for module_state in model_state.values():
            if "pad" in module_state:
                module_state["pad"] = pad_lens.clone()

        # Batched prefix prefill.
        with autocast_ctx(device, dtype):
            flow_lm.transformer(padded_prefix, model_state)
        increment_steps(flow_lm, model_state, increment=max_prefix)

        # Batched autoregressive latent generation with isolated per-row generators.
        ldim = int(flow_lm.ldim)
        backbone_input = torch.full((batch_size, 1, ldim), float("nan"), dtype=dtype, device=device)
        bos_emb = flow_lm.bos_emb.to(device=device, dtype=dtype)
        min_frames_before_eos = int(getattr(model, "_MIN_FRAMES_BEFORE_EOS", 6))
        sampler_steps = int(getattr(model, "sampler_decode_steps", getattr(model, "lsd_decode_steps", 1)))
        noise_clamp = getattr(model, "noise_clamp", None)
        eos_threshold = float(getattr(model, "eos_threshold", -4.0))
        std = self.temperature**0.5
        generators = [torch.Generator(device=device).manual_seed(int(s)) for s in seeds]

        eos_step = torch.full((batch_size,), -1, dtype=torch.long, device=device)
        max_gen_t = torch.tensor(max_gen_lens, dtype=torch.long, device=device)
        after_eos_t = torch.tensor(frames_after_eos_list, dtype=torch.long, device=device)
        stop_at = max_gen_t.clone()
        generated_steps: list[torch.Tensor] = []

        for step in range(max_gen):
            seq = torch.where(torch.isnan(backbone_input), bos_emb, backbone_input)
            with autocast_ctx(device, dtype):
                inp = flow_lm.input_linear(seq)
                h = flow_lm.transformer(inp, model_state)
                if flow_lm.out_norm is not None:
                    h = flow_lm.out_norm(h)
                if getattr(flow_lm, "z_proj", None) is not None:
                    h = flow_lm.z_proj(h)
                eos_logits = flow_lm.out_eos(h[:, -1]).float().squeeze(-1)
            increment_steps(flow_lm, model_state, increment=1)

            if step >= min_frames_before_eos:
                newly_eos = (eos_logits > eos_threshold) & (eos_step < 0)
                eos_step = torch.where(newly_eos, torch.full_like(eos_step, step), eos_step)
                stop_at = torch.where(newly_eos, torch.minimum(max_gen_t, step + after_eos_t), stop_at)

            if (step + 1) % _STOP_CHECK_INTERVAL == 0 and bool((step >= stop_at).all()):
                break

            noise = _sample_per_row_noise(ldim, std, noise_clamp, generators, device)
            next_latent = _decode_flow_batch(flow_lm, h[:, -1].float(), noise, sampler_steps)
            generated_steps.append(next_latent)
            backbone_input = next_latent.unsqueeze(1).to(dtype=dtype)

        if not generated_steps or bool(((eos_step < 0) | (eos_step >= max_gen_t)).any()):
            raise GenerationLimitError("Pocket TTS reached its generation limit")

        latents = torch.stack(generated_steps, dim=1)  # [B, L_max, ldim] in float32
        actual_lens = torch.clamp(stop_at, min=0, max=latents.shape[1]).tolist()

        # Batched Mimi waveform decode.
        frame_rate = float(model.config.mimi.frame_rate)
        sample_rate = int(model.sample_rate)
        samples_per_frame = round(sample_rate / frame_rate)
        ratio = max(1, round(float(model.mimi.encoder_frame_rate) / frame_rate))
        mimi_state = init_states(
            model.mimi,
            batch_size=batch_size,
            sequence_length=(latents.shape[1] + 8) * ratio,
        )
        mimi_in = latents * flow_lm.emb_std.float() + flow_lm.emb_mean.float()
        decoded_t = model.mimi.decode_from_latent(mimi_in, mimi_state)[:, 0, :].float()
        fade_len = min(sample_rate // 200, decoded_t.shape[1])
        if fade_len > 0:
            fade_in = torch.linspace(0.0, 1.0, fade_len, device=decoded_t.device, dtype=decoded_t.dtype)
            decoded_t[:, :fade_len] *= fade_in
        decoded = decoded_t.cpu().numpy()

        out = []
        for i, n_frames in enumerate(actual_lens):
            n_samples = min(decoded.shape[1], int(n_frames) * samples_per_frame)
            out.append(decoded[i, :n_samples])
        return out

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(reference_audio) == len(seed)):
            raise ValueError(
                "Mismatched batch lengths: "
                f"text={len(text)}, language={len(language)}, "
                f"reference_audio={len(reference_audio)}, seed={len(seed)}"
            )
        if not text:
            return []
        for lang in language:
            if lang != "en":
                raise ValueError(f"Pocket TTS base speaks English only, not {lang!r}")

        import numpy as np
        from pocket_tts.models.text_chunking import (
            prepare_text_prompt,
            split_into_best_sentences,
        )
        from pocket_tts.modules.stateful_module import init_states

        model = self._load()
        sample_rate = int(model.sample_rate)

        with gpu_inference_guard(self._device):
            chunk_specs: list[tuple[int, int, object, object, int, int, int]] = []
            prompts = self._encode_references(model, reference_audio)
            for row_idx, (item_text, audio_cond_cpu, item_seed) in enumerate(
                zip(text, prompts, seed, strict=True)
            ):
                sentences = split_into_best_sentences(model.flow_lm.conditioner.tokenizer, item_text)
                for chunk_idx, sentence in enumerate(sentences):
                    prepared_text, frames_after_eos = prepare_text_prompt(sentence)
                    tokens = model.flow_lm.conditioner.prepare(prepared_text).tokens
                    max_gen_len = int(model._estimate_max_gen_len(int(tokens.shape[1])))
                    chunk_specs.append(
                        (
                            row_idx,
                            chunk_idx,
                            audio_cond_cpu,
                            tokens,
                            int(item_seed) + chunk_idx,
                            max_gen_len,
                            int(frames_after_eos),
                        )
                    )

            if len({item[0] for item in chunk_specs}) != len(text):
                raise ValueError("Pocket TTS requires nonempty text in every row")
            probe_state = init_states(model.flow_lm, batch_size=1, sequence_length=1)
            supports_pad = any("pad" in s for s in probe_state.values())

            ordered = sorted(
                range(len(chunk_specs)),
                key=lambda k: int(chunk_specs[k][2].shape[0]) + int(chunk_specs[k][3].shape[1]),
            )

            chunk_audio: list[np.ndarray | None] = [None] * len(chunk_specs)
            if supports_pad:
                group = [
                    (
                        chunk_specs[k][2],
                        chunk_specs[k][3],
                        chunk_specs[k][4],
                        chunk_specs[k][5],
                        chunk_specs[k][6],
                    )
                    for k in ordered
                ]
                wavs = self._run_batch_group(model, group)
                for k, wav in zip(ordered, wavs, strict=True):
                    chunk_audio[k] = wav
            else:
                by_prefix_len: dict[int, list[int]] = defaultdict(list)
                for k in ordered:
                    plen = int(chunk_specs[k][2].shape[0]) + int(chunk_specs[k][3].shape[1])
                    by_prefix_len[plen].append(k)
                for idxs in by_prefix_len.values():
                    group = [
                        (
                            chunk_specs[k][2],
                            chunk_specs[k][3],
                            chunk_specs[k][4],
                            chunk_specs[k][5],
                            chunk_specs[k][6],
                        )
                        for k in idxs
                    ]
                    wavs = self._run_batch_group(model, group)
                    for k, wav in zip(idxs, wavs, strict=True):
                        chunk_audio[k] = wav

            per_row: list[list[tuple[int, np.ndarray]]] = [[] for _ in range(len(text))]
            for k, wav in enumerate(chunk_audio):
                if wav is None or not wav.size:
                    raise RuntimeError(f"Pocket TTS returned no audio for chunk {k}")
                row_idx, chunk_idx = chunk_specs[k][0], chunk_specs[k][1]
                per_row[row_idx].append((chunk_idx, wav))

            outputs: list[bytes] = []
            for row_pieces in per_row:
                row_pieces.sort(key=lambda pair: pair[0])
                if not row_pieces:
                    raise RuntimeError("Pocket TTS returned no audio")
                combined_wav = np.concatenate([w for _, w in row_pieces]).astype(np.float32)
                outputs.append(encode_wav_bytes(combined_wav, sample_rate))
            return outputs
