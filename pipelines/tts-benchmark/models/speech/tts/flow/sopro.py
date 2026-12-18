"""Sopro V2 Turbo: a 120M semantic language model with a flow-matching mel head and a Vocos
vocoder, 24 kHz, English, Portuguese, French and German (no Polish), Apache 2.0.

Clones the voice of a reference recording (no transcript used). Loads all safetensors and
SentencePiece assets strictly from ``model_dir`` (zero HF downloads, CPU-side dtype cast
before GPU transfer), caches CPU-offloaded reference states in ``RefCache`` without touching
``/tmp``, and runs true batched AR semantic decoding, batched DiT flow-matching, and batched
Vocos decoding with per-row ``torch.Generator`` seeds and safe float32 sampling.
"""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ....common.runtime import (
    RefCache,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..provider_batches import by_shape
from .sopro_semantic import _generate_semantic_batch

DECODE_CONTEXT_FRAMES = 32
FINAL_FADE_SECONDS = 0.08
SUPPORTED_LANGUAGES = frozenset({"en", "pt", "fr", "de"})
SoproPrecision = Literal["bf16", "fp16", "fp32"]


class Sopro:
    """Stateful batched Sopro V2 Turbo voice-cloning op (offline, zero ``/tmp``, lean VRAM)."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: SoproPrecision = "bf16",
        temperature: float = 0.8,
        top_p: float = 0.9,
        top_k: int = 25,
        steps: int = 2,
        max_seconds: float = 30.0,
        min_seconds: float = 0.4,
        max_ref_cache: int = 64,
    ) -> None:
        if precision not in ("bf16", "fp16", "fp32"):
            raise ValueError(f"Unsupported Sopro precision {precision!r}")
        if float(temperature) < 0.0:
            raise ValueError(f"Sopro temperature must be non-negative, got {temperature!r}")
        if not (0.0 < float(top_p) <= 1.0):
            raise ValueError(f"Sopro top_p must be in (0, 1], got {top_p!r}")
        if int(top_k) < 0:
            raise ValueError(f"Sopro top_k must be non-negative, got {top_k!r}")
        if int(steps) <= 0:
            raise ValueError(f"Sopro steps must be positive, got {steps!r}")
        if float(max_seconds) <= 0.0:
            raise ValueError(f"Sopro max_seconds must be positive, got {max_seconds!r}")
        if float(min_seconds) < 0.0 or float(min_seconds) > float(max_seconds):
            raise ValueError(f"Sopro min_seconds must be in [0, max_seconds], got {min_seconds!r}")
        if int(max_ref_cache) <= 0:
            raise ValueError(f"Sopro max_ref_cache must be positive, got {max_ref_cache!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: SoproPrecision = precision
        self.temperature = float(temperature)
        self.top_p = float(top_p)
        self.top_k = int(top_k)
        self.steps = int(steps)
        self.max_seconds = float(max_seconds)
        self.min_seconds = float(min_seconds)
        self._model = None
        self._device = None
        self._dtype = None
        self._refs: RefCache = RefCache(max_entries=int(max_ref_cache))

    def _load(self):
        if self._model is not None:
            return self._model
        import torch
        from safetensors.torch import load_file
        from sopro.encoders.semantic import SemanticEncoder
        from sopro.encoders.speaker import SpeakerEncoder
        from sopro.hub import (
            CONFIG_FILE,
            MODEL_FILE,
            SEMANTIC_ENCODER_FILE,
            SPEAKER_ENCODER_FILE,
            TOKENIZER_FILE,
            VOCODER_FILE,
            load_config,
        )
        from sopro.model import SoproTTS
        from sopro.nn.model import SoproModel
        from sopro.text import TextTokenizer
        from sopro.vocoder import Vocoder

        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"Sopro model_dir not found at {self.model_dir}")
        weights_path = self.checkpoint if self.checkpoint is not None else self.model_dir / MODEL_FILE
        for path in (
            self.model_dir / CONFIG_FILE,
            weights_path,
            self.model_dir / SEMANTIC_ENCODER_FILE,
            self.model_dir / SPEAKER_ENCODER_FILE,
            self.model_dir / VOCODER_FILE,
            self.model_dir / TOKENIZER_FILE,
        ):
            if not path.is_file():
                raise FileNotFoundError(f"Sopro artifact not found at {path}")

        device, dtype = resolve_device_dtype(self.precision)
        config = load_config(self.model_dir)

        # Load and cast on CPU before moving to GPU to avoid fp32+bf16 VRAM spikes.
        sopro_model = SoproModel(config.model)
        sopro_model.load_state_dict(load_file(str(weights_path), device="cpu"))
        sopro_model = sopro_model.to(dtype=dtype).to(device=device).eval()

        semantic_encoder = SemanticEncoder(config.semantic_encoder)
        semantic_encoder.load_state_dict(load_file(str(self.model_dir / SEMANTIC_ENCODER_FILE), device="cpu"))
        speaker_encoder = SpeakerEncoder(config.speaker_encoder)
        speaker_encoder.load_state_dict(load_file(str(self.model_dir / SPEAKER_ENCODER_FILE), device="cpu"))
        vocoder = Vocoder(config.vocoder)
        vocoder.load_state_dict(load_file(str(self.model_dir / VOCODER_FILE), device="cpu"))
        for mod in (semantic_encoder, speaker_encoder, vocoder):
            mod.to(device=device, dtype=torch.float32).eval()
            for param in mod.parameters():
                param.requires_grad_(False)
        for param in sopro_model.parameters():
            param.requires_grad_(False)

        tokenizer = TextTokenizer(str(self.model_dir / TOKENIZER_FILE))
        self._device = device
        self._dtype = dtype
        self._model = SoproTTS(
            config,
            sopro_model,
            semantic_encoder,
            speaker_encoder,
            vocoder,
            tokenizer,
            device,
        )
        return self._model

    def _references(self, clips):
        import torch
        import torchaudio
        from sopro import audio as audio_ops
        from sopro.model import Reference

        model = self._model
        rate = model.sample_rate

        def prepare(raw):
            samples, sr = decode_wav_bytes(raw)
            wav = audio_ops.to_mono_resampled(torch.from_numpy(samples), sr, rate)
            wav = audio_ops.crop_on_pause(wav.to(self._device), float(model.generation.ref_seconds), rate)
            return audio_ops.normalize_reference(wav.unsqueeze(0), rate)

        def forward(group):
            wav = torch.cat([item[0] for item in group])
            speaker_input = torchaudio.functional.resample(
                wav, rate, int(model.config.speaker_encoder.sample_rate)
            )
            spk = model.speaker_encoder(speaker_input)
            condition = model.model.build_condition(
                *(spk[k].to(dtype=model.model.dtype) for k in ("id_emb", "style_emb", "style_ctrl"))
            )
            tokens = model.semantic_encoder.encode(wav)
            mel = (model.vocoder.mel(wav) - model.mel_mean) / model.mel_std
            return [
                Reference(c, t, m, float(item[1]))
                for c, t, m, item in zip(
                    condition.cpu().split(1),
                    tokens.cpu().split(1),
                    mel.cpu().split(1),
                    group,
                    strict=True,
                )
            ]

        def misses(raw):
            return by_shape([prepare(clip) for clip in raw], lambda item: item[0].shape, forward)

        return [ref.to(self._device) for ref in self._refs.get_many(clips, misses)]

    def _synthesize_round_batch(
        self,
        segments: list[str],
        langs: list[str],
        refs: list,
        carries: list,
        seeds: list[int],
    ) -> tuple[list, list]:
        import torch
        from sopro.nn.acoustic import _row_has_signal, build_time_grid
        from sopro.nn.layers import rotary_cos_sin

        model = self._model
        assert model is not None and self._device is not None and self._dtype is not None
        device = self._device
        dtype = self._dtype
        gen_cfg = model.generation
        max_steps = model._steps(self.max_seconds)
        min_steps = model._steps(self.min_seconds)

        net = model.model
        styles, texts, prompts = [], [], []
        for seg, lang, ref, carry in zip(segments, langs, refs, carries, strict=True):
            texts.append(model.tokenizer.encode_tensor(seg, lang, device)[:, : int(net.cfg.max_text_len)])
            styles.append(ref.semantic_tokens[:, : int(gen_cfg.style_tokens)])
            prompts.append(
                carry if carry is not None else ref.semantic_tokens[:, : int(gen_cfg.prompt_tokens)]
            )

        def embed_styles(group):
            return net.style_prefix(net.embed_semantic(torch.cat(group))).split(1)

        # The upstream build_prefix hardcodes a singleton BOS. Project each set
        # of tokens once, splitting only after the embedding table lookup.
        style_vectors = by_shape(styles, lambda ids: ids.shape, embed_styles)
        text_vectors = net.text_tok_emb(torch.cat(texts, dim=1)).split([t.shape[1] for t in texts], dim=1)
        bos_ids = torch.full((1, 1), int(net.cfg.semantic_bos_id), device=device, dtype=torch.long)
        semantic = torch.cat([bos_ids, *prompts], dim=1)
        bos, *history = net.embed_semantic(semantic).split([1, *[t.shape[1] for t in prompts]], dim=1)
        prefixes = [
            torch.cat([style.to(bos.dtype), text.to(bos.dtype), prompt, bos], dim=1)
            for style, text, prompt in zip(style_vectors, text_vectors, history, strict=True)
        ]

        generators = [torch.Generator(device=device).manual_seed(int(s) & 0xFFFFFFFF) for s in seeds]
        gen_tokens = _generate_semantic_batch(
            net,
            device,
            dtype,
            self.temperature,
            self.top_p,
            self.top_k,
            prefixes,
            generators,
            max_steps,
            min_steps,
        )

        non_empty = [i for i, tok in enumerate(gen_tokens) if int(tok.shape[-1]) > 0]
        wavs: list = [torch.zeros(0, device=device) for _ in range(len(segments))]
        if not non_empty:
            return wavs, gen_tokens

        # Sort active rows by total mel length for minimal padding in batched DiT + Vocoder.
        head = model.model.acoustic_head
        hop_ratio = model.hop_ratio
        n_mels = int(refs[non_empty[0]].mel.shape[1])
        t_max_list = [
            int(refs[i].mel.shape[-1]) + int(gen_tokens[i].shape[-1]) * hop_ratio for i in non_empty
        ]
        order = sorted(range(len(non_empty)), key=lambda idx: t_max_list[idx])
        ordered_rows = [non_empty[idx] for idx in order]
        ordered_tmax = [t_max_list[idx] for idx in order]
        bsz = len(ordered_rows)
        max_t = max(ordered_tmax)

        # Compute per-row semantic conditioning `mu` (lightweight 1D convs) and pad into [B, C, max_t].
        mu_pad = torch.zeros((bsz, head.mu_dim, max_t), device=device, dtype=dtype)
        cond_mel = torch.zeros((bsz, n_mels, max_t), device=device, dtype=dtype)
        cond_mask = torch.zeros((bsz, 1, max_t), device=device, dtype=dtype)
        x_init = torch.zeros((bsz, n_mels, max_t), device=device, dtype=dtype)
        cond_vecs = []

        def condition(group):
            tokens = torch.cat([item[0] for item in group])
            latents = head.semantic_latents(tokens, dtype)
            mu = head.mu_proj(head.semantic_upsampler(head.semantic_prelook(latents), group[0][1]))
            return (mu * _row_has_signal(latents)[:, None, None].to(dtype=mu.dtype)).unbind()

        conditioning = by_shape(
            [
                (torch.cat([refs[i].semantic_tokens, gen_tokens[i]], dim=1), target)
                for i, target in zip(ordered_rows, ordered_tmax, strict=True)
            ],
            lambda item: (item[0].shape[1], item[1]),
            condition,
        )
        for pos, (row_i, t_len) in enumerate(zip(ordered_rows, ordered_tmax, strict=True)):
            ref = refs[row_i]
            mu_pad[pos, :, :t_len] = conditioning[pos]
            p_mel = int(ref.mel.shape[-1])
            cond_mel[pos, :, :p_mel] = ref.mel[0].to(dtype=dtype)
            cond_mask[pos, :, :p_mel] = 1.0
            cond_vecs.append(ref.cond_vec.to(dtype=dtype))
            # Independent deterministic per-row RNG for DiT noise (decoupled from AR step count).
            dit_gen = torch.Generator(device=device).manual_seed((int(seeds[row_i]) + 1) & 0xFFFFFFFF)
            noise_i = torch.randn((n_mels, t_len), generator=dit_gen, device=device, dtype=torch.float32)
            x_init[pos, :, :t_len] = noise_i.to(dtype=dtype)

        cond_vec = torch.cat(cond_vecs, dim=0)
        t_lens_tensor = torch.tensor(ordered_tmax, device=device, dtype=torch.long)
        pos_arange = torch.arange(max_t, device=device)
        valid_q = pos_arange.unsqueeze(0) < t_lens_tensor.unsqueeze(1)
        attn_mask = (valid_q.unsqueeze(2) & valid_q.unsqueeze(1)) | torch.eye(
            max_t, device=device, dtype=torch.bool
        ).unsqueeze(0)

        sigma_min = float(head.cfg.acoustic_sigma_min)
        grid = build_time_grid(self.steps, float(head.cfg.acoustic_sway_sampling_coef), device)
        cos, sin = rotary_cos_sin(pos_arange, head.dim_head, dtype)
        spk = head._speaker_embedding(cond_vec, dtype)

        x = x_init
        for step_i in range(self.steps):
            t0, t1 = grid[step_i], grid[step_i + 1]
            emb = head._time_embedding(t0.expand(bsz), dtype)
            h = head.input_embed(x, cond_mel, cond_mask, mu_pad, spk)
            for block in head.blocks:
                h = block(h, emb, attn_mask, cos, sin)
            v = head.out_proj(head.out_norm(h, emb)).transpose(1, 2).contiguous()
            x = x + ((t1 - t0) * v)
            x_prompt = (1.0 - (1.0 - sigma_min) * t1) * x_init + t1 * cond_mel
            x = (cond_mask * x_prompt) + ((1.0 - cond_mask) * x)
        mel_batch = (cond_mask * cond_mel) + ((1.0 - cond_mask) * x)

        # Bucket equal frame lengths before Vocos decode so right-padding never bleeds.
        ctx_list = [min(DECODE_CONTEXT_FRAMES, int(refs[row_i].mel.shape[-1])) for row_i in ordered_rows]
        hop = int(model.vocoder.hop_length)
        tok_samples = int(model.semantic_encoder.token_samples)
        voc_buckets: dict[int, list[tuple[int, int, int, int]]] = {}
        for pos, (row_i, t_len, ctx_i) in enumerate(zip(ordered_rows, ordered_tmax, ctx_list, strict=True)):
            p_mel = int(refs[row_i].mel.shape[-1])
            d_len = t_len - (p_mel - ctx_i)
            voc_buckets.setdefault(d_len, []).append((pos, row_i, t_len, ctx_i))

        for d_len in sorted(voc_buckets, reverse=True):
            items = voc_buckets[d_len]
            mels = torch.stack(
                [
                    mel_batch[pos, :, int(refs[row_i].mel.shape[-1]) - ctx_i : t_len].float()
                    * model.mel_std[0]
                    + model.mel_mean[0]
                    for pos, row_i, t_len, ctx_i in items
                ],
                dim=0,
            )
            decoded = model.vocoder.decode(mels)
            for b_idx, (_, row_i, _, ctx_i) in enumerate(items):
                target_len = int(gen_tokens[row_i].shape[-1]) * tok_samples
                wavs[row_i] = decoded[b_idx, ctx_i * hop : ctx_i * hop + target_len]
        return wavs, gen_tokens

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        seed: list[int],
    ) -> list[bytes]:
        if not text:
            return []
        if not (len(text) == len(language) == len(reference_audio) == len(seed)):
            raise ValueError("All batched inputs to Sopro must have the same length")
        for lang in language:
            if lang.lower() not in SUPPORTED_LANGUAGES:
                raise ValueError(
                    f"Sopro does not support language {lang!r}; expected one of {sorted(SUPPORTED_LANGUAGES)}"
                )

        from sopro import audio as audio_ops
        from sopro.text import split_text

        model = self._load()
        assert self._device is not None
        sample_rate = int(model.sample_rate)
        gen_cfg = model.generation
        max_seg_chars = int(gen_cfg.max_segment_chars)
        prompt_tok_keep = int(gen_cfg.prompt_tokens)

        row_segments = [split_text(item_text, max_seg_chars) for item_text in text]
        max_rounds = max((len(segs) for segs in row_segments), default=0)
        row_parts: list[list] = [[] for _ in range(len(text))]
        carries: list = [None] * len(text)

        with gpu_inference_guard(self._device):
            refs = self._references(reference_audio)
            for round_idx in range(max_rounds):
                active = [i for i, segs in enumerate(row_segments) if round_idx < len(segs)]
                if not active:
                    continue
                round_wavs, round_tokens = self._synthesize_round_batch(
                    [row_segments[i][round_idx] for i in active],
                    [language[i].lower() for i in active],
                    [refs[i] for i in active],
                    [carries[i] for i in active],
                    [int(seed[i]) + round_idx for i in active],
                )
                for row_i, wav, tok in zip(active, round_wavs, round_tokens, strict=True):
                    if int(tok.shape[-1]) > 0 and prompt_tok_keep > 0:
                        carries[row_i] = tok[:, -prompt_tok_keep:]
                    if int(wav.shape[-1]) > 0:
                        row_parts[row_i].append(wav)

            outputs: list[bytes] = []
            for row_i, parts in enumerate(row_parts):
                if not parts:
                    raise RuntimeError(f"Sopro returned no audio for row {row_i}")
                else:
                    gain = audio_ops.output_gain(refs[row_i].level_db)
                    trimmed = []
                    for p_idx, part in enumerate(parts):
                        scaled = part * gain
                        scaled = (
                            audio_ops.trim_lead(scaled, sample_rate)
                            if p_idx == 0
                            else audio_ops.trim_lead(
                                scaled,
                                sample_rate,
                                audio_ops.SEGMENT_LEAD_SECONDS,
                                audio_ops.SEGMENT_SKIP_SECONDS,
                            )
                        )
                        trimmed.append(audio_ops.trim_trail(scaled, sample_rate))
                    joined = audio_ops.soft_limit(audio_ops.join_segments(trimmed, sample_rate))
                    out = audio_ops.fade_edges(
                        joined,
                        sample_rate,
                        fade_in=False,
                        fade_out=True,
                        fade_seconds=FINAL_FADE_SECONDS,
                    )
                outputs.append(encode_wav_bytes(out.detach().float().cpu().numpy(), sample_rate))
        return outputs
