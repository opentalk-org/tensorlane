"""IndexTTS-2: bilibili's 1.5B autoregressive model with emotion control at 22.05 kHz,
Chinese and English (no Polish), bilibili Model License, clones the voice of a reference
recording (no transcript used).

Runs true end-to-end batched inference across all segments (GPT autoregressive decode,
masked GPT latent pass, CFM DiT Euler solver, and length-bucketed BigVGAN vocoder) under
`gpu_inference_guard` with per-row `torch.Generator` RNG, CPU-offloaded `RefCache` and
`semantic_model`, CPU-side dtype casting, and zero hidden downloads.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Literal

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    RefCache,
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..inference import exact_groups
from .index_inference import (
    SAMPLE_RATE,
    _batched_gpt_generate,
    _bigvgan_batch,
    _cfm_batch,
    _insert_interval_silence,
    _load_local_aux,
    _make_mel_fn,
    _regulate_lengths_batched,
    _voices,
    hub_cache_kept,
)

WEIGHTS = "gpt.pth"
SUPPORTED_LANGUAGES = frozenset({"en", "zh"})
SUPPORTED_PRECISIONS = frozenset({"bf16", "fp16", "fp32"})
MAX_VOICE_CACHE = 64


class IndexTTS2:
    """Stateful batched IndexTTS-2 op with zero hidden downloads and CPU-offloaded `RefCache`."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Literal["bf16", "fp16", "fp32"] = "bf16",
        w2v_bert_dir: Path | None = None,
        semantic_codec_path: Path | None = None,
        campplus_path: Path | None = None,
        bigvgan_dir: Path | None = None,
        top_p: float = 0.8,
        top_k: int = 30,
        temperature: float = 0.8,
        num_beams: int = 3,
        repetition_penalty: float = 10.0,
        max_mel_tokens: int = 1500,
        inference_cfg_rate: float = 0.7,
        cfm_steps: int = 25,
        max_segment_tokens: int = 120,
    ) -> None:
        if precision not in SUPPORTED_PRECISIONS:
            raise ValueError(
                f"IndexTTS-2 supports precision in {sorted(SUPPORTED_PRECISIONS)}, got {precision!r}"
            )
        if not 0.0 < top_p <= 1.0:
            raise ValueError(f"top_p must be in (0.0, 1.0], got {top_p}")
        if top_k < 0:
            raise ValueError(f"top_k must be >= 0, got {top_k}")
        if temperature <= 0.0:
            raise ValueError(f"temperature must be > 0.0, got {temperature}")
        if num_beams <= 0:
            raise ValueError(f"num_beams must be positive, got {num_beams}")
        if repetition_penalty <= 0.0:
            raise ValueError(f"repetition_penalty must be > 0.0, got {repetition_penalty}")
        if max_mel_tokens <= 0 or cfm_steps <= 0 or max_segment_tokens <= 0:
            raise ValueError("max_mel_tokens, cfm_steps, and max_segment_tokens must be positive")
        if inference_cfg_rate < 0.0:
            raise ValueError(f"inference_cfg_rate must be >= 0.0, got {inference_cfg_rate}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision = precision
        self.w2v_bert_dir = Path(w2v_bert_dir) if w2v_bert_dir is not None else None
        self.semantic_codec_path = Path(semantic_codec_path) if semantic_codec_path is not None else None
        self.campplus_path = Path(campplus_path) if campplus_path is not None else None
        self.bigvgan_dir = Path(bigvgan_dir) if bigvgan_dir is not None else None
        self.top_p = top_p
        self.top_k = top_k
        self.temperature = temperature
        self.num_beams = num_beams
        self.repetition_penalty = repetition_penalty
        self.max_mel_tokens = max_mel_tokens
        self.inference_cfg_rate = inference_cfg_rate
        self.cfm_steps = cfm_steps
        self.max_segment_tokens = max_segment_tokens

        self._device = None
        self._dtype = None
        self._model: SimpleNamespace | None = None
        self._hop_size: int = 256
        self._voice_cache: RefCache[SimpleNamespace] = RefCache(MAX_VOICE_CACHE)

    def _load(self) -> None:
        import safetensors.torch
        import torch
        from omegaconf import OmegaConf

        with hub_cache_kept():
            from indextts.gpt.model_v2 import UnifiedVoice
            from indextts.s2mel.modules.commons import MyModel, load_checkpoint2
            from indextts.utils.checkpoint import load_checkpoint
            from indextts.utils.front import TextNormalizer, TextTokenizer
            from indextts.utils.maskgct_utils import build_semantic_codec

        device, dtype = resolve_device_dtype(self.precision)
        cfg_path = self.model_dir / "config.yaml"
        if not cfg_path.is_file():
            raise FileNotFoundError(f"IndexTTS-2 config not found: {cfg_path}")
        cfg = OmegaConf.load(str(cfg_path))

        gpt_path = self.checkpoint if self.checkpoint is not None else self.model_dir / cfg.gpt_checkpoint
        if not gpt_path.is_file():
            raise FileNotFoundError(f"IndexTTS-2 GPT checkpoint not found: {gpt_path}")

        gpt = UnifiedVoice(**cfg.gpt, use_accel=False)
        load_checkpoint(gpt, str(gpt_path))
        # Cast GPT weights to target dtype on CPU before moving to CUDA (no fp32+bf16 VRAM spike).
        gpt = gpt.to(dtype=dtype).to(device=device).eval()
        gpt.post_init_gpt2_config(use_deepspeed=False, kv_cache=True, half=False)
        gpt.inference_model = gpt.inference_model.to(dtype=dtype, device=device).eval()

        extract_features, semantic_model, campplus_model, bigvgan_model = _load_local_aux(
            self.model_dir,
            self.w2v_bert_dir,
            self.campplus_path,
            self.bigvgan_dir,
            device,
            dtype,
        )

        w2v_stat_path = self.model_dir / cfg.w2v_stat
        if not w2v_stat_path.is_file():
            raise FileNotFoundError(f"IndexTTS-2 w2v_stat not found: {w2v_stat_path}")
        stat = torch.load(str(w2v_stat_path), map_location="cpu")
        semantic_mean = stat["mean"].to(device)
        semantic_std = torch.sqrt(stat["var"]).to(device)

        codec_path = (
            self.semantic_codec_path
            if self.semantic_codec_path is not None
            else self.model_dir / "hf_cache" / "semantic_codec" / "model.safetensors"
        )
        if not codec_path.is_file():
            raise FileNotFoundError(f"Local MaskGCT semantic_codec not found: {codec_path}")
        semantic_codec = build_semantic_codec(cfg.semantic_codec)
        safetensors.torch.load_model(semantic_codec, str(codec_path))
        semantic_codec = semantic_codec.to(device).eval()

        s2mel_path = self.model_dir / cfg.s2mel_checkpoint
        if not s2mel_path.is_file():
            raise FileNotFoundError(f"IndexTTS-2 s2mel checkpoint not found: {s2mel_path}")
        s2mel = MyModel(cfg.s2mel, use_gpt_latent=True)
        s2mel, _, _, _ = load_checkpoint2(
            s2mel,
            None,
            str(s2mel_path),
            load_only_params=True,
            ignore_modules=[],
            is_distributed=False,
        )
        # Cast s2mel DiT weights to target dtype on CPU before moving to CUDA.
        s2mel = s2mel.to(dtype=dtype).to(device=device).eval()

        normalizer = TextNormalizer(enable_glossary=True)
        normalizer.load()
        glossary_path = self.model_dir / "glossary.yaml"
        if glossary_path.is_file():
            normalizer.load_glossary_from_yaml(str(glossary_path))
        bpe_path = self.model_dir / cfg.dataset["bpe_model"]
        tokenizer = TextTokenizer(str(bpe_path), normalizer)

        mel_fn, hop_size = _make_mel_fn(cfg)
        self._device = device
        self._dtype = dtype
        self._hop_size = hop_size
        self._model = SimpleNamespace(
            gpt=gpt,
            extract_features=extract_features,
            semantic_model=semantic_model,
            semantic_mean=semantic_mean,
            semantic_std=semantic_std,
            semantic_codec=semantic_codec,
            s2mel=s2mel,
            campplus_model=campplus_model,
            bigvgan=bigvgan_model,
            tokenizer=tokenizer,
            mel_fn=mel_fn,
        )

    def _gpt_latents_batch(self, voices: list[SimpleNamespace], tokens: list[list[int]], codes: list):
        """Batched masked `UnifiedVoice` latent extraction without cross-row padding leakage."""
        import torch
        import torch.nn.functional as F

        gpt = self._model.gpt
        device = self._device
        batch_size = len(tokens)
        text_lens = [len(row) for row in tokens]
        mel_lens = [int(row.numel()) for row in codes]
        max_text = max(text_lens)
        max_mel = max(mel_lens)

        text_inputs = torch.full((batch_size, max_text), gpt.stop_text_token, dtype=torch.long, device=device)
        mel_codes = torch.full((batch_size, max_mel), gpt.stop_mel_token, dtype=torch.long, device=device)
        for b, (tok, code) in enumerate(zip(tokens, codes, strict=True)):
            text_inputs[b, : len(tok)] = torch.tensor(tok, dtype=torch.long, device=device)
            mel_codes[b, : code.numel()] = code

        with autocast_ctx(device, self._dtype):
            zeros = torch.zeros(batch_size, dtype=torch.long, device=device)
            latents = torch.cat(
                [voice.conditioning + voice.vector.unsqueeze(1) for voice in voices],
                dim=0,
            )
            conds = torch.cat(
                [
                    latents,
                    gpt.speed_emb(zeros + 1).unsqueeze(1),
                    gpt.speed_emb(zeros).unsqueeze(1),
                ],
                dim=1,
            )
            text_padded = F.pad(text_inputs, (0, 1), value=gpt.stop_text_token)
            text_aligned, _ = gpt.build_aligned_inputs_and_targets(
                text_padded, gpt.start_text_token, gpt.stop_text_token
            )
            text_emb = gpt.text_embedding(text_aligned) + gpt.text_pos_embedding(text_aligned)

            mel_padded = F.pad(mel_codes, (0, 1), value=gpt.stop_mel_token)
            mel_aligned, _ = gpt.build_aligned_inputs_and_targets(
                mel_padded, gpt.start_mel_token, gpt.stop_mel_token
            )
            mel_emb = gpt.mel_embedding(mel_aligned) + gpt.mel_pos_embedding(mel_aligned)

            cond_len = conds.size(1)
            text_seq_len = text_emb.size(1)
            mel_seq_len = mel_emb.size(1)
            attn_mask = torch.zeros(
                (batch_size, cond_len + text_seq_len + mel_seq_len),
                dtype=torch.long,
                device=device,
            )
            attn_mask[:, :cond_len] = 1
            for b, (t_len, m_len) in enumerate(zip(text_lens, mel_lens, strict=True)):
                attn_mask[b, cond_len : cond_len + t_len + 2] = 1
                attn_mask[b, cond_len + text_seq_len : cond_len + text_seq_len + m_len + 2] = 1

            emb = torch.cat([conds, text_emb, mel_emb], dim=1)
            gpt_out = gpt.gpt(inputs_embeds=emb, attention_mask=attn_mask, return_dict=True)
            enc = gpt.final_norm(gpt_out.last_hidden_state[:, cond_len:])
            return enc[:, -mel_seq_len:][:, :-2]

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(reference_audio) == len(seed)):
            raise ValueError("All batched input lists must have equal length")
        if not text:
            return []
        if self._model is None:
            self._load()

        import torch

        model = self._model
        gpt = model.gpt
        device = self._device
        segments: list[tuple[int, int, SimpleNamespace, list[int], int]] = []
        part_lists: list[list] = []

        with gpu_inference_guard(device):
            voices = _voices(self, reference_audio, v25=False)
            for at, (row_text, row_lang, ref_bytes, row_seed) in enumerate(
                zip(text, language, reference_audio, seed, strict=True)
            ):
                lang_base = row_lang.lower().split("-", 1)[0]
                if lang_base not in SUPPORTED_LANGUAGES:
                    raise ValueError(f"IndexTTS-2 does not support language {row_lang!r}")
                if not ref_bytes:
                    raise ValueError("IndexTTS-2 requires non-empty reference_audio bytes")
                voice = voices[at]
                parts = model.tokenizer.split_segments(
                    model.tokenizer.tokenize(row_text), self.max_segment_tokens
                )
                part_lists.append([None] * len(parts))
                for part_idx, part_tokens in enumerate(parts):
                    segments.append(
                        (
                            at,
                            part_idx,
                            voice,
                            model.tokenizer.convert_tokens_to_ids(part_tokens),
                            int(row_seed) + part_idx,
                        )
                    )

            segments.sort(key=lambda seg: len(seg[3]))
            seg_voices = [seg[2] for seg in segments]
            seg_tokens = [seg[3] for seg in segments]
            seg_seeds = [seg[4] for seg in segments]

            width = max(len(tok) for tok in seg_tokens)
            texts_t = torch.tensor(
                [tok + [gpt.stop_text_token] * (width - len(tok)) for tok in seg_tokens],
                dtype=torch.int32,
                device=device,
            )
            zeros = torch.zeros(len(segments), dtype=torch.long, device=device)
            latents = torch.cat(
                [voice.conditioning + voice.vector.unsqueeze(1) for voice in seg_voices],
                dim=0,
            )
            latents = torch.cat(
                [
                    latents,
                    gpt.speed_emb(zeros + 1).unsqueeze(1),
                    gpt.speed_emb(zeros).unsqueeze(1),
                ],
                dim=1,
            )
            codes = _batched_gpt_generate(
                gpt,
                latents,
                texts_t,
                seg_seeds,
                device=device,
                dtype=self._dtype,
                max_mel_tokens=self.max_mel_tokens,
                top_p=self.top_p,
                top_k=self.top_k,
                temperature=self.temperature,
                num_beams=self.num_beams,
                repetition_penalty=self.repetition_penalty,
            )
            if any(row is None for row in codes):
                raise GenerationLimitError("IndexTTS-2 reached its generation limit")
            if any(row.numel() == 0 for row in codes):
                raise RuntimeError("IndexTTS-2 generated empty mel token sequence")

            gpt_latents = self._gpt_latents_batch(seg_voices, seg_tokens, codes)
            gpt_layer = model.s2mel.models["gpt_layer"]
            vq2emb = model.semantic_codec.quantizer.vq2emb

            contents = [None] * len(codes)
            ylens = [max(1, int(code.numel() * 1.72)) for code in codes]
            with autocast_ctx(device, self._dtype):
                for indices in exact_groups(code.numel() for code in codes):
                    tokens = torch.stack([codes[idx] for idx in indices])
                    emb = vq2emb(tokens.unsqueeze(1)).transpose(1, 2).to(dtype=self._dtype)
                    emb = emb + gpt_layer(gpt_latents[indices, : tokens.size(1)].to(dtype=self._dtype))
                    for pos, idx in enumerate(indices):
                        contents[idx] = emb[pos : pos + 1]

            regulated = _regulate_lengths_batched(
                model.s2mel.models["length_regulator"],
                contents,
                ylens,
                device,
                self._dtype,
            )
            conditions = [
                torch.cat([voice.prompt, cond], dim=1)
                for voice, cond in zip(seg_voices, regulated, strict=True)
            ]
            mels, prompt_lens, total_lens = _cfm_batch(
                model.s2mel.models["cfm"],
                conditions,
                [voice.mel for voice in seg_voices],
                [voice.style for voice in seg_voices],
                seg_seeds,
                cfm_steps=self.cfm_steps,
                inference_cfg_rate=self.inference_cfg_rate,
                device=device,
                dtype=self._dtype,
            )
            wavs = _bigvgan_batch(model.bigvgan, mels, prompt_lens, total_lens, self._hop_size)

            for (at, part_idx, _voice, _tok, _seed), wav in zip(segments, wavs, strict=True):
                part_lists[at][part_idx] = wav

            outputs: list[bytes] = []
            for parts in part_lists:
                audio = torch.cat(_insert_interval_silence(parts, SAMPLE_RATE), dim=1)
                outputs.append(encode_wav_bytes(audio.numpy().reshape(-1) / 32768.0, SAMPLE_RATE))
        return outputs
