"""IndexTTS-2.5: bilibili's 0.97B autoregressive model with emotion control at 22.05 kHz,
Chinese, English, Japanese, Spanish and Arabic, bilibili Model License.

Runs true end-to-end batched inference across all segments (GPT autoregressive decode,
length-bucketed semantic codec decode, CFM DiT Euler solver, and length-bucketed BigVGAN
vocoder) with per-row `torch.Generator` RNG, CPU-offloaded `RefCache` and `semantic_model`,
CPU-side dtype casting, and zero hidden downloads.
"""

from __future__ import annotations

import re
from pathlib import Path
from types import SimpleNamespace
from typing import Literal

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    GenerationLimitError,
    RefCache,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ._inference.index_gpt import _batched_gpt_generate
from .index_inference import (
    SAMPLE_RATE,
    _bigvgan_batch,
    _cfm_batch,
    _insert_interval_silence,
    _load_local_aux,
    _make_mel_fn,
    _regulate_lengths_batched,
    _voices,
    hub_cache_kept,
)
from .indextts import MAX_VOICE_CACHE, SUPPORTED_PRECISIONS

WEIGHTS = "gpt.pth"
SUPPORTED_LANGUAGES = frozenset({"zh", "zhen", "en", "ja", "es", "ar"})


def _normalize_language(language: str) -> str:
    lang = language.lower().strip()
    if lang in SUPPORTED_LANGUAGES:
        return lang
    base = lang.split("-", 1)[0]
    if base in SUPPORTED_LANGUAGES:
        return base
    raise ValueError(f"IndexTTS-2.5 supports languages {sorted(SUPPORTED_LANGUAGES)}, got {language!r}")


def _decode_semantic_codes_bucketed(semantic_codec, codes: list) -> list:
    """Decode discrete codec sequences in equal-length buckets so padded token `0` never bleeds."""
    import torch

    buckets: dict[int, list[int]] = {}
    for idx, row in enumerate(codes):
        c_len = int(row.numel())
        buckets.setdefault(c_len, []).append(idx)

    results: list = [None] * len(codes)
    for indices in buckets.values():
        batch_codes = torch.stack([codes[i] for i in indices], dim=0)
        decoded = semantic_codec.decode(batch_codes)
        for pos, orig_idx in enumerate(indices):
            results[orig_idx] = decoded[pos : pos + 1]
    return results


class IndexTTS25:
    """Stateful batched IndexTTS-2.5 op with zero hidden downloads and CPU-offloaded `RefCache`."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Literal["bf16", "fp16", "fp32"] = "bf16",
        w2v_bert_dir: Path | None = None,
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
        duration_factor: float = 1.0,
    ) -> None:
        if precision not in SUPPORTED_PRECISIONS:
            raise ValueError(
                f"IndexTTS-2.5 supports precision in {sorted(SUPPORTED_PRECISIONS)}, got {precision!r}"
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
        if duration_factor <= 0.0:
            raise ValueError(f"duration_factor must be > 0.0, got {duration_factor}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision = precision
        self.w2v_bert_dir = Path(w2v_bert_dir) if w2v_bert_dir is not None else None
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
        self.duration_factor = duration_factor

        self._device = None
        self._dtype = None
        self._model: SimpleNamespace | None = None
        self._hop_size: int = 256
        self._voice_cache: RefCache[SimpleNamespace] = RefCache(MAX_VOICE_CACHE)

    def _load(self) -> None:
        import torch
        from omegaconf import OmegaConf

        with hub_cache_kept():
            from indextts.codec.models import EnhancedCodec
            from indextts.gpt.model_v2 import UnifiedVoice
            from indextts.infer_v2_5 import apply_pronunciation_annotations
            from indextts.s2mel.modules.commons import MyModel, load_checkpoint2
            from indextts.utils.checkpoint import load_checkpoint
            from indextts.utils.front import TextNormalizer
            from indextts.utils.ja_g2p import JapaneseG2PProcessor
            from indextts.utils.nemo_tn import normalize_text as nemo_text_normalize
            from indextts.utils.tokenizer import get_tokenizer, lang_to_token

        device, dtype = resolve_device_dtype(self.precision)
        cfg_path = self.model_dir / "config.yaml"
        if not cfg_path.is_file():
            raise FileNotFoundError(f"IndexTTS-2.5 config not found: {cfg_path}")
        cfg = OmegaConf.load(str(cfg_path))

        gpt_path = self.checkpoint if self.checkpoint is not None else self.model_dir / cfg.gpt_checkpoint
        if not gpt_path.is_file():
            raise FileNotFoundError(f"IndexTTS-2.5 GPT checkpoint not found: {gpt_path}")

        gpt = UnifiedVoice(**cfg.gpt, use_accel=False, spk_cond_mode="campplus")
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
            raise FileNotFoundError(f"IndexTTS-2.5 w2v_stat not found: {w2v_stat_path}")
        stat = torch.load(str(w2v_stat_path), map_location="cpu")
        semantic_mean = stat["mean"].to(device)
        semantic_std = torch.sqrt(stat["var"]).to(device)

        codec_path = self.model_dir / "codec.pth"
        if not codec_path.is_file():
            raise FileNotFoundError(f"IndexTTS-2.5 codec checkpoint not found: {codec_path}")
        semantic_codec = EnhancedCodec(**cfg.semantic_codec, cfg=cfg.semantic_codec)
        semantic_codec.load_checkpoint(str(codec_path))
        semantic_codec = semantic_codec.to(device).eval()

        s2mel_path = self.model_dir / cfg.s2mel_checkpoint
        if not s2mel_path.is_file():
            raise FileNotFoundError(f"IndexTTS-2.5 s2mel checkpoint not found: {s2mel_path}")
        s2mel = MyModel(cfg.s2mel)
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

        tokenizer = get_tokenizer(multilingual=True, model_dir=str(self.model_dir))
        ja_text_process = JapaneseG2PProcessor(g2p_ratio=0)
        text_process = TextNormalizer(enable_glossary=True)
        text_process.load()
        glossary_path = self.model_dir / "glossary.yaml"
        if glossary_path.is_file():
            text_process.load_glossary_from_yaml(str(glossary_path))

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
            ja_text_process=ja_text_process,
            text_process=text_process,
            mel_fn=mel_fn,
            apply_pronunciation_annotations=apply_pronunciation_annotations,
            nemo_text_normalize=nemo_text_normalize,
            lang_to_token=lang_to_token,
        )

    def _split_and_encode(self, raw_text: str, lang: str) -> list[list[int]]:
        model = self._model
        lang_prefix = f"<|{lang}|> "
        text = model.text_process.clean_pattern.sub(
            lambda m: model.text_process.char_rep_map[m.group()], raw_text
        )
        if lang in ("zh", "zhen", "en"):
            text = model.text_process.normalize(text)
        elif lang in ("ja", "es"):
            text = model.nemo_text_normalize(text, lang)
        if lang in ("ja", "zh", "zhen", "en"):
            text = text.lower()
        elif lang == "es":
            text = text.upper()
        text = model.apply_pronunciation_annotations(text)
        if lang == "ja":
            text = model.ja_text_process.process_ja_text(text)
        text = re.sub(r"<\|([^|]+)\|>", lambda m: f"<|{m.group(1).upper()}|>", text)

        prefix_len = len(model.tokenizer.encode(lang_prefix, allowed_special="all"))
        budget = max(1, self.max_segment_tokens - prefix_len)

        def token_len(piece: str) -> int:
            return len(model.tokenizer.encode(piece, allowed_special="all"))

        segments: list[str] = []
        if token_len(text) <= budget:
            segments = [text]
        else:
            parts = [p for p in re.split(r"(?<=[，。！？、；：,\.!\?;:\n])", text) if p]
            current = ""
            for part in parts or [text]:
                if current and token_len(current + part) > budget:
                    segments.append(current)
                    current = part
                else:
                    current += part
            if current:
                segments.append(current)

        encoded: list[list[int]] = []
        for seg in segments or [text]:
            toks = list(model.tokenizer.encode(lang_prefix + seg, allowed_special="all"))
            toks.append(1)
            encoded.append(toks)
        return encoded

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
        segments: list[tuple[int, int, SimpleNamespace, list[int], int, int]] = []
        part_lists: list[list] = []

        with gpu_inference_guard(device):
            voices = _voices(self, reference_audio, v25=True)
            for at, (row_text, row_lang, row_ref, row_seed) in enumerate(
                zip(text, language, reference_audio, seed, strict=True)
            ):
                norm_lang = _normalize_language(row_lang)
                voice = voices[at]
                lang_tok = int(model.lang_to_token(norm_lang))
                seg_token_lists = self._split_and_encode(row_text, norm_lang)
                part_lists.append([None] * len(seg_token_lists))
                for part_idx, toks in enumerate(seg_token_lists):
                    segments.append((at, part_idx, voice, toks, lang_tok, int(row_seed) + part_idx))

            segments.sort(key=lambda seg: len(seg[3]))
            seg_voices = [seg[2] for seg in segments]
            seg_tokens = [seg[3] for seg in segments]
            seg_langs = [seg[4] for seg in segments]
            seg_seeds = [seg[5] for seg in segments]

            width = max(len(tok) for tok in seg_tokens)
            texts_t = torch.tensor(
                [tok + [gpt.stop_text_token] * (width - len(tok)) for tok in seg_tokens],
                dtype=torch.int32,
                device=device,
            )
            langs_t = torch.tensor(seg_langs, dtype=torch.long, device=device)

            spk_latents = torch.cat(
                [voice.conditioning + voice.vector.unsqueeze(1) for voice in seg_voices],
                dim=0,
            )
            zero_pad = torch.zeros(
                (len(segments), 2, spk_latents.size(2)),
                dtype=spk_latents.dtype,
                device=device,
            )
            conds_latent = torch.cat([spk_latents, zero_pad], dim=1)

            codes = _batched_gpt_generate(
                gpt,
                conds_latent,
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
                langs=langs_t,
            )
            if any(row is None for row in codes):
                raise GenerationLimitError("IndexTTS-2.5 reached its generation limit")
            if any(row.numel() == 0 for row in codes):
                raise RuntimeError("IndexTTS-2.5 generated empty mel token sequence")

            contents = _decode_semantic_codes_bucketed(model.semantic_codec, codes)
            ylens = [max(1, int(int(row.numel()) * 1.72 * self.duration_factor)) for row in codes]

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

            for (at, part_idx, _voice, _tok, _lang, _seed), wav in zip(segments, wavs, strict=True):
                part_lists[at][part_idx] = wav

            outputs: list[bytes] = []
            for parts in part_lists:
                audio = torch.cat(_insert_interval_silence(parts, SAMPLE_RATE), dim=1)
                outputs.append(encode_wav_bytes(audio.numpy().reshape(-1) / 32768.0, SAMPLE_RATE))
        return outputs
