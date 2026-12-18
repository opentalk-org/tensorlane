"""MeloTTS: MyShell's ~52M VITS model (fixed voices such as `EN-US`), MIT license, no cloning.

Synthesize all sentences in one BERT pass and one VITS pass. OpenVoice consumes
the float waveforms directly, before the final WAV encoding. The upstream text
frontend expects its tokenizer dictionaries in the worker's offline cache.
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import TYPE_CHECKING, Literal

from ....audio.wav import encode_wav_bytes
from ....common.runtime import (
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ..inference import chunk_seeds, row_noise

if TYPE_CHECKING:
    import numpy as np

WEIGHTS = "checkpoint.pth"
DEFAULT_VOICE = "EN-US"


class MeloTTS:
    """Stateful MeloTTS op: offline BERT + batched VITS forward, explicit precision."""

    def __init__(
        self,
        model_dir: Path,
        bert_dir: Path,
        checkpoint: Path | None = None,
        precision: Literal["bf16", "fp16", "fp32"] = "bf16",
        language: str = "EN",
        sdp_ratio: float = 0.2,
        # Default 0.0 for strict batch-size invariance in batched SynthesizerTrn.infer.
        noise_scale: float = 0.0,
        noise_scale_w: float = 0.0,
        speed: float = 1.0,
        default_voice: str = DEFAULT_VOICE,
    ) -> None:
        if precision not in ("bf16", "fp16", "fp32"):
            raise ValueError(f"Unsupported MeloTTS precision {precision!r}")
        if speed <= 0 or sdp_ratio < 0 or noise_scale < 0 or noise_scale_w < 0:
            raise ValueError("MeloTTS requires positive speed and nonnegative noise scales and sdp_ratio")
        self.model_dir = Path(model_dir)
        self.bert_dir = Path(bert_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision = precision
        self.language = language
        self.sdp_ratio = sdp_ratio
        self.noise_scale = noise_scale
        self.noise_scale_w = noise_scale_w
        self.speed = speed
        self.default_voice = default_voice
        self._model = None
        self._bert_tokenizer = None
        self._bert_model = None
        self._device = None
        self._dtype = None

    def _load(self) -> None:
        import torch
        from huggingface_hub.constants import HF_HUB_OFFLINE
        from transformers import AutoModelForMaskedLM, AutoTokenizer

        device, dtype = resolve_device_dtype(self.precision)
        config_path = self.model_dir / "config.json"
        ckpt_path = self.checkpoint if self.checkpoint is not None else self.model_dir / WEIGHTS
        if not config_path.is_file():
            raise FileNotFoundError(f"MeloTTS config not found: {config_path}")
        if not ckpt_path.is_file():
            raise FileNotFoundError(f"MeloTTS checkpoint not found: {ckpt_path}")
        if not self.bert_dir.is_dir():
            raise FileNotFoundError(f"MeloTTS BERT directory not found: {self.bert_dir}")

        # Melo imports multiple tokenizer models by name, including for unused languages.
        if not HF_HUB_OFFLINE:
            raise RuntimeError("Run MeloTTS with HF_HUB_OFFLINE=1 and its text tokenizers cached")
        from melo.api import TTS

        self._bert_tokenizer = AutoTokenizer.from_pretrained(str(self.bert_dir), local_files_only=True)
        self._bert_model = (
            AutoModelForMaskedLM.from_pretrained(str(self.bert_dir), local_files_only=True)
            .to(device=device, dtype=dtype)
            .eval()
        )
        # Keep VITS SynthesizerTrn master weights in fp32 for weight_norm/exp stability under autocast_ctx.
        model = TTS(
            self.language,
            str(device),
            config_path=str(config_path),
            ckpt_path=str(ckpt_path),
        )
        model.model.eval()
        self._device = device
        # Rational quadratic splines in VITS SDP underflow in fp16 (T4); keep bf16 on Ampere+ and fp32 on fp16 GPUs.
        self._dtype = torch.float32 if dtype == torch.float16 else dtype
        self._model = model

    def _extract_bert_features(self, norm_texts: list[str], word2phs: list[list[int]]) -> list[object]:
        """Run one batched BERT forward pass and expand token hidden states to phoneme length."""
        import torch

        encoded = self._bert_tokenizer(norm_texts, padding=True, return_tensors="pt")
        inputs = {k: v.to(self._device) for k, v in encoded.items()}
        with autocast_ctx(self._device, self._dtype):
            hidden = self._bert_model(**inputs, output_hidden_states=True).hidden_states[-3]
        lengths = inputs["attention_mask"].sum(dim=1).tolist()

        features: list[object] = []
        for idx, (word2ph, seq_len) in enumerate(zip(word2phs, lengths, strict=True)):
            if int(seq_len) != len(word2ph):
                raise ValueError(f"BERT token count ({seq_len}) does not match word2ph ({len(word2ph)})")
            token_states = hidden[idx, : int(seq_len)]
            repeats = torch.tensor(word2ph, dtype=torch.long, device=self._device)
            # Shape: (hidden_dim=768, num_phones)
            phone_feat = torch.repeat_interleave(token_states, repeats, dim=0).transpose(0, 1)
            features.append(phone_feat)
        return features

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (text or language or voice_id or seed):
            return []
        waves, rate = self.synthesize(text, language, voice_id, seed)
        return [encode_wav_bytes(wave, rate) for wave in waves]

    def synthesize(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> tuple[list[np.ndarray], int]:
        """Return full-precision waveforms in request order and their common sample rate."""
        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError("Input batch columns must have equal length")
        if self._model is None:
            self._load()

        import numpy as np
        import torch
        from melo import commons
        from melo.text import cleaned_text_to_sequence
        from melo.text.cleaner import clean_text

        hps = self._model.hps
        sample_rate = int(hps.data.sampling_rate)
        hop_length = int(hps.data.hop_length)
        spk2id = hps.data.spk2id
        expected_lang = re.split(r"[-_]", self.language.lower(), maxsplit=1)[0]

        # Collect all sentence items across the batch so BERT and VITS run in single batched passes.
        items: list[tuple[int, int, str, list[int], list[int], list[int], list[int]]] = []
        for row_idx, (row_text, row_lang, row_voice) in enumerate(zip(text, language, voice_id, strict=True)):
            row_lang_base = re.split(r"[-_]", row_lang.lower(), maxsplit=1)[0]
            if row_lang_base != expected_lang:
                raise ValueError(f"MeloTTS ({self.language}) does not support language {row_lang!r}")
            speaker_name = row_voice or self.default_voice
            if speaker_name not in spk2id:
                raise ValueError(
                    f"Unknown MeloTTS voice {speaker_name!r}; available: {sorted(spk2id.keys())}"
                )
            speaker_id = int(spk2id[speaker_name])
            sentences = self._model.split_sentences_into_pieces(row_text, self.language, quiet=True)
            if not sentences:
                raise ValueError(f"MeloTTS received no text at row {row_idx}")
            for sentence in sentences:
                norm_text, phones, tones, word2ph = clean_text(sentence, self.language)
                phone_ids, tone_ids, lang_ids = cleaned_text_to_sequence(
                    phones, tones, self.language, self._model.symbol_to_id
                )
                if hps.data.add_blank:
                    phone_ids = commons.intersperse(phone_ids, 0)
                    tone_ids = commons.intersperse(tone_ids, 0)
                    lang_ids = commons.intersperse(lang_ids, 0)
                    # Each phone owns its trailing blank. The first token owns the leading blank.
                    word2ph = [2 * count for count in word2ph]
                    word2ph[0] += 1
                items.append((row_idx, speaker_id, norm_text, phone_ids, tone_ids, lang_ids, word2ph))

        if not items:
            return [], sample_rate

        with gpu_inference_guard(self._device):
            ja_berts = self._extract_bert_features(
                [it[2] for it in items],
                [it[6] for it in items],
            )

            # Sort sentences by phoneme length to minimize padding waste in VITS.
            order = sorted(range(len(items)), key=lambda i: len(items[i][3]))
            batch_size = len(order)
            lengths = [len(items[i][3]) for i in order]
            max_len = max(lengths)
            bert_dim = int(ja_berts[0].shape[0])
            if bert_dim not in (768, 1024):
                raise ValueError(f"Unsupported MeloTTS BERT hidden size {bert_dim}; expected 768 or 1024")
            x = torch.zeros((batch_size, max_len), dtype=torch.long, device=self._device)
            tone_t = torch.zeros((batch_size, max_len), dtype=torch.long, device=self._device)
            lang_t = torch.zeros((batch_size, max_len), dtype=torch.long, device=self._device)
            x_lengths = torch.tensor(lengths, dtype=torch.long, device=self._device)
            sid_t = torch.tensor([items[i][1] for i in order], dtype=torch.long, device=self._device)
            bert_t = torch.zeros((batch_size, 1024, max_len), dtype=torch.float32, device=self._device)
            ja_bert_t = torch.zeros((batch_size, 768, max_len), dtype=torch.float32, device=self._device)

            features = bert_t if bert_dim == 1024 else ja_bert_t
            for b, idx in enumerate(order):
                length = lengths[b]
                _, _, _, phones, tones, langs, _ = items[idx]
                x[b, :length] = torch.tensor(phones, dtype=torch.long, device=self._device)
                tone_t[b, :length] = torch.tensor(tones, dtype=torch.long, device=self._device)
                lang_t[b, :length] = torch.tensor(langs, dtype=torch.long, device=self._device)
                features[b, :, :length] = ja_berts[idx].float()

            streams = chunk_seeds(seed, [item[0] for item in items])
            with (
                row_noise([streams[i] for i in order], self._device),
                autocast_ctx(self._device, self._dtype),
            ):
                audio_batch, _, y_mask, _ = self._model.model.infer(
                    x,
                    x_lengths,
                    sid_t,
                    tone_t,
                    lang_t,
                    bert_t,
                    ja_bert_t,
                    sdp_ratio=self.sdp_ratio,
                    noise_scale=self.noise_scale,
                    noise_scale_w=self.noise_scale_w,
                    length_scale=1.0 / self.speed,
                )

            audio_np = audio_batch.squeeze(1).detach().float().cpu().numpy()
            frame_counts = y_mask.sum(dim=(1, 2)).detach().long().cpu().tolist()

        # Restore original sentence order and concatenate per input row.
        row_chunks: list[list[object]] = [[] for _ in text]
        sentence_audio: dict[int, object] = {}
        for b, orig_idx in enumerate(order):
            num_samples = int(frame_counts[b]) * hop_length
            sentence_audio[orig_idx] = audio_np[b, :num_samples]

        for orig_idx, item in enumerate(items):
            row_chunks[item[0]].append(sentence_audio[orig_idx])

        return [np.concatenate(chunks) for chunks in row_chunks], sample_rate
