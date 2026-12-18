"""KittenTTS Nano 0.8: KittenML's 15M-parameter ONNX model, English only, Apache 2.0.

Speaks eight fixed voices (Bella, Jasper, Luna, Bruno, Rosie, Hugo, Kiki, Leo) without
cloning. Loads directly from `model_dir` (and optional `checkpoint`) in a single
bounded-thread ONNX Runtime session and batches eSpeak phonemization across all chunks
in the batch.
"""

from __future__ import annotations

import re
from pathlib import Path

from ....audio.wav import encode_wav_bytes
from .kittentts import SAMPLE_RATE, KittenOnnxRunner

WEIGHTS = "kitten_tts_nano_v0_8.onnx"
DEFAULT_VOICE = "Jasper"
_SENTENCE_SPLIT_RE = re.compile(r"[.!?]+")


def _ensure_punctuation(text: str) -> str:
    text = text.strip()
    if not text:
        return text
    if text[-1] not in ".!?,;:":
        text += ","
    return text


def _chunk_text(text: str, max_len: int = 400) -> list[str]:
    chunks: list[str] = []
    for sentence in _SENTENCE_SPLIT_RE.split(text):
        sentence = sentence.strip()
        if not sentence:
            continue
        if len(sentence) <= max_len:
            chunks.append(_ensure_punctuation(sentence))
        else:
            temp = ""
            for word in sentence.split():
                if len(temp) + len(word) + 1 <= max_len:
                    temp = f"{temp} {word}" if temp else word
                else:
                    if temp:
                        chunks.append(_ensure_punctuation(temp))
                    temp = word
            if temp:
                chunks.append(_ensure_punctuation(temp))
    return chunks


class KittenTTS08:
    """Stateful KittenTTS Nano 0.8 op: caches ONNX session on `self`, zero downloads."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        speed: float = 1.0,
        clean_text: bool = False,
        default_voice: str = DEFAULT_VOICE,
        intra_op_threads: int = 0,
        inter_op_threads: int = 1,
    ) -> None:
        if speed <= 0:
            raise ValueError(f"KittenTTS08 speed must be positive, got {speed!r}")
        if intra_op_threads < 0 or inter_op_threads < 1:
            raise ValueError("KittenTTS08 ONNX thread counts must be intra>=0, inter>=1")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.speed = float(speed)
        self.clean_text = bool(clean_text)
        self.default_voice = default_voice
        self.intra_op_threads = int(intra_op_threads)
        self.inter_op_threads = int(inter_op_threads)
        self._runner: KittenOnnxRunner | None = None

    def _load(self) -> None:
        self._runner = KittenOnnxRunner(
            self.model_dir,
            self.checkpoint,
            WEIGHTS,
            intra_op_threads=self.intra_op_threads,
            inter_op_threads=self.inter_op_threads,
            with_preprocessor=self.clean_text,
        )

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
            raise ValueError("All batched inputs to KittenTTS08 must have the same length")
        if self._runner is None:
            self._load()
        assert self._runner is not None

        import numpy as np

        # KittenTTS ONNX graph is deterministic (no stochastic sampling ops).
        _ = seed
        flat_texts: list[str] = []
        flat_voices: list[str] = []
        flat_row_idx: list[int] = []

        for row_idx, (row_text, row_lang, row_voice) in enumerate(zip(text, language, voice_id, strict=True)):
            if row_lang.lower().split("-", 1)[0] != "en":
                raise ValueError(f"KittenTTS Nano 0.8 only supports English, not {row_lang!r}")
            voice = self._runner.resolve_voice(row_voice or self.default_voice)
            processed = (
                self._runner.preprocessor(row_text)
                if self.clean_text and self._runner.preprocessor is not None
                else row_text
            )
            pieces = _chunk_text(processed)
            if not pieces:
                raise ValueError(f"KittenTTS Nano 0.8 received empty text at row {row_idx}")
            for piece in pieces:
                flat_texts.append(piece)
                flat_voices.append(voice)
                flat_row_idx.append(row_idx)

        token_seqs = self._runner.phonemize_batch(flat_texts, append_sep=True)
        styles = [
            self._runner.style_vector(voice, len(piece), indexed_by_len=True)
            for voice, piece in zip(flat_voices, flat_texts, strict=True)
        ]
        speeds = [self.speed * self._runner.speed_priors.get(voice, 1.0) for voice in flat_voices]
        wavs = self._runner.run_chunks(token_seqs, styles, speeds, trim_start=0, trim_end=5000)

        row_parts: list[list[object]] = [[] for _ in text]
        for row_idx, wav in zip(flat_row_idx, wavs, strict=True):
            row_parts[row_idx].append(wav)

        return [
            encode_wav_bytes(
                np.concatenate(parts, axis=-1) if parts else np.empty(0, dtype=np.float32),
                SAMPLE_RATE,
            )
            for parts in row_parts
        ]
