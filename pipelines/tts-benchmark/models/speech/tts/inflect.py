"""Inflect v2 with batched English phonemization and masked VITS synthesis."""

from __future__ import annotations

import ast
import json
import os
import re
from pathlib import Path
from typing import Literal

from ...audio.wav import encode_wav_bytes
from ...common.batching import packs
from ...common.runtime import (
    autocast_ctx,
    gpu_inference_guard,
    resolve_device_dtype,
)
from ...common.synthesis import Synthesis


def _constants(path):
    # Read vocabulary and normalization data without importing code from a voice pack.
    tree = ast.parse(path.read_text(encoding="utf-8"))
    return {
        stmt.targets[0].id: ast.literal_eval(stmt.value)
        for stmt in tree.body
        if isinstance(stmt, ast.Assign)
        and isinstance(stmt.targets[0], ast.Name)
        and isinstance(stmt.value, (ast.Constant, ast.Dict))
    }


def _chunks(text, limit=280):
    for sentence in re.split(r"(?<=[.!?;:])\s+", " ".join(text.split())):
        while len(sentence) > limit:
            cut = max(sentence.rfind(mark, 0, limit + 1) for mark in ",;:")
            if cut < limit // 2:
                cut = sentence.rfind(" ", 0, limit + 1)
            end = cut + 1 if cut >= limit // 2 else limit
            yield sentence[:end].strip()
            sentence = sentence[end:].strip()
        if sentence:
            yield sentence


def _fade(waveform, rate):
    import numpy as np

    n = min(round(rate * 0.005), len(waveform) // 2)
    if n:
        ramp = np.linspace(0, 1, n, dtype=np.float32)
        waveform[:n] *= ramp
        waveform[-n:] *= ramp[::-1]
    return waveform


WEIGHTS = "model.pth"
SUPPORTED_PRECISIONS = frozenset({"bf16", "fp16", "fp32"})
VALID_VOICE_IDS = frozenset({None, "", "default"})


class Inflect:
    """Inflect v2 VITS for either Micro or Nano weights."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: Literal["bf16", "fp16", "fp32"] = "bf16",
        speed: float = 1.0,
        variation: float = 0.667,
    ) -> None:
        if precision not in SUPPORTED_PRECISIONS:
            raise ValueError(
                f"Inflect supports precision in {sorted(SUPPORTED_PRECISIONS)}, got {precision!r}"
            )
        if not 0.5 <= speed <= 2.0:
            raise ValueError(f"speed must be between 0.5 and 2.0, got {speed}")
        if not 0.0 <= variation <= 1.0:
            raise ValueError(f"variation must be between 0.0 and 1.0, got {variation}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision = precision
        self.speed = speed
        self.variation = variation
        self._model = None
        self._device = None
        self._dtype = None
        self._sample_rate: int = 24000

    def _load(self):
        import espeakng_loader
        from phonemizer.backend import EspeakBackend

        from .inflect_vits import InflectVits

        config = json.loads((self.model_dir / "config.json").read_text())
        self._sample_rate = int(config["data"]["sampling_rate"])
        self._blank = config["data"]["add_blank"]
        self._device, self._dtype = resolve_device_dtype(self.precision)
        alphabet = _constants(self.model_dir / "runtime/text/symbols.py")
        symbols = "".join(alphabet[name] for name in ("_pad", "_punctuation", "_letters", "_letters_ipa"))
        self._ids = {symbol: i for i, symbol in enumerate(symbols)}
        self._lexicon = _constants(self.model_dir / "inflect_nano_v2_frontend.py")
        self._overrides = _constants(self.model_dir / "inflect_vits_frontend.py")["PHONEME_OVERRIDES"]
        os.environ.setdefault("PHONEMIZER_ESPEAK_LIBRARY", espeakng_loader.get_library_path())
        os.environ.setdefault("ESPEAK_DATA_PATH", espeakng_loader.get_data_path())
        espeakng_loader.make_library_available()
        espeakng_loader.load_library()
        self._phonemizer = EspeakBackend(language="en-us", preserve_punctuation=True, with_stress=True)
        self._model = InflectVits(
            self.checkpoint or self.model_dir / WEIGHTS,
            config["model"],
            self._device,
            self._dtype,
        )

    def normalize(self, text):
        from num2words import num2words

        text = text.translate(
            str.maketrans(
                {
                    "‘": "'",
                    "’": "'",
                    "“": '"',
                    "”": '"',
                    "…": "...",
                    "—": ", ",
                    "–": "-",
                }
            )
        )
        for word, spoken in self._lexicon["WORD_OVERRIDES"].items():
            text = re.sub(rf"\b{re.escape(word)}\b", spoken, text)
        for word, spoken in self._lexicon["ABBREVIATIONS"].items():
            text = re.sub(rf"\b{re.escape(word)}", spoken, text, flags=re.IGNORECASE)
        text = re.sub(r"\b\d+\b", lambda m: num2words(int(m[0])), text)
        text = re.sub(
            r"\b[A-Z]{2,}\b",
            lambda m: " ".join(self._lexicon["LETTER_NAMES"][c] for c in m[0]),
            text,
        )
        return re.sub(r"([,;:.!?])(?=\S)", r"\1 ", text)

    def tokenize(self, chunks):
        sequences = []
        phones = self._phonemizer.phonemize([self.normalize(c) for c in chunks], strip=True, njobs=1)
        for phonemes in phones:
            for word, replacement in self._overrides.items():
                phonemes = phonemes.replace(word, replacement)
            ids = [self._ids[c] for c in " ".join(phonemes.split())]
            if not ids:
                raise ValueError("Inflect received empty phoneme sequence")
            if self._blank:
                ids = [0] + [item for token in ids for item in (token, 0)]
            sequences.append(ids)
        return sequences

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError("Inflect input lengths differ")
        if not text:
            return []
        import numpy as np

        items = []
        for i, (prompt, lang, name, key) in enumerate(zip(text, language, voice_id, seed, strict=True)):
            if not prompt.strip() or lang.lower().split("-")[0] != "en" or name not in VALID_VOICE_IDS:
                raise ValueError("Inflect requires English text and the default voice")
            for j, chunk in enumerate(_chunks(prompt)):
                items.append((i, chunk, key + j))

        if self._model is None:
            self._load()
        sequences = self.tokenize([c for _, c, _ in items])
        with gpu_inference_guard(self._device), autocast_ctx(self._device, self._dtype):
            waves = [None] * len(items)
            for batch in packs([len(seq) for seq in sequences], max_rows=32, budget=2400):
                result = self._model.synthesize(
                    [sequences[i] for i in batch],
                    [items[i][2] for i in batch],
                    self.speed,
                    self.variation,
                )
                for i, wave in zip(batch, result, strict=True):
                    waves[i] = wave
        parts = [[] for _ in text]
        pauses = {"?": 0.28, "!": 0.24, ".": 0.22, ";": 0.16, ":": 0.13, ",": 0.09}
        for j, ((i, _, _), wave) in enumerate(zip(items, waves, strict=True)):
            if parts[i]:
                seconds = pauses.get(items[j - 1][1][-1], 0.08)
                parts[i].append(np.zeros(round(seconds * self._sample_rate), dtype=np.float32))
            parts[i].append(_fade(wave, self._sample_rate))
        return [encode_wav_bytes(np.concatenate(pieces), self._sample_rate) for pieces in parts]


class InflectSynthesis(Synthesis):
    def __init__(self):
        super().__init__(Inflect)

    def __call__(
        self,
        weights: list[Path],
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        return self.render(
            weights,
            text=text,
            language=language,
            voice_id=voice_id,
            seed=seed,
        )
