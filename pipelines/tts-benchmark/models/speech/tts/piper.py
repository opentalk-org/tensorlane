"""Piper: VITS voices exported to ONNX (one ~63 MB model per voice), 35 languages including
English and Polish, fixed voices without cloning.

Caches `onnxruntime.InferenceSession` and `PiperVoice` per voice code in a bounded LRU
(`max_sessions`), batches sentences sharing a voice session in `(B, T)` ONNX
forward passes sorted by phoneme length, and loads weights/configs directly from
`model_dir` with zero runtime downloads or `/tmp` I/O.
"""

from __future__ import annotations

import json
from collections import OrderedDict
from pathlib import Path

from ...audio.wav import encode_wav_bytes
from ...common.batching import packs
from ...common.synthesis import Synthesis
from .piper_graph import Session

DEFAULT_VOICES: dict[str, str] = {
    "pl": "pl_PL-gosia-medium",
    "en": "en_US-lessac-medium",
}


class Piper:
    """Voice-specific VITS batches with exact output lengths and a bounded session cache."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        length_scale: float | None = None,
        # Both zero for deterministic synthesis. None enables the voice's seeded noise settings.
        noise_scale: float | None = 0.0,
        noise_w_scale: float | None = 0.0,
        intra_op_threads: int = 0,
        inter_op_threads: int = 0,
        max_sessions: int = 8,
    ) -> None:
        if max_sessions < 1:
            raise ValueError("max_sessions must be positive")
        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.length_scale = length_scale
        self.noise_scale = noise_scale
        self.noise_w_scale = noise_w_scale
        self.intra_op_threads = intra_op_threads
        self.inter_op_threads = inter_op_threads
        self.max_sessions = max_sessions
        self._sessions: OrderedDict[str, object] = OrderedDict()
        self._providers: list[str] | None = None
        self._checkpoint_voice: str | None = None

    def _resolve_voice_paths(self, code: str) -> tuple[Path, Path]:
        parts = code.split("-")
        if (
            "/" in code
            or "\\" in code
            or any(part in (".", "..") for part in [*parts, parts[0].split("_")[0]])
        ):
            raise ValueError("Invalid Piper voice code")
        if len(parts) == 3:
            locale, name, quality = parts
            folder = self.model_dir / locale.split("_")[0] / locale / name / quality
            config_path = folder / f"{code}.onnx.json"
            weights_path = self.checkpoint if self.checkpoint is not None else folder / f"{code}.onnx"
            if config_path.is_file():
                if not weights_path.is_file():
                    raise FileNotFoundError(f"Piper voice weights not found: {weights_path}")
                return weights_path, config_path

        flat_config = self.model_dir / f"{code}.onnx.json"
        flat_weights = self.checkpoint if self.checkpoint is not None else self.model_dir / f"{code}.onnx"
        if not flat_config.is_file():
            raise FileNotFoundError(f"Piper voice config not found for {code!r} in {self.model_dir}")
        if not flat_weights.is_file():
            raise FileNotFoundError(f"Piper voice weights not found: {flat_weights}")
        return flat_weights, flat_config

    def _get_providers(self) -> list[str]:
        if self._providers is None:
            import onnxruntime

            available = onnxruntime.get_available_providers()
            if "CUDAExecutionProvider" in available:
                if hasattr(onnxruntime, "preload_dlls"):
                    onnxruntime.preload_dlls(cuda=True, cudnn=True)
                self._providers = ["CUDAExecutionProvider", "CPUExecutionProvider"]
            else:
                self._providers = ["CPUExecutionProvider"]
        return self._providers

    def _get_voice(self, code: str):
        if self.checkpoint is not None:
            if self._checkpoint_voice is None:
                self._checkpoint_voice = code
            elif self._checkpoint_voice != code:
                raise ValueError(
                    f"Cannot share single checkpoint {self.checkpoint} across multiple voices "
                    f"({self._checkpoint_voice!r} and {code!r})"
                )

        cached = self._sessions.get(code)
        if cached is not None:
            self._sessions.move_to_end(code)
            return cached

        import onnxruntime
        from piper import PiperConfig, PiperVoice

        weights_path, config_path = self._resolve_voice_paths(code)
        config = PiperConfig.from_dict(json.loads(config_path.read_text(encoding="utf-8")))
        options = onnxruntime.SessionOptions()
        options.intra_op_num_threads = self.intra_op_threads
        options.inter_op_num_threads = self.inter_op_threads
        session = Session(
            weights_path,
            options,
            self._get_providers(),
            stochastic=self.noise_scale != 0.0 or self.noise_w_scale != 0.0,
        )
        voice = PiperVoice(session=session, config=config)
        self._sessions[code] = voice
        if len(self._sessions) > self.max_sessions:
            self._sessions.popitem(last=False)
        return voice

    def _run_voice_batch(
        self, voice, sentences: list[list[int]], seeds: list[tuple[int, int]]
    ) -> list[object]:
        """Require explicit output lengths on batched exports. Never infer endpoints from energy."""
        import numpy as np

        length_scale = (
            self.length_scale
            if self.length_scale is not None
            else float(getattr(voice.config, "length_scale", 1.0))
        )
        noise_scale = (
            self.noise_scale
            if self.noise_scale is not None
            else float(getattr(voice.config, "noise_scale", 0.667))
        )
        noise_w_scale = (
            self.noise_w_scale
            if self.noise_w_scale is not None
            else float(getattr(voice.config, "noise_w_scale", 0.8))
        )
        scales = np.array([noise_scale, length_scale, noise_w_scale], dtype=np.float32)
        multi_speaker = int(getattr(voice.config, "num_speakers", 1)) > 1

        # Bound B*T in addition to the number of rows.
        restored: list[object] = [None] * len(sentences)
        for indices in packs([len(ids) for ids in sentences], max_rows=16, budget=8192):
            batch_size = len(indices)
            lens = [len(sentences[i]) for i in indices]
            max_len = max(lens)
            input_ids = np.zeros((batch_size, max_len), dtype=np.int64)
            for b, orig_idx in enumerate(indices):
                seq = sentences[orig_idx]
                input_ids[b, : len(seq)] = seq
            input_lengths = np.asarray(lens, dtype=np.int64)
            ort_inputs: dict[str, object] = {
                "input": input_ids,
                "input_lengths": input_lengths,
                "scales": scales,
            }
            if multi_speaker:
                ort_inputs["sid"] = np.zeros((batch_size,), dtype=np.int64)

            audio, lengths = voice.session.run(ort_inputs, [seeds[i] for i in indices])
            audio = np.asarray(audio, dtype=np.float32)
            if audio.shape[0] != batch_size:
                raise ValueError("Piper dropped the batch dimension")
            audio = audio.reshape(batch_size, -1)
            lengths = np.asarray(lengths).reshape(-1).tolist()
            for row, (idx, size) in enumerate(zip(indices, lengths, strict=True)):
                if not isinstance(size, int) or not 0 < size <= audio.shape[1]:
                    raise ValueError("Invalid sample count from Piper export")
                restored[idx] = audio[row, :size]
        return restored

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        if not (len(text) == len(language) == len(voice_id) == len(seed)):
            raise ValueError("Input batch columns must have equal length")
        if not text:
            return []

        import numpy as np

        groups: dict[str, list[tuple[int, int, list[int]]]] = {}
        row_rates: list[int] = [0] * len(text)
        row_chunks: list[list[object]] = [[] for _ in text]

        for row_idx, (row_text, row_lang, row_voice) in enumerate(zip(text, language, voice_id, strict=True)):
            if row_voice is not None:
                code = row_voice
            else:
                lang_key = row_lang.lower().split("-", 1)[0]
                if lang_key not in DEFAULT_VOICES:
                    raise ValueError(
                        f"Piper has no default voice for language {row_lang!r}; pass voice_id explicitly"
                    )
                code = DEFAULT_VOICES[lang_key]
            voice = self._get_voice(code)
            row_rates[row_idx] = int(voice.config.sample_rate)
            for chunk, phonemes in enumerate(voice.phonemize(row_text)):
                ids = voice.phonemes_to_ids(phonemes)
                if ids:
                    groups.setdefault(code, []).append((row_idx, chunk, ids))

        for code, items in groups.items():
            voice = self._get_voice(code)
            wavs = self._run_voice_batch(
                voice,
                [ids for _, _, ids in items],
                [(seed[i], chunk) for i, chunk, _ in items],
            )
            for (row_idx, _, _), wav in zip(items, wavs, strict=True):
                row_chunks[row_idx].append(wav)

        return [
            encode_wav_bytes(
                np.concatenate(chunks) if chunks else np.empty(0, dtype=np.float32),
                row_rates[row_idx],
            )
            for row_idx, chunks in enumerate(row_chunks)
        ]


class PiperSynthesis(Synthesis):
    def __init__(self):
        super().__init__(lambda path: Piper(path, intra_op_threads=2))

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
