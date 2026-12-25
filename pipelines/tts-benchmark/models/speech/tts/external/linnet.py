"""LinnetTTS: VoxRT's 41.4M-parameter model (a 31.5M flow language model and a 9.9M codec
decoder) in a compiled Rust runtime on the CPU. English only (no Polish); code Apache 2.0,
weights under the Linnet Weights License. It does not clone voices (`voice_id` is
`linnet-en-f1` or `linnet-en-m1`).
"""

from __future__ import annotations

from collections import OrderedDict
from pathlib import Path
from typing import Literal

from ....audio.wav import encode_wav_bytes
from ....common.runtime import GenerationLimitError
from ..inference import single_only

WEIGHTS = "linnet-en-35m.fp16.safetensors"
_MAX_VOICE_CACHE = 64

LinnetPrecision = Literal["fp16"]


class Linnet:
    """Stateful LinnetTTS op: loads compiled Rust runtime weights once from `model_dir`."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: LinnetPrecision = "fp16",
        temp: float = 0.3,
        cfg: float = 2.0,
        max_frames: int = 600,
        default_voice: str = "linnet-en-f1",
        threads: int = 1,
    ) -> None:
        if precision != "fp16":
            raise ValueError(
                f"LinnetTTS compiled Rust runtime only supports precision='fp16', got {precision!r}"
            )
        if temp < 0:
            raise ValueError(f"LinnetTTS temp must be >= 0, got {temp!r}")
        if cfg < 0:
            raise ValueError(f"LinnetTTS cfg must be >= 0, got {cfg!r}")
        if max_frames <= 0:
            raise ValueError(f"LinnetTTS max_frames must be positive, got {max_frames!r}")
        if threads < 0:
            raise ValueError(f"LinnetTTS threads must be >= 0, got {threads!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: LinnetPrecision = precision
        self.temp = float(temp)
        self.cfg = float(cfg)
        self.max_frames = int(max_frames)
        self.default_voice = default_voice
        self.threads = int(threads)
        self._model = None
        self._voices: OrderedDict[str, object] = OrderedDict()

    def _load(self) -> None:
        from linnet_tts import Model

        weights = self.checkpoint if self.checkpoint is not None else self.model_dir / WEIGHTS
        tokenizer = self.model_dir / "tokenizer.model"
        if not weights.is_file():
            raise FileNotFoundError(f"LinnetTTS weights not found at {weights}")
        if not tokenizer.is_file():
            raise FileNotFoundError(f"LinnetTTS tokenizer not found at {tokenizer}")
        model = Model(str(weights), str(tokenizer))
        model.set_threads(self.threads)
        self._model = model

    def _voice(self, name: str):
        cached = self._voices.get(name)
        if cached is not None:
            self._voices.move_to_end(name)
            return cached
        if not name or Path(name).name != name or name == "..":
            raise ValueError(f"Invalid LinnetTTS voice name {name!r}")
        folder = self.model_dir.resolve() / "voices"
        voice_path = (folder / f"{name}.npy").resolve()
        if voice_path.parent != folder:
            raise ValueError(f"LinnetTTS voice {name!r} resolves outside the voices directory")
        if not voice_path.is_file():
            raise FileNotFoundError(f"LinnetTTS voice file not found at {voice_path}")
        if self._model is None:
            self._load()
        assert self._model is not None
        loaded = self._model.load_voice(str(voice_path))
        self._voices[name] = loaded
        if len(self._voices) > _MAX_VOICE_CACHE:
            self._voices.popitem(last=False)
        return loaded

    def __call__(
        self,
        text: list[str],
        language: list[str],
        voice_id: list[str | None],
        seed: list[int],
    ) -> list[bytes]:
        single_only("linnet", text, language, voice_id, seed)
        if not text:
            return []
        import numpy as np

        if language[0].lower().split("-", 1)[0] != "en":
            raise ValueError(f"LinnetTTS only supports English, not {language[0]!r}")
        voice = self._voice(voice_id[0] or self.default_voice)
        assert self._model is not None
        session = self._model.session(
            voice,
            seed=int(seed[0]),
            temp=self.temp,
            cfg=self.cfg,
            max_frames=self.max_frames,
            threads=self.threads,
        ).prime(text[0])
        chunks = list(session)
        if session.frames >= self.max_frames:
            raise GenerationLimitError("LinnetTTS reached its generation limit")
        samples = np.concatenate(chunks) if chunks else np.empty(0, dtype=np.float32)
        return [encode_wav_bytes(samples, int(self._model.sample_rate))]
