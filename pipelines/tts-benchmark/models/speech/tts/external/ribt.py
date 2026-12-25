"""ribt: Municipal Robotics' Rust voice distilled from Kokoro `af_heart`, 54M parameters
(18.65M acoustic + 21.88M one-step flow + 13.5M Vocos), 24 kHz, English only (no Polish),
MIT.

Speaks its published voice or pools a speaker vector from a reference recording (no transcript
used) by invoking the compiled Rust `ribt-tts` binary. The CLI has a process-wide seed. Accept
one utterance until independent batched sampling is available.
"""

from __future__ import annotations

import subprocess
import tempfile
from pathlib import Path
from typing import Literal

from ....audio.wav import decode_wav_bytes, encode_wav_bytes
from ..inference import single_only

WEIGHTS = "acoustic.safetensors"
SAMPLE_RATE = 24000
RibtPrecision = Literal["fp32"]


class DeviceError(RuntimeError):
    """`ribt-tts` lost the GPU."""


class Ribt:
    """Stateful ribt-tts op invoking the Rust `ribt-tts` binary over local model files."""

    def __init__(
        self,
        model_dir: Path,
        checkpoint: Path | None = None,
        precision: RibtPrecision = "fp32",
        nfe: int = 1,
        shortcut: bool = True,
        temp: float = 0.3,
        pitch: float = 1.0,
        accent: str = "minnesota",
    ) -> None:
        if precision != "fp32":
            raise ValueError(
                f"ribt-tts is a compiled float32 Rust binary and does not support precision {precision!r}; "
                "expected 'fp32'"
            )
        if nfe < 1:
            raise ValueError(f"nfe must be >= 1, got {nfe!r}")
        if temp < 0:
            raise ValueError(f"temp must be >= 0, got {temp!r}")

        self.model_dir = Path(model_dir)
        self.checkpoint = Path(checkpoint) if checkpoint is not None else None
        self.precision: RibtPrecision = precision
        self.nfe = int(nfe)
        self.shortcut = bool(shortcut)
        self.temp = float(temp)
        self.pitch = float(pitch)
        self.accent = accent

    def _base_command(self) -> list[str]:
        if not self.model_dir.is_dir():
            raise FileNotFoundError(f"ribt model directory not found: {self.model_dir}")
        ckpt_path = self.checkpoint if self.checkpoint is not None else self.model_dir / WEIGHTS
        flow_path = self.model_dir / "flow.safetensors"
        voc_path = self.model_dir / "vocoder.safetensors"
        for required in (ckpt_path, flow_path, voc_path):
            if not required.is_file():
                raise FileNotFoundError(f"ribt required file not found: {required}")

        ckpt_arg = str(self.checkpoint) if self.checkpoint is not None else WEIGHTS
        command = [
            "ribt-tts",
            "synth",
            "--run",
            str(self.model_dir),
            "--ckpt",
            ckpt_arg,
            "--flow",
            str(flow_path),
            "--voc",
            str(voc_path),
            "--nfe",
            str(self.nfe),
            "--temp",
            str(self.temp),
            "--pitch",
            str(self.pitch),
            "--accent",
            self.accent,
        ]
        if self.shortcut:
            command.append("--shortcut")
        return command

    def __call__(
        self,
        text: list[str],
        language: list[str],
        reference_audio: list[bytes | None],
        seed: list[int],
    ) -> list[bytes]:
        single_only("ribt", text, language, reference_audio, seed)
        if not text:
            return []
        if language[0] != "en":
            raise ValueError(f"ribt speaks English only, not {language[0]!r}")

        command = self._base_command()
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            if reference_audio[0] is None:
                reference = self.model_dir / "ref.wav"
                if not reference.is_file():
                    raise FileNotFoundError(f"ribt required file not found: {reference}")
            else:
                reference = root / "ref.wav"
                samples, _ = decode_wav_bytes(reference_audio[0], rate=SAMPLE_RATE)
                reference.write_bytes(encode_wav_bytes(samples, SAMPLE_RATE))

            # The CLI names each WAV after its line key and the reference filename stem.
            clean_text = " ".join(text[0].replace("\t", " ").splitlines())
            request = root / "request.tsv"
            request.write_text(f"speech\t{clean_text}\t{reference}\n", encoding="utf-8")
            output = root / "out"
            output.mkdir()
            done = subprocess.run(
                [*command, "--seed", str(seed[0]), "--lines", str(request), "--out-dir", str(output)],
                check=False,
                capture_output=True,
                text=True,
            )
            if done.returncode:
                failure = DeviceError if "CUDA_ERROR" in done.stderr else RuntimeError
                raise failure(f"ribt-tts exit {done.returncode}: {done.stderr.strip()[-400:]}")
            wav = output / "speech_ref.wav"
            if not wav.is_file():
                raise RuntimeError(f"ribt-tts did not produce expected output {wav.name}")
            samples, sample_rate = decode_wav_bytes(wav)
            return [encode_wav_bytes(samples, sample_rate)]
