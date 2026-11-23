"""DNSMOS P.835 (signal, background, overall quality) of waveforms or audio files, many windows per
pass of the ONNX model.

As Microsoft's `dnsmos_local.py`: the model scores 9.01 s windows of 16 kHz audio every second; a
recording shorter than one window is repeated until it fills one; the raw outputs map to MOS through
the non-personalized polynomials. A recording's scores are the means over its windows.
"""

import hashlib
import ssl
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from .waveforms import Resampler, Waveform, cpu_quota, open_source

RATE = 16000
WINDOW, STEP = 144160, RATE
URL = "https://github.com/microsoft/DNS-Challenge/raw/master/DNSMOS/DNSMOS/sig_bak_ovr.onnx"
SHA256 = "269fbebdb513aa23cddfbb593542ecc540284a91849ac50516870e1ac78f6edd"
SIG = np.poly1d([-0.08397278, 1.22083953, 0.0052439])
BAK = np.poly1d([-0.13166888, 1.60915514, -0.39604546])
OVR = np.poly1d([-0.06766283, 1.11546468, 0.04602535])


@dataclass(frozen=True)
class DnsmosConfig:
    device: str = "cuda"
    cache: Path = Path.home() / ".cache" / "dnsmos"
    batch_windows: int = 16  # a 9 s window needs about 190 MB of GPU memory


@dataclass
class Dnsmos:
    """One recording's means and its per-window `(start_s, sig, bak, ovr)` rows."""

    status: str
    sig: float | None = None
    bak: float | None = None
    ovr: float | None = None
    windows: np.ndarray | None = None
    error: str | None = None


def checkpoint(cache: Path) -> Path:
    path = cache / f"{SHA256}.onnx"
    if not path.is_file():
        cache.mkdir(parents=True, exist_ok=True)
        import certifi

        context = ssl.create_default_context(cafile=certifi.where())
        data = urllib.request.urlopen(URL, timeout=60, context=context).read()
        if hashlib.sha256(data).hexdigest() != SHA256:
            raise ValueError("DNSMOS checkpoint does not match its SHA-256")
        temp = path.with_suffix(".tmp")
        temp.write_bytes(data)
        temp.replace(path)
    return path


class PredictDnsmos:
    def __init__(self, config: DnsmosConfig):
        import onnxruntime as ort

        self.config = config
        providers = (
            ["CUDAExecutionProvider", "CPUExecutionProvider"]
            if config.device.startswith("cuda")
            else ["CPUExecutionProvider"]
        )
        self.session = ort.InferenceSession(str(checkpoint(config.cache)), providers=providers)
        self.input = self.session.get_inputs()[0].name
        self.resampler = Resampler(RATE, "cpu")
        self.pool = ThreadPoolExecutor(cpu_quota())

    def __call__(self, items: list[Waveform | str | Path]) -> list[Dnsmos]:
        output, windows = [None] * len(items), []
        for i, source in enumerate(self.pool.map(open_source, items)):
            if isinstance(source, Exception):
                output[i] = Dnsmos("error", error=str(source))
                continue
            frames = self.resampler.frames(source)
            audio, _, failed = self.resampler([(source, 0, frames)], self.pool)
            if failed:
                output[i] = Dnsmos("error", error=failed[0])
                continue
            audio = audio[0].numpy()
            if len(audio) < WINDOW:
                audio = np.tile(audio, -(-WINDOW // len(audio)))
            count = int(len(audio) / RATE - WINDOW / RATE) + 1
            windows += [
                (i, s, audio[s * STEP : s * STEP + WINDOW])
                for s in range(count)
                if s * STEP + WINDOW <= len(audio)
            ]
        scores = {}
        for first in range(0, len(windows), self.config.batch_windows):
            part = windows[first : first + self.config.batch_windows]
            raw = self.session.run(None, {self.input: np.stack([w for _, _, w in part]).astype(np.float32)})[
                0
            ]
            for (i, s, _), (sig, bak, ovr) in zip(part, raw, strict=True):
                scores.setdefault(i, []).append((s * STEP / RATE, SIG(sig), BAK(bak), OVR(ovr)))
        for i, rows in scores.items():
            rows = np.array(rows, np.float32)
            output[i] = Dnsmos("ok", *(float(v) for v in rows[:, 1:].mean(0)), windows=rows)
        return output
