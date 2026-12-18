"""Pitch, energy and speech intervals of waveforms or audio files, tracked in batches on the device.

Three tracks per recording, on 24 kHz audio:

- F0 in Hz every 12.5 ms from the JDC pitch network of StyleTTS2 (Kum et al. 2019, as trained by
  Li et al.; MIT), NaN where the frame is unvoiced (at or below 50 Hz);
- energy in dB every 12.5 ms: the RMS of 50 ms frames;
- speech intervals: `librosa.effects.split(top_db=35, frame_length=1536, hop_length=240)`.

A batch is one padded tensor per group of similar lengths. Every convolution of the network reads
zeros past an item's last frame, as it does at the end of an unpadded item, and the BiLSTM reads each
item reversed within its own length, so padding changes no item's result. A recording longer than `window_s` is
tracked in windows of that length with `context_s` of real audio on both sides; the network has no
long-form method of its own. Energy and speech intervals of a windowed recording are those of the
whole recording; F0 near a window edge differs from a whole-recording pass by what the BiLSTM
carries across `context_s`.
"""

import hashlib
import math
import tempfile
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import torch
from torch import nn
from torch.nn import functional as F

from .arrays import checked
from .waveforms import Resampler, Waveform, cpu_quota, open_source

RATE, HOP, WINDOW, N_FFT, F0_MIN = 24000, 300, 1200, 2048, 50.0
SPLIT_HOP, SPLIT_FRAME, SPLIT_DB = 240, 1536, 35
# Window edges fall on a frame of both hops.
STEP = 1200


@dataclass(frozen=True)
class SignalConfig:
    device: str = "cuda"
    pitch_commit: str = "5cedc71c333f8d8b8551ca59378bdcc7af4c9529"
    pitch_sha256: str = "54dc94364b97e18ac1dfa6287714ed121248cfaac4cfd39d061c6e0a089ef169"
    # Padded audio per device call.
    batch_seconds: float = 1200.0
    window_s: float = 90.0
    context_s: float = 2.0


@dataclass
class Signal:
    """Frame tracks with NaN for unvoiced F0 and speech intervals in seconds."""

    status: str
    hop_s: float | None = None
    f0_hz: np.ndarray | None = None
    energy_db: np.ndarray | None = None
    speech: np.ndarray | None = None
    error: str | None = None


class Residual(nn.Module):
    def __init__(self, inputs, outputs):
        super().__init__()
        self.pre_conv = nn.Sequential(nn.BatchNorm2d(inputs), nn.LeakyReLU(0.01), nn.MaxPool2d((1, 2)))
        self.conv = nn.Sequential(
            nn.Conv2d(inputs, outputs, 3, padding=1, bias=False),
            nn.BatchNorm2d(outputs),
            nn.LeakyReLU(0.01),
            nn.Conv2d(outputs, outputs, 3, padding=1, bias=False),
        )
        self.conv1by1 = nn.Conv2d(inputs, outputs, 1, bias=False)


class Pitch(nn.Module):
    """JDCNet's regression branch, under the checkpoint's parameter names."""

    def __init__(self):
        super().__init__()
        self.conv_block = nn.Sequential(
            nn.Conv2d(1, 64, 3, padding=1, bias=False),
            nn.BatchNorm2d(64),
            nn.LeakyReLU(0.01),
            nn.Conv2d(64, 64, 3, padding=1, bias=False),
        )
        self.res_block1, self.res_block2, self.res_block3 = (
            Residual(64, 128),
            Residual(128, 192),
            Residual(192, 256),
        )
        self.pool_block = nn.Sequential(nn.BatchNorm2d(256), nn.LeakyReLU(0.01), nn.MaxPool2d((1, 4)))
        self.bilstm_classifier = nn.LSTM(512, 256, batch_first=True, bidirectional=True)
        self.classifier = nn.Linear(512, 1)

    def forward(self, mel, lengths: list[int]):
        """mel (batch, frames, 80) -> F0 in Hz (batch, frames), undefined past an item's length."""
        frames = mel.shape[1]
        padded = min(lengths) < frames
        if padded:
            inside = (
                torch.arange(frames, device=mel.device) < torch.tensor(lengths, device=mel.device)[:, None]
            )
            inside = inside[:, None, :, None].to(mel.dtype)

        def hide(x):
            return x * inside if padded else x

        x = self.conv_block[0](hide(mel[:, None]))
        x = self.conv_block[3](hide(self.conv_block[2](self.conv_block[1](x))))
        for block in (self.res_block1, self.res_block2, self.res_block3):
            pooled = hide(block.pre_conv(x))
            x = block.conv[3](hide(block.conv[2](block.conv[1](block.conv[0](pooled))))) + block.conv1by1(
                pooled
            )
        x = self.pool_block(x).permute(0, 2, 1, 3).flatten(2)
        return self.classifier(self.recur(x, lengths)).abs()[..., 0]

    def recur(self, x, lengths: list[int]):
        """The BiLSTM's output (batch, frames, 512) of x (batch, frames, 512), each item its first `lengths`."""
        # Each item reversed within its own length, so both directions read padding only after it.
        steps = torch.arange(x.shape[1], device=x.device)
        length = torch.tensor(lengths, device=x.device)[:, None]
        reverse = torch.where(steps < length, length - 1 - steps, steps)[..., None]
        x, _ = self.both_directions(torch.cat([x, x.gather(1, reverse.expand_as(x))], 2))
        hidden = x.shape[2] // 2
        return torch.cat(
            [
                x[..., :hidden],
                x[..., hidden:].gather(1, reverse.expand(-1, -1, hidden)),
            ],
            2,
        )

    def fuse(self):
        """Replace the BiLSTM by one LSTM of both directions with block-diagonal weights.

        cuDNN runs the two directions of a BiLSTM one after the other, a step at a time; one LSTM of
        twice the width takes the time of one direction.
        """
        lstm, size = self.bilstm_classifier, self.bilstm_classifier.hidden_size
        both = nn.LSTM(2 * lstm.input_size, 2 * size, batch_first=True)
        with torch.no_grad():
            for name in ("weight_ih_l0", "weight_hh_l0", "bias_ih_l0", "bias_hh_l0"):
                target = getattr(both, name)
                target.zero_()
                for side, suffix in enumerate(("", "_reverse")):
                    source = getattr(lstm, name + suffix)
                    for gate in range(4):
                        rows = slice(
                            gate * 2 * size + side * size,
                            gate * 2 * size + (side + 1) * size,
                        )
                        values = source[gate * size : (gate + 1) * size]
                        if values.dim() == 1:
                            target[rows] = values
                        else:
                            width = values.shape[1]
                            target[rows, side * width : (side + 1) * width] = values
        self.both_directions = both
        del self.bilstm_classifier


def checkpoint(config: SignalConfig) -> Path:
    target = Path.home() / ".cache" / "speech-scoring" / (config.pitch_sha256 + ".t7")
    if not target.is_file():
        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as stream:
            temporary = Path(stream.name)
        try:
            urllib.request.urlretrieve(
                f"https://github.com/yl4579/StyleTTS2/raw/{config.pitch_commit}/Utils/JDC/bst.t7",
                temporary,
            )
            if hashlib.sha256(temporary.read_bytes()).hexdigest() != config.pitch_sha256:
                raise ValueError("JDC checkpoint hash differs")
            temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)
    return target


def take(audio, origin, total, start, count: int, reflect: bool):
    """Samples [start, start + count) of each recording, reflected or zero outside [0, total).

    Row i of `audio` holds its recording's samples from `origin[i]` on; it must hold every sample
    the range and its reflection reach.
    """
    index = start[:, None] + torch.arange(count, device=audio.device)
    if reflect:
        index = index.abs()
        index = torch.where(index >= total[:, None], 2 * (total[:, None] - 1) - index, index)
    local = (index - origin[:, None]).clamp(0, audio.shape[1] - 1)
    if reflect:
        return audio.gather(1, local)
    return audio.gather(1, local) * ((index >= 0) & (index < total[:, None]))


def speech_intervals(power, counts, total, silent) -> list[np.ndarray]:
    """`librosa.effects.split` of each row from its frame powers: (intervals, 2) in seconds."""
    inside = torch.arange(power.shape[1], device=power.device) < counts[:, None]
    power = power.clamp_min(1e-10)
    peak = (power * inside).amax(1, keepdim=True).clamp_min(1e-10)
    loud = inside & (power > peak * 10 ** (-SPLIT_DB / 10)) & ~silent[:, None]
    loud = F.pad(loud, (1, 1))
    row, frame = (loud[:, 1:] != loud[:, :-1]).nonzero(as_tuple=True)
    samples = torch.minimum(frame * SPLIT_HOP, total[row])
    edges = (samples.double() / RATE).reshape(-1, 2).cpu().numpy()
    owner = row[::2].cpu().numpy()
    return np.split(edges, np.searchsorted(owner, np.arange(1, len(counts))))


class JDC:
    """Tracks of a batch of waveforms `(samples, rate)` or audio file paths: one `Signal` each, in order."""

    def __init__(self, device: str = "cpu"):
        config = SignalConfig(device=device)
        import torchaudio

        self.config = config
        self.device = torch.device(config.device)
        self.dtype = torch.float16 if self.device.type == "cuda" else torch.float32
        self.resampler = Resampler(RATE, config.device)
        self.pool = ThreadPoolExecutor(cpu_quota())
        self.taper = torch.hann_window(WINDOW, device=self.device)
        # StyleTTS2's mel bands, laid out for 16 kHz as the network was trained.
        bands = torchaudio.functional.melscale_fbanks(N_FFT // 2 + 1, 0.0, 8000.0, 80, 16000)
        self.bands = bands.to(self.device)
        self.network = None

    def load(self):
        network = Pitch()
        state = torch.load(checkpoint(self.config), map_location="cpu", weights_only=True)["net"]
        network.load_state_dict({name: state[name] for name in network.state_dict()})
        network.fuse()
        self.network = network.to(self.device, self.dtype).eval()

    def __call__(self, audio: list[bytes]) -> list[tuple[float | None, list[float], list[float]]]:
        return [
            (
                r.hop_s,
                [v if math.isfinite(v) else 0.0 for v in r.f0_hz.tolist()],
                r.energy_db.tolist(),
            )
            if r.status == "ok"
            else (None, [], [])
            for r in checked(audio, self.predict(audio))
        ]

    @torch.inference_mode()
    def predict(self, items: list[Waveform | str | Path]) -> list[Signal]:
        if self.network is None:
            self.load()
        output, sources = [None] * len(items), {}
        for i, source in enumerate(self.pool.map(open_source, items)):
            if isinstance(source, Exception):
                output[i] = Signal("error", error=str(source))
            elif self.resampler.frames(source) <= N_FFT // 2:
                output[i] = Signal("skipped")
            else:
                sources[i] = source
        window = max(1, round(self.config.window_s * RATE / STEP)) * STEP
        batches, long = self.resampler.partition(sources, window, int(self.config.batch_seconds * RATE))
        for rows in batches:
            for i, result in zip(rows, self.whole([sources[i] for i in rows]), strict=True):
                output[i] = result
        for i in long:
            output[i] = self.windowed(sources[i], window)
        return output

    def whole(self, sources) -> list[Signal]:
        lengths = [self.resampler.frames(source) for source in sources]
        ranges = [(source, 0, length) for source, length in zip(sources, lengths, strict=True)]
        audio, total, failed = self.resampler(ranges, self.pool)
        zero = torch.zeros_like(total)
        frames, parts = total // HOP + 1, total // SPLIT_HOP + 1
        f0, energy, power = self.tracks(audio, zero, total, zero, frames.tolist(), zero, int(parts.max()))
        speech = speech_intervals(power, parts, total, audio.abs().amax(1) < 1e-5)
        tracks = torch.stack([f0, energy]).cpu().numpy()
        return [
            Signal("error", error=failed[i])
            if i in failed
            else Signal(
                "ok",
                HOP / RATE,
                tracks[0, i, :n].copy(),
                tracks[1, i, :n].copy(),
                speech[i],
            )
            for i, n in enumerate(frames.tolist())
        ]

    def windowed(self, source, window: int) -> Signal:
        total = self.resampler.frames(source)
        frames, parts = total // HOP + 1, total // SPLIT_HOP + 1
        size, part, context = (
            window // HOP,
            window // SPLIT_HOP,
            round(self.config.context_s * RATE / HOP),
        )
        count = total // window + 1
        per = max(1, int(self.config.batch_seconds * RATE) // (window + 2 * context * HOP))
        length = torch.tensor([total], device=self.device)
        f0, energy, power, peak = [], [], [], 0.0
        for start in range(0, count, per):
            windows = range(start, min(count, start + per))
            first = [max(0, k * size - context) for k in windows]
            counts = [min(frames, (k + 1) * size + context) - a for k, a in zip(windows, first, strict=True)]
            split = [k * part for k in windows]
            # Each block also holds what a reflection at either end of the recording reads.
            low = [
                max(
                    0,
                    min(
                        a * HOP - N_FFT // 2,
                        b * SPLIT_HOP - SPLIT_FRAME // 2,
                        total - N_FFT // 2 - 1,
                    ),
                )
                for a, b in zip(first, split, strict=True)
            ]
            high = [
                min(
                    total,
                    max(
                        (a + n) * HOP + N_FFT // 2,
                        (b + part) * SPLIT_HOP + SPLIT_FRAME // 2,
                    ),
                )
                for a, n, b in zip(first, counts, split, strict=True)
            ]
            ranges = [(source, a, b) for a, b in zip(low, high, strict=True)]
            audio, _, failed = self.resampler(ranges, self.pool)
            if failed:
                return Signal("error", error=next(iter(failed.values())))
            peak = max(peak, float(audio.abs().max()))
            origin, first, split = (
                torch.tensor(values, device=self.device) for values in (low, first, split)
            )
            pitch, level, loud = self.tracks(
                audio, origin, length.expand(len(low)), first, counts, split, part
            )
            for row, (k, a) in enumerate(zip(windows, first.tolist(), strict=True)):
                keep = slice(k * size - a, k * size - a + min(size, frames - k * size))
                f0.append(pitch[row, keep])
                energy.append(level[row, keep])
                power.append(loud[row, : min(part, parts - k * part)])
        silent = torch.tensor([peak < 1e-5], device=self.device)
        speech = speech_intervals(
            torch.cat(power)[None],
            torch.tensor([parts], device=self.device),
            length,
            silent,
        )
        tracks = torch.stack([torch.cat(f0), torch.cat(energy)]).cpu().numpy()
        return Signal("ok", HOP / RATE, tracks[0], tracks[1], speech[0])

    def mel(self, audio):
        """StyleTTS2's log-mel of audio already padded by half the FFT: (batch, frames, 80)."""
        spectrum = torch.stft(audio, N_FFT, HOP, WINDOW, self.taper, center=False, return_complex=True)
        power = torch.view_as_real(spectrum).square().sum(-1)
        return (torch.log(power.transpose(1, 2) @ self.bands + 1e-5) + 4) / 4

    def tracks(self, audio, origin, total, first, counts: list[int], split, parts: int):
        """F0 and energy of frames [first, first + counts) and powers of `parts` split frames from `split`."""
        most = max(counts)
        padded = take(
            audio,
            origin,
            total,
            first * HOP - N_FFT // 2,
            (most - 1) * HOP + N_FFT,
            reflect=True,
        )
        f0 = self.network(self.mel(padded).to(self.dtype), counts).float()
        f0 = torch.where(f0 > F0_MIN, f0, torch.nan)
        edge = (N_FFT - WINDOW) // 2
        square = padded[:, None, edge : edge + (most - 1) * HOP + WINDOW].square()
        energy = 20 * torch.log10(F.avg_pool1d(square, WINDOW, HOP)[:, 0].sqrt().clamp_min(1e-6))
        loud = take(
            audio,
            origin,
            total,
            split * SPLIT_HOP - SPLIT_FRAME // 2,
            (parts - 1) * SPLIT_HOP + SPLIT_FRAME,
            reflect=False,
        )
        return (
            f0,
            energy,
            F.avg_pool1d(loud.square()[:, None], SPLIT_FRAME, SPLIT_HOP)[:, 0],
        )
