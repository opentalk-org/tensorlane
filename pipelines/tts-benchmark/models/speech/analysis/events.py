"""Audio-event scores (AudioSet labels of an Audio Spectrogram Transformer) for batches of audio.

Everything after reading the samples runs on the device for a batch of windows: resampling to
16 kHz, the Kaldi filterbank features of the model's feature extractor, and the model in half
precision.

The model has no long-form method: it scores one clip of up to 10.24 s. Every recording is scored
in windows of `window_s` every `hop_s`, the last one ending at the end of the recording, and its
aggregate is each label's highest score over the windows. A recording of any length costs the
memory of `batch_windows` windows.
"""

import itertools
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from .assets import hub
from .arrays import checked, save
from .waveforms import Resampler, Waveform, cpu_quota, open_source

FRAME, SHIFT, FFT = 400, 160, 512


@dataclass(frozen=True)
class EventsConfig:
    device: str = "cuda"
    model: str = "MIT/ast-finetuned-audioset-10-10-0.4593"
    revision: str = "f826b80d28226b62986cc218e5cec390b1096902"
    # Labels to return, in the model's order; None is all of them.
    labels: frozenset[str] | None = None
    # AST's own input length (AudioSet clips): a take of up to 10.24 s is one window.
    window_s: float = 10.24
    hop_s: float = 5.12
    # Windows per pass of the model. Each costs the same: the model pads every window to 10.24 s.
    batch_windows: int = 64


@dataclass
class EventsResult:
    """Per-window scores indexed by time and label, with the maximum for each label."""

    status: str
    labels: tuple[str, ...] = ()
    starts_s: np.ndarray | None = None
    ends_s: np.ndarray | None = None
    scores: np.ndarray | None = None
    # Each label's highest score over the windows.
    peaks: np.ndarray | None = None
    error: str | None = None


def mel_filters(bins: int, rate: int):
    """`torchaudio.compliance.kaldi.get_mel_banks(bins, FFT, rate, 20, 0)`: bins x (FFT // 2 + 1)."""
    import torch

    def mel(hz):
        return 1127.0 * torch.log(1.0 + hz / 700.0)

    low, high = mel(torch.tensor(20.0)), mel(torch.tensor(rate / 2))
    step = (high - low) / (bins + 1)
    left = low + torch.arange(bins)[:, None] * step
    points = mel(rate / FFT * torch.arange(FFT // 2))[None, :]
    weights = torch.minimum((points - left) / step, (left + 2 * step - points) / step).clamp(min=0)
    return torch.nn.functional.pad(weights, (0, 1))


class AudioSet:
    """Audio-event scores for a batch of waveforms `(mono float32 samples, rate)` or audio file paths."""

    def __init__(self, device: str = "cpu"):
        config = EventsConfig(device=device)
        import torch
        from transformers import ASTFeatureExtractor, ASTForAudioClassification

        self.config = config
        front = ASTFeatureExtractor.from_pretrained(config.model, revision=config.revision, **hub())
        self.rate, self.frames = front.sampling_rate, front.max_length
        self.mean, self.scale = front.mean, front.std * 2
        self.model = (
            ASTForAudioClassification.from_pretrained(
                config.model,
                revision=config.revision, **hub(),
                dtype=torch.float16 if config.device.startswith("cuda") else torch.float32,
            )
            .to(config.device)
            .eval()
        )
        names = {int(i): name for i, name in self.model.config.id2label.items()}
        wanted = set(names.values()) if config.labels is None else config.labels
        if missing := wanted - set(names.values()):
            raise ValueError(f"Audio-event model has no label {sorted(missing)}")
        ids = sorted(i for i, name in names.items() if name in wanted)
        self.labels = tuple(names[i] for i in ids)
        self.ids = torch.tensor(ids, device=config.device)
        self.window, self.hop = (
            int(config.window_s * self.rate),
            int(config.hop_s * self.rate),
        )
        if not (FRAME <= self.window <= (self.frames - 1) * SHIFT + FRAME and self.hop >= 1):
            raise ValueError(f"window_s must be between 0.025 and {self.frames / 100} s, hop_s positive")
        if config.batch_windows < 1:
            raise ValueError("batch_windows must be at least 1")
        self.taper = torch.hann_window(FRAME, periodic=False, device=config.device)
        self.filters = mel_filters(front.num_mel_bins, self.rate).to(config.device)
        self.resampler = Resampler(self.rate, config.device)
        self.pool = ThreadPoolExecutor(cpu_quota())

    def __call__(self, audio: list[bytes]) -> list[tuple[list[str], list[float], bytes]]:
        return [
            (list(r.labels), r.peaks.tolist(), save(r.scores)) if r.status == "ok" else ([], [], b"")
            for r in checked(audio, self.predict(audio))
        ]

    def predict(self, batch: list[Waveform | str | Path]) -> list[EventsResult]:
        import torch

        results = [EventsResult("skipped") for _ in batch]
        sources, windows = [], []
        for item, source in enumerate(self.pool.map(open_source, batch)):
            sources.append(source)
            if isinstance(source, Exception):
                results[item] = EventsResult("error", error=str(source))
                continue
            frames = self.resampler.frames(source)
            if frames < FRAME:
                continue
            starts = list(range(0, max(1, frames - self.window + 1), self.hop))
            if starts[-1] != max(0, frames - self.window):
                starts.append(frames - self.window)
            windows += [(item, start, min(frames, start + self.window)) for start in starts]
        # Consecutive windows of one item are read as one span and cut on the device.
        runs, size = [], self.config.batch_windows
        for _, group in itertools.groupby(windows, key=lambda window: window[0]):
            group = list(group)
            runs += [group[i : i + size] for i in range(0, len(group), size)]
        scored, first = {}, 0
        while first < len(runs):
            last, count = first, 0
            while last < len(runs) and count + len(runs[last]) <= size:
                count += len(runs[last])
                last += 1
            passes, first = runs[first:last], last
            group = [window for run in passes for window in run]
            rows = [row for row, run in enumerate(passes) for _ in run]
            with torch.inference_mode():
                spans, _, failed = self.resampler(
                    [(sources[run[0][0]], run[0][1], run[-1][2]) for run in passes],
                    self.pool,
                )
                span = torch.tensor(rows, device=spans.device)
                offset = torch.tensor([start - run[0][1] for run in passes for _, start, _ in run])
                lengths = torch.tensor([stop - start for _, start, stop in group])
                offset, lengths = offset.to(spans.device), lengths.to(spans.device)
                steps = torch.arange(self.window, device=spans.device)
                index = (offset[:, None] + steps).clamp(max=spans.shape[1] - 1)
                samples = spans[span[:, None], index] * (steps < lengths[:, None])
                scores = self.score(samples, lengths).cpu().numpy()
            for row, (item, start, stop), values in zip(rows, group, scores, strict=True):
                if row in failed:
                    results[item] = EventsResult("error", error=failed[row])
                else:
                    begin = start / self.rate
                    scored.setdefault(item, []).append((begin, begin + (stop - start) / self.rate, values))
        for item, parts in scored.items():
            if results[item].status == "error":
                continue
            starts, ends, scores = zip(*parts, strict=True)
            scores = np.stack(scores)
            results[item] = EventsResult(
                "ok",
                self.labels,
                np.array(starts),
                np.array(ends),
                scores,
                scores.max(axis=0),
            )
        return results

    def features(self, samples, lengths):
        """The feature extractor's normalized log-mel frames of zero-padded windows: windows x frames x bins."""
        import torch

        frames = samples.unfold(1, FRAME, SHIFT)
        frames = frames - frames.mean(dim=2, keepdim=True)
        frames = frames - 0.97 * torch.cat([frames[:, :, :1], frames[:, :, :-1]], dim=2)
        power = torch.view_as_real(torch.fft.rfft(frames * self.taper, n=FFT)).square().sum(dim=-1)
        mel = (power @ self.filters.T).clamp(min=torch.finfo(torch.float32).eps).log()
        # The extractor pads the frames after a clip's own with zeros, before it normalizes.
        own = (
            torch.arange(mel.shape[1], device=mel.device)[None, :] < (1 + (lengths - FRAME) // SHIFT)[:, None]
        )
        mel = torch.nn.functional.pad(mel * own[:, :, None], (0, 0, 0, self.frames - mel.shape[1]))
        return (mel - self.mean) / self.scale

    def score(self, samples, lengths):
        """Windows x labels sigmoid scores of zero-padded samples at the model's rate and their lengths."""
        features = self.features(samples, lengths).to(self.model.dtype)
        return self.model(input_values=features).logits[:, self.ids].sigmoid().float()
