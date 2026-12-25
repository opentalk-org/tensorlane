"""UTMOSv2 naturalness MOS (1-5) for batches of audio, with the network called directly on the device.

UTMOSv2 (`fusion_stage3`, fold 0) never sees a whole clip. One pass scores one random 3 s cut through
wav2vec2-base, and two frames of four mel spectrograms (n_fft 4096, hop 32, windows of 4096, 2048,
1024 and 512 samples), each the blend of two random 1.4 s cuts with a Beta(0.4, 0.4) weight, through
four EfficientNetV2-S at 512 x 512. A clip shorter than a cut is repeated until it covers one. A score
is the mean of `repetitions` passes, so it is an estimate: its expected value is the one of
`utmosv2`'s `predict`, its draws are not.

The clip is scored whole, as `predict` does at upstream revision cc2700d: its
`remove_silent_section=True` is reset before the first clip is read, so no silence is removed.

Here the cuts are taken on the device from the whole batch, the spectrograms are computed there, and
every pass of every clip goes through the network together. All inputs of the network have a fixed
size, so no padding reaches it. The draws of a clip come from its seed and nothing else.

UTMOSv2 has no long-form method. A recording longer than `window_s` is cut into equal windows, each
scored as its own clip with its own draws, and its score is the mean of the windows weighted by
their length.
"""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

import numpy as np

from .assets import hub
from .arrays import checked
from .waveforms import Resampler, Waveform, cpu_quota, open_source

RATE = 16000
SSL_SAMPLES = 3 * RATE
SPEC_SAMPLES = int(1.4 * RATE)
N_FFT, HOP, N_MELS = 4096, 32, 512
WIN_LENGTHS = (4096, 2048, 1024, 512)
FRAMES = 2
IMAGE = 512
# The data domain the checkpoint is asked to predict for, of the 10 it was trained on: `predict`'s default.
DOMAINS, SARULAB = 10, 1
# Cuts whose spectrograms are computed at once: 701 frames of 4096 samples each, 23 MB with their spectrum.
STFT_CUTS = 64


@dataclass(frozen=True)
class MosConfig:
    device: str = "cuda"
    model: str = "sarulab-speech/UTMOSv2"
    revision: str = "506474f2b33dc77c234d668cc419be1861899cad"
    # A file of `model` at `revision`, or a local file.
    checkpoint: str = "fold0_s42_best_model.pth"
    repetitions: int = 2
    # Longest stretch scored as one clip.
    window_s: float = 60.0
    # Clips (windows) per pass of the network; each is `repetitions` rows of it. Small passes let
    # the next one be read while the device runs this one (8: fastest on an RTX 5090).
    batch: int = 8


@dataclass
class MosWindow:
    start_s: float
    end_s: float
    mos: float


@dataclass
class MosResult:
    """Duration-weighted UTMOS estimate with all window scores."""

    status: str
    mos: float | None = None
    windows: list[MosWindow] = field(default_factory=list)
    error: str | None = None


def mel_filters():
    """`librosa.filters.mel(sr=RATE, n_fft=N_FFT, n_mels=N_MELS)`: mels x (N_FFT // 2 + 1)."""
    import torch

    step = np.log(6.4) / 27

    def to_hz(mels):
        return torch.where(mels < 15, mels * 200 / 3, 1000 * torch.exp(step * (mels - 15)))

    top = 15 + np.log(RATE / 2 / 1000) / step
    edges = to_hz(torch.linspace(0, top, N_MELS + 2, dtype=torch.float64))
    ramps = edges[:, None] - torch.linspace(0, RATE / 2, N_FFT // 2 + 1, dtype=torch.float64)[None, :]
    widths = edges.diff()
    weights = torch.minimum(-ramps[:-2] / widths[:-1, None], ramps[2:] / widths[1:, None]).clamp(min=0)
    return (weights * (2 / (edges[2:] - edges[:-2]))[:, None]).float()


def draw(lengths, keys, repetitions):
    """The random part of each clip's passes, from its key alone.

    Returns (clips x repetitions starts of the 3 s cut, clips x repetitions x FRAMES x 5 starts of the
    1.4 s cuts, clips x repetitions x FRAMES x 4 blend weights). Of a frame's five cuts the first is
    shared by its four spectrograms and each of the others is blended into one of them. Starts count
    in the clip repeated until it is longer than the cut, as `utmosv2` tiles it.
    """
    wave, cuts, blend = [], [], []
    for length, key in zip(lengths, keys, strict=True):
        generator = np.random.default_rng(key)
        ends = [
            (length if length > size else length * (size // length + 1)) - size
            for size in (SSL_SAMPLES, SPEC_SAMPLES)
        ]
        starts = generator.integers(
            0, [ends[0]] + [ends[1]] * (FRAMES * 5), size=(repetitions, 1 + FRAMES * 5)
        )
        wave.append(starts[:, 0])
        cuts.append(starts[:, 1:].reshape(repetitions, FRAMES, 5))
        blend.append(generator.beta(0.4, 0.4, size=(repetitions, FRAMES, 4)))
    return np.stack(wave), np.stack(cuts), np.stack(blend)


def cut(samples, lengths, starts, size):
    """(rows x starts x size) cuts of each row, read as the row repeated without end."""
    import torch

    index = (starts[:, :, None] + torch.arange(size, device=samples.device)) % lengths[:, None, None]
    return samples.gather(1, index.flatten(1)).view(*starts.shape, size)


def load_network(config: MosConfig):
    """UTMOSv2's `SSLMultiSpecExtModelV2` with the checkpoint's own parameter names, in evaluation mode.

    The modules are created without `utmosv2`: it downloads the ImageNet and wav2vec2 weights the
    checkpoint then replaces.
    """
    import timm
    import torch
    from huggingface_hub import hf_hub_download
    from torch import nn
    from transformers import Wav2Vec2Config, Wav2Vec2Model

    class Encoder(nn.Module):
        def __init__(self):
            super().__init__()
            # The default configuration is the architecture of facebook/wav2vec2-base.
            self.model = Wav2Vec2Model(Wav2Vec2Config())

    class Ssl(nn.Module):
        def __init__(self):
            super().__init__()
            self.encoder = Encoder()
            self.weights = nn.Parameter(torch.zeros(13))
            self.attn = nn.ModuleList([nn.MultiheadAttention(768, 8, batch_first=True)])

        def forward(self, wave):
            # Wav2Vec2FeatureExtractor's normalisation.
            wave = (wave - wave.mean(1, keepdim=True)) / (
                wave.var(1, correction=0, keepdim=True) + 1e-7
            ).sqrt()
            hidden = self.encoder.model(wave, output_hidden_states=True).hidden_states
            x = sum(state * weight for state, weight in zip(hidden, self.weights, strict=True))
            y = self.attn[0](x, x, x, need_weights=False)[0]
            return torch.cat([y.mean(1), x.amax(1)], dim=1)

    class Spec(nn.Module):
        def __init__(self):
            super().__init__()
            self.backbones = nn.ModuleList(
                timm.create_model("tf_efficientnetv2_s.in21k_ft_in1k", pretrained=False, num_classes=0)
                for _ in WIN_LENGTHS
            )
            self.weights = nn.Parameter(torch.zeros(len(WIN_LENGTHS)))
            self.attn = nn.MultiheadAttention(2560, 8, batch_first=True)

        def forward(self, images):
            """images: rows x FRAMES x windows x IMAGE x IMAGE."""
            maps = 0
            for i, (backbone, weight) in enumerate(zip(self.backbones, self.weights, strict=True)):
                x = images[:, :, i].reshape(-1, 1, IMAGE, IMAGE).expand(-1, 3, -1, -1)
                maps = (
                    maps + backbone.forward_features(x.contiguous(memory_format=torch.channels_last)) * weight
                )
            maps = maps.unflatten(0, (-1, FRAMES))
            x = torch.cat(list(maps.unbind(1)), dim=3)
            x = torch.cat([x.mean(3), x.amax(3)], dim=1)
            tokens = x.transpose(1, 2)
            y = self.attn(tokens, tokens, tokens, need_weights=False)[0]
            return torch.cat([y.mean(1), x.amax(2)], dim=1)

    class Fusion(nn.Module):
        def __init__(self):
            super().__init__()
            self.ssl, self.spec_long = Ssl(), Spec()
            self.fc = nn.Linear(2 * 768 + DOMAINS + 2 * 2560 + DOMAINS + DOMAINS, 1)

        def forward(self, wave, images):
            """Scores of rows of 3 s cuts (rows x SSL_SAMPLES) and their spectrogram images."""
            # Both branches were trained with a domain input; the fused model zeroes it and adds its own.
            none = wave.new_zeros(len(wave), DOMAINS)
            domain = none.clone()
            domain[:, SARULAB] = 1
            return self.fc(torch.cat([self.ssl(wave), none, self.spec_long(images), none, domain], dim=1))[
                :, 0
            ]

    network = Fusion()
    path = config.checkpoint
    if not Path(path).is_file():
        path = hf_hub_download(config.model, path, revision=config.revision, **hub())
    network.load_state_dict(torch.load(path, map_location="cpu", weights_only=True))
    return network.eval().to(config.device).to(memory_format=torch.channels_last)


class UTMOS:
    """UTMOSv2 scores of waveforms `(mono float32 samples, rate)` or audio files, one seed each."""

    def __init__(self, device: str = "cpu", repetitions: int = 2):
        config = MosConfig(device=device, repetitions=repetitions)
        self.config, self.network = config, None
        self.resampler = Resampler(RATE, config.device)
        self.pool = ThreadPoolExecutor(cpu_quota())
        # Reads the next group of a call while the device runs the current one.
        self.reader = ThreadPoolExecutor(1)
        self.side = None

    def load(self):
        import torch

        device = self.config.device
        self.network = load_network(self.config)
        self.filters = mel_filters().to(device)
        self.windows = [torch.hann_window(length, device=device) for length in WIN_LENGTHS]
        if torch.device(device).type == "cuda":
            self.side = torch.cuda.Stream(device)

    def __call__(self, audio: list[bytes], seed: list[int]) -> list[float]:
        return [r.mos for r in checked(audio, self.predict(audio, seed))]

    def predict(self, batch: list[Waveform | str | Path], seed: list[int]) -> list[MosResult]:
        import torch

        if len(batch) != len(seed):
            raise ValueError("one seed per recording")
        results = [None] * len(batch)
        sources, windows = [None] * len(batch), []
        for item, source in enumerate(self.pool.map(open_source, batch)):
            if isinstance(source, Exception):
                results[item] = MosResult("error", error=str(source))
                continue
            sources[item] = source
            frames = self.resampler.frames(source)
            count = -(-frames // int(self.config.window_s * RATE))
            windows += [(item, i, frames * i // count, frames * (i + 1) // count) for i in range(count)]
        windows.sort(key=lambda window: window[2] - window[3])
        scored = {}
        groups = [
            windows[first : first + self.config.batch] for first in range(0, len(windows), self.config.batch)
        ]
        if not groups:
            return results
        if self.network is None:
            self.load()
        pending = self.reader.submit(self.read, sources, groups[0])
        for k, group in enumerate(groups):
            samples, lengths, failed, done = pending.result()
            if done is not None:
                main = torch.cuda.current_stream(self.config.device)
                main.wait_event(done)
                samples.record_stream(main)
                lengths.record_stream(main)
            if k + 1 < len(groups):
                pending = self.reader.submit(self.read, sources, groups[k + 1])
            for row, error in failed.items():
                results[group[row][0]] = MosResult("error", error=error)
            rows = [row for row in range(len(group)) if row not in failed]
            if not rows:
                continue
            with torch.inference_mode():
                index = torch.tensor(rows, device=self.config.device, dtype=torch.long)
                scores = self.score(
                    samples[index],
                    lengths[index],
                    [self.key(seed, group[row]) for row in rows],
                )
            for row, score in zip(rows, scores, strict=True):
                item, _, start, stop = group[row]
                scored.setdefault(item, []).append(MosWindow(start / RATE, stop / RATE, score))
        for item, parts in scored.items():
            if results[item] is None:
                parts.sort(key=lambda part: part.start_s)
                total = sum(part.end_s - part.start_s for part in parts)
                mean = sum(part.mos * (part.end_s - part.start_s) for part in parts) / total
                results[item] = MosResult("ok", mean, parts)
        return results

    def read(self, sources, group):
        """The 16 kHz samples of each window of `group`, on a side stream: (samples, lengths, failed, done)."""
        ranges = [(sources[item], start, stop) for item, _, start, stop in group]
        if self.side is None:
            return *self.resampler(ranges, self.pool), None
        import torch

        with torch.cuda.stream(self.side):
            samples, lengths, failed = self.resampler(ranges, self.pool)
            done = torch.cuda.Event()
            done.record()
        return samples, lengths, failed, done

    @staticmethod
    def key(seed, window):
        """What a window's draws come from: its item's seed and its place in the item."""
        return seed[window[0]] % 2**64, window[1]

    def score(self, samples, lengths, keys) -> list[float]:
        """Scores of zero-padded rows of 16 kHz samples, each with the key of its draws."""
        import torch

        if not keys:
            return []
        device, repetitions = self.config.device, self.config.repetitions
        wave, cuts, blend = (
            torch.from_numpy(part).to(device) for part in draw(lengths.tolist(), keys, repetitions)
        )
        wave = cut(samples, lengths, wave, SSL_SAMPLES).flatten(0, 1)
        cuts = cut(samples, lengths, cuts.flatten(1), SPEC_SAMPLES).view(-1, FRAMES, 5, SPEC_SAMPLES)
        images = self.images(cuts, blend.flatten(0, 1).float())
        with torch.autocast("cuda", dtype=torch.float16, enabled=torch.device(device).type == "cuda"):
            scores = self.network(wave, images)
        return scores.float().view(-1, repetitions).mean(1).tolist()

    def images(self, cuts, blend):
        """The network's spectrogram input: rows x FRAMES x windows x IMAGE x IMAGE.

        cuts: rows x FRAMES x 5 x SPEC_SAMPLES, blend: rows x FRAMES x 4 (see `draw`).
        """
        import torch

        images = []
        for i, window in enumerate(self.windows):
            pairs = torch.stack([cuts[:, :, 0], cuts[:, :, 1 + i]]).flatten(0, 2)
            first, second = torch.cat([self.decibels(part, window) for part in pairs.split(STFT_CUTS)]).chunk(
                2
            )
            weight = blend[:, :, i].reshape(-1, 1, 1)
            mixed = weight * first + (1 - weight) * second
            # torchvision's Resize of the 512 x 701 spectrogram.
            mixed = torch.nn.functional.interpolate(
                mixed[:, None], size=(IMAGE, IMAGE), mode="bilinear", antialias=True
            )
            images.append(mixed.view(-1, FRAMES, IMAGE, IMAGE))
        return torch.stack(images, dim=2)

    def decibels(self, cuts, window):
        """librosa's mel spectrogram in dB under its peak, floored at -80 dB, as 0..1: cuts x 512 x 701."""
        import torch

        spectrum = torch.stft(
            cuts,
            N_FFT,
            HOP,
            len(window),
            window,
            center=True,
            pad_mode="constant",
            return_complex=True,
        )
        # The spectrum is stored frames x bins: computed in that order, the power and the mel product
        # read it contiguously (1.7 x faster than bins x frames on an RTX 5090).
        mel = torch.view_as_real(spectrum.transpose(1, 2)).square().sum(-1) @ self.filters.T
        level = 10 * mel.clamp(min=1e-10).log10()
        level = (level - level.amax(dim=(1, 2), keepdim=True)).clamp(min=-80)
        return ((level + 80) / 80).transpose(1, 2)
