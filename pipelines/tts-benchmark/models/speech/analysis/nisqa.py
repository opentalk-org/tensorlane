"""NISQA v2 speech quality (MOS, noisiness, discontinuity, coloration, loudness) for batches of audio.

Everything after reading the samples runs on the device for the whole batch: resampling to 48 kHz,
the mel spectrogram, its overlapping segments, the CNN over the segments of every item at once and
the self-attention with a mask over each item's own segments, so padding changes no score.

NISQA has no long-form method: the checkpoint scores at most 1,300 segments (52.1 s). A longer
recording is cut into equal windows of at most that length, each scored as its own
clip, and its scores are the means of the windows weighted by their length.
"""

import hashlib
import math
import tempfile
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path

from .arrays import checked
from .waveforms import Resampler, Waveform, cpu_quota, open_source

RATE = 48000
DIMENSIONS = ("mos", "noisiness", "discontinuity", "coloration", "loudness")


@dataclass(frozen=True)
class NisqaConfig:
    device: str = "cuda"
    checkpoint_url: str = "https://github.com/gabrielmittag/NISQA/raw/refs/heads/master/weights/nisqa.tar"
    checkpoint_sha256: str = "7ec4cf937514dd3f8860b21e66fabd8ca87a168572675ef8d979c4c4ad2e805c"
    cache: Path = Path.home() / ".cache" / "speech-scoring"
    # Padded audio per pass on the device: items x the longest of them. About 9 MB of GPU memory per second.
    batch_audio_s: float = 600.0


@dataclass
class NisqaWindow:
    start_s: float
    end_s: float
    mos: float
    noisiness: float
    discontinuity: float
    coloration: float
    loudness: float


@dataclass
class NisqaResult:
    """Quality scores and per-window predictions. Clips shorter than 0.14 s are skipped."""

    status: str
    mos: float | None = None
    noisiness: float | None = None
    discontinuity: float | None = None
    coloration: float | None = None
    loudness: float | None = None
    checkpoint_sha256: str | None = None
    windows: list[NisqaWindow] = field(default_factory=list)
    error: str | None = None


def checkpoint_file(config: NisqaConfig) -> Path:
    target = config.cache / (config.checkpoint_sha256 + ".tar")
    if not target.is_file():
        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as stream:
            temporary = Path(stream.name)
        try:
            urllib.request.urlretrieve(config.checkpoint_url, temporary)
            if hashlib.sha256(temporary.read_bytes()).hexdigest() != config.checkpoint_sha256:
                raise ValueError("NISQA checkpoint hash differs")
            temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)
    if hashlib.sha256(target.read_bytes()).hexdigest() != config.checkpoint_sha256:
        raise ValueError("NISQA checkpoint hash differs")
    return target


def mel_filters(n_fft: int, n_mels: int, fmax: float):
    """`librosa.filters.mel(sr=RATE, fmin=0, htk=False, norm="slaney")`: mels x (n_fft // 2 + 1)."""
    import torch

    def to_hz(mels):
        return torch.where(
            mels < 15,
            mels * 200 / 3,
            1000 * torch.exp(math.log(6.4) / 27 * (mels - 15)),
        )

    top = fmax * 3 / 200 if fmax < 1000 else 15 + math.log(fmax / 1000) / (math.log(6.4) / 27)
    edges = to_hz(torch.linspace(0, top, n_mels + 2, dtype=torch.float64))
    ramps = edges[:, None] - torch.linspace(0, RATE / 2, n_fft // 2 + 1, dtype=torch.float64)[None, :]
    widths = edges.diff()
    weights = torch.minimum(-ramps[:-2] / widths[:-1, None], ramps[2:] / widths[1:, None]).clamp(min=0)
    return (weights * (2 / (edges[2:] - edges[:-2]))[:, None]).float()


def _network(args: dict, state: dict):
    """The NISQA_DIM network of the original checkpoint, taking the valid segments of a batch at once."""
    import torch
    from torch import nn
    from torch.nn.functional import adaptive_max_pool2d, relu

    class Cnn(nn.Module):
        def __init__(self):
            super().__init__()
            kernel, pad = (
                tuple(args["cnn_kernel_size"]),
                (1, 0) if args["cnn_kernel_size"][0] == 1 else (1, 1),
            )
            last = (kernel[0], args["cnn_pool_3"][1])
            shapes = [
                (1, args["cnn_c_out_1"], kernel, pad),
                (args["cnn_c_out_1"], args["cnn_c_out_2"], kernel, pad),
            ]
            shapes += [(args["cnn_c_out_2"], args["cnn_c_out_3"], kernel, pad)]
            shapes += [(args["cnn_c_out_3"], args["cnn_c_out_3"], kernel, pad)] * 2
            shapes += [(args["cnn_c_out_3"], args["cnn_c_out_3"], last, (1, 0))]
            for i, (inputs, outputs, size, padding) in enumerate(shapes, 1):
                setattr(self, f"conv{i}", nn.Conv2d(inputs, outputs, size, padding=padding))
                setattr(self, f"bn{i}", nn.BatchNorm2d(outputs))

        def forward(self, x):
            x = adaptive_max_pool2d(relu(self.bn1(self.conv1(x))), args["cnn_pool_1"])
            x = adaptive_max_pool2d(relu(self.bn2(self.conv2(x))), args["cnn_pool_2"])
            x = relu(self.bn3(self.conv3(x)))
            x = adaptive_max_pool2d(relu(self.bn4(self.conv4(x))), args["cnn_pool_3"])
            x = relu(self.bn5(self.conv5(x)))
            return relu(self.bn6(self.conv6(x))).flatten(1)

    class Layer(nn.Module):
        def __init__(self):
            super().__init__()
            width = args["td_sa_d_model"]
            self.self_attn = nn.MultiheadAttention(width, args["td_sa_nhead"], batch_first=True)
            self.linear1, self.linear2 = (
                nn.Linear(width, args["td_sa_h"]),
                nn.Linear(args["td_sa_h"], width),
            )
            self.norm1, self.norm2 = nn.LayerNorm(width), nn.LayerNorm(width)

        def forward(self, x, padding):
            x = self.norm1(x + self.self_attn(x, x, x, key_padding_mask=padding, need_weights=False)[0])
            return self.norm2(x + self.linear2(relu(self.linear1(x))))

    class Attention(nn.Module):
        def __init__(self):
            super().__init__()
            width = args["td_sa_d_model"]
            self.linear = nn.Linear(args["cnn_c_out_3"] * args["cnn_pool_3"][0], width)
            self.norm1 = nn.LayerNorm(width)
            self.layers = nn.ModuleList(Layer() for _ in range(args["td_sa_num_layers"]))

    class Pool(nn.Module):
        def __init__(self):
            super().__init__()
            width = args["td_sa_d_model"]
            self.linear1, self.linear2 = (
                nn.Linear(width, args["pool_att_h"]),
                nn.Linear(args["pool_att_h"], 1),
            )
            self.linear3 = nn.Linear(width, 1)

        def forward(self, x, padding):
            weights = self.linear2(relu(self.linear1(x))).squeeze(2).masked_fill(padding, -torch.inf)
            return self.linear3(torch.einsum("bs,bsd->bd", weights.softmax(1), x))

    class Network(nn.Module):
        def __init__(self):
            super().__init__()
            self.cnn, self.time_dependency = Cnn(), Attention()
            self.pool_layers = nn.ModuleList(Pool() for _ in DIMENSIONS)

        def forward(self, segments, valid):
            """segments: every valid segment, mels x frames each; valid: items x longest count."""
            features = self.time_dependency.linear(self.cnn(segments[:, None]))
            x = features.new_zeros(*valid.shape, features.shape[1])
            x[valid] = features
            x = self.time_dependency.norm1(x)
            for layer in self.time_dependency.layers:
                x = layer(x, ~valid)
            return torch.cat([pool(x, ~valid) for pool in self.pool_layers], dim=1)

    network = Network()
    network.load_state_dict(
        {name.replace(".model.", "."): value for name, value in state.items()},
        strict=True,
    )
    return network.eval()


class NISQA:
    """NISQA v2 for a batch of waveforms `(mono float32 samples, rate)` or audio file paths."""

    def __init__(self, device: str = "cpu"):
        config = NisqaConfig(device=device)
        import torch

        self.config = config
        checkpoint = torch.load(checkpoint_file(config), map_location="cpu", weights_only=True)
        args = checkpoint["args"]
        self.network = _network(args, checkpoint["model_state_dict"]).to(config.device)
        self.n_fft = args["ms_n_fft"]
        self.hop, self.win = (
            int(RATE * args["ms_hop_length"]),
            int(RATE * args["ms_win_length"]),
        )
        self.segment, self.segment_hop = (
            args["ms_seg_length"],
            args["ms_seg_hop_length"],
        )
        self.window = torch.hann_window(self.win, device=config.device)
        self.filters = mel_filters(self.n_fft, args["ms_n_mels"], args["ms_fmax"]).to(config.device)
        self.shortest = (self.segment - 1) * self.hop
        self.longest = (args["ms_max_segments"] * self.segment_hop + self.segment - 1) * self.hop - 1
        self.resampler = Resampler(RATE, config.device)
        self.pool = ThreadPoolExecutor(cpu_quota())

    def __call__(
        self, audio: list[bytes]
    ) -> list[tuple[float | None, float | None, float | None, float | None, float | None]]:
        return [
            (r.mos, r.noisiness, r.discontinuity, r.coloration, r.loudness)
            for r in checked(audio, self.predict(audio))
        ]

    def predict(self, batch: list[Waveform | str | Path]) -> list[NisqaResult]:
        import torch

        results = [NisqaResult("skipped") for _ in batch]
        sources, windows = [], []
        for item, source in enumerate(self.pool.map(open_source, batch)):
            sources.append(source)
            if isinstance(source, Exception):
                results[item] = NisqaResult("error", error=str(source))
                continue
            frames = self.resampler.frames(source)
            if frames >= self.shortest:
                count = -(-frames // self.longest)
                windows += [(item, frames * i // count, frames * (i + 1) // count) for i in range(count)]
        windows.sort(key=lambda window: window[1] - window[2])
        scored, first = {}, 0
        while first < len(windows):
            # Longest first, so a pass holds as many windows as its longest one allows.
            last = first + max(
                1,
                int(self.config.batch_audio_s * RATE) // (windows[first][2] - windows[first][1]),
            )
            group = windows[first:last]
            with torch.inference_mode():
                samples, lengths, failed = self.resampler(
                    [(sources[item], start, stop) for item, start, stop in group],
                    self.pool,
                )
                scores = self.score(samples, lengths).tolist()
            for row, ((item, start, stop), values) in enumerate(zip(group, scores, strict=True)):
                if row in failed:
                    results[item] = NisqaResult("error", error=failed[row])
                else:
                    scored.setdefault(item, []).append(NisqaWindow(start / RATE, stop / RATE, *values))
            first = last
        for item, parts in scored.items():
            if results[item].status == "error":
                continue
            parts.sort(key=lambda part: part.start_s)
            total = sum(part.end_s - part.start_s for part in parts)
            means = [
                sum(getattr(part, name) * (part.end_s - part.start_s) for part in parts) / total
                for name in DIMENSIONS
            ]
            results[item] = NisqaResult("ok", *means, self.config.checkpoint_sha256, parts)
        return results

    def score(self, samples, lengths):
        """Items x 5 scores of zero-padded 48 kHz samples and their lengths."""
        import torch

        # A frame's window is `win` samples in the middle of n_fft zeros, so it reads `win / 2` samples
        # of the reflection librosa pads with, and its magnitudes are those of the window alone.
        position = torch.arange(-(self.win // 2), samples.shape[1] + self.win // 2, device=samples.device)
        position = position.abs()[None, :]
        position = torch.where(
            position >= lengths[:, None],
            2 * (lengths[:, None] - 1) - position,
            position,
        )
        frames = samples.gather(1, position.clamp(min=0)).unfold(1, self.win, self.hop)
        spectrum = torch.view_as_real(torch.fft.rfft(frames * self.window, n=self.n_fft))
        magnitudes = spectrum.square().sum(dim=-1).sqrt()
        mel = 10 * (magnitudes @ self.filters.T).square().clamp(min=1e-8).log10()
        counts = 1 + lengths // self.hop
        padding = torch.arange(mel.shape[1], device=mel.device)[None, :] >= counts[:, None]
        peaks = mel.masked_fill(padding[:, :, None], -torch.inf).amax(dim=(1, 2), keepdim=True)
        mel = mel.clamp(min=peaks - 80)
        segments = mel.unfold(1, self.segment, self.segment_hop)
        valid = torch.arange(segments.shape[1], device=mel.device)[None, :] < (
            -(-(counts - (self.segment - 1)) // self.segment_hop)
        ).unsqueeze(1)
        return self.network(segments[valid], valid)
