"""Small trainable reference TTS architecture for exercising the node API.

This is a real phoneme/prompt-conditioned acoustic model with Griffin-Lim output,
not a replacement for the workspace's production three-stage TTS architecture.
It uses byte tokens, predicted duration, and a spectral regression objective.
"""
import json
from pathlib import Path
import torch
from torch import nn
from torch.nn import functional as F


class ReferenceTTS(nn.Module):
    def __init__(self, width=64, n_fft=256, hop=64, sample_rate=16000):
        super().__init__()
        self.settings = dict(width=width, n_fft=n_fft, hop=hop, sample_rate=sample_rate)
        self.embedding = nn.Embedding(257, width, padding_idx=0)
        self.encoder = nn.GRU(width, width, batch_first=True)
        self.condition = nn.Linear(width*3, width)
        self.duration = nn.Linear(width*2, 1)
        self.decoder = nn.Sequential(nn.Linear(width*2, width*2), nn.GELU(), nn.Linear(width*2, n_fft//2+1))

    def encode(self, phonemes, speaker, style_prompt, voice_prompt):
        device = self.embedding.weight.device
        def embed(text):
            ids = torch.tensor([b+1 for b in text.encode("utf-8")] or [0], device=device)
            return self.embedding(ids)
        tokens, _ = self.encoder(embed(" ".join(phonemes)).unsqueeze(0))
        context = self.condition(torch.cat([embed(x).mean(0) for x in (speaker, style_prompt, voice_prompt)]))
        pooled = tokens.mean(1).squeeze(0)
        log_frames = self.duration(torch.cat([pooled, context])).squeeze()
        return tokens, context, log_frames

    def forward(self, phonemes, speaker, style_prompt, voice_prompt, frames=None):
        tokens, context, log_frames = self.encode(phonemes, speaker, style_prompt, voice_prompt)
        if frames is None:
            frames = max(self.settings["n_fft"] // self.settings["hop"] + 2,
                         int(log_frames.detach().clamp(1., 9.).exp().item()))
        upsampled = F.interpolate(tokens.transpose(1, 2), size=frames, mode="linear", align_corners=False)
        states = torch.cat([upsampled.transpose(1, 2).squeeze(0), context.expand(frames, -1)], dim=-1)
        return F.softplus(self.decoder(states)).T, log_frames

    def save(self, directory):
        Path(directory, "architecture.json").write_text(json.dumps(self.settings))
        torch.save(self.state_dict(), Path(directory, "weights.pt"))

    @classmethod
    def load(cls, location, config):
        path = Path(location)
        if (path/"architecture.json").is_file():
            net = cls(**json.loads((path/"architecture.json").read_text()))
            net.load_state_dict(torch.load(path/"weights.pt", map_location="cpu", weights_only=True))
            return net
        if location != "new":
            raise FileNotFoundError(f"Reference TTS checkpoint not found: {location}")
        return cls(**config.get("architecture", {}))


def griffin_lim(magnitude, n_fft: int, hop: int, iterations: int = 32):
    """Waveform from a linear magnitude spectrogram (freq × frames) by phase iteration."""
    window = torch.hann_window(n_fft, device=magnitude.device)
    generator = torch.Generator().manual_seed(0)
    phase = torch.exp(2j * torch.pi * torch.rand(magnitude.shape, generator=generator)).to(magnitude.device)
    for _ in range(iterations):
        samples = torch.istft(magnitude * phase, n_fft, hop_length=hop, window=window)
        spectrum = torch.stft(samples, n_fft, hop_length=hop, window=window, return_complex=True)
        frames = min(spectrum.shape[1], magnitude.shape[1])
        phase = torch.ones_like(magnitude, dtype=spectrum.dtype)
        phase[:, :frames] = torch.exp(1j * spectrum[:, :frames].angle())
    return torch.istft(magnitude * phase, n_fft, hop_length=hop, window=window)
