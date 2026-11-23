"""The JDC pitch network of StyleTTS2 (Kum et al. 2019, as trained by Li et al.; MIT).

It regresses F0 in Hz per frame from a log-mel spectrogram of 24 kHz audio, one frame
every 300 samples (12.5 ms). A frame at or below `F0_MIN` is unvoiced.
"""

import hashlib
import tempfile
import urllib.request
from pathlib import Path

import torch
from torch import nn

SAMPLE_RATE, HOP, WINDOW, N_FFT, F0_MIN = 24000, 300, 1200, 2048, 50.0
COMMIT = "5cedc71c333f8d8b8551ca59378bdcc7af4c9529"
SHA256 = "54dc94364b97e18ac1dfa6287714ed121248cfaac4cfd39d061c6e0a089ef169"


class ResBlock(nn.Module):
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

    def forward(self, x):
        x = self.pre_conv(x)
        return self.conv(x) + self.conv1by1(x)


class JDCNet(nn.Module):
    def __init__(self):
        super().__init__()
        self.conv_block = nn.Sequential(
            nn.Conv2d(1, 64, 3, padding=1, bias=False),
            nn.BatchNorm2d(64),
            nn.LeakyReLU(0.01),
            nn.Conv2d(64, 64, 3, padding=1, bias=False),
        )
        self.res_block1, self.res_block2, self.res_block3 = (
            ResBlock(64, 128),
            ResBlock(128, 192),
            ResBlock(192, 256),
        )
        self.pool_block = nn.Sequential(
            nn.BatchNorm2d(256), nn.LeakyReLU(0.01), nn.MaxPool2d((1, 4)), nn.Dropout(0.2)
        )
        # The detector branch is unused for regression; the checkpoint holds its weights.
        self.detector_conv = nn.Sequential(
            nn.Conv2d(640, 256, 1, bias=False), nn.BatchNorm2d(256), nn.LeakyReLU(0.01), nn.Dropout(0.2)
        )
        self.bilstm_classifier = nn.LSTM(512, 256, batch_first=True, bidirectional=True)
        self.bilstm_detector = nn.LSTM(512, 256, batch_first=True, bidirectional=True)
        self.classifier = nn.Linear(512, 1)
        self.detector = nn.Linear(512, 2)

    def forward(self, mel):
        """mel: (batch, 1, 80, frames) -> F0 in Hz, (batch, frames)."""
        x = self.conv_block(mel.float().transpose(-1, -2))
        x = self.pool_block(self.res_block3(self.res_block2(self.res_block1(x))))
        x, _ = self.bilstm_classifier(x.permute(0, 2, 1, 3).flatten(2))
        return torch.abs(self.classifier(x))[..., 0]


def checkpoint():
    target = Path.home() / ".cache" / "fieldgraph-tts-benchmark" / (SHA256 + ".t7")
    if not target.is_file():
        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as stream:
            temporary = Path(stream.name)
        try:
            urllib.request.urlretrieve(
                f"https://github.com/yl4579/StyleTTS2/raw/{COMMIT}/Utils/JDC/bst.t7", temporary
            )
            if hashlib.sha256(temporary.read_bytes()).hexdigest() != SHA256:
                raise ValueError("JDC checkpoint hash differs")
            temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)
    return target


def load(device):
    model = JDCNet()
    model.load_state_dict(torch.load(checkpoint(), map_location="cpu", weights_only=True)["net"])
    return model.to(device).eval()


def log_mel(audio):
    """StyleTTS2's front end: 80 mel bands, 2048-point FFT, 1200-sample window, hop 300."""
    import torchaudio

    to_mel = torchaudio.transforms.MelSpectrogram(n_mels=80, n_fft=N_FFT, win_length=WINDOW, hop_length=HOP)
    return (torch.log(to_mel.to(audio.device)(audio) + 1e-5) + 4) / 4
