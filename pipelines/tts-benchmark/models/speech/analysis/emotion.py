"""Dimensional emotion recognition with one masked encoder pass per packed batch."""

from concurrent.futures import ThreadPoolExecutor

from .assets import hub
from ...common.batching import packs
from .waveforms import Resampler, cpu_quota, open_source

MODEL = "audeering/wav2vec2-large-robust-12-ft-emotion-msp-dim"
REVISION = "6eba34a2485ea31cb03600241787c3a5edab8626"
RATE = 16000


def load(device):
    import torch
    from transformers import Wav2Vec2Model, Wav2Vec2PreTrainedModel

    class Head(torch.nn.Module):
        def __init__(self, config):
            super().__init__()
            self.dense = torch.nn.Linear(config.hidden_size, config.hidden_size)
            self.out_proj = torch.nn.Linear(config.hidden_size, config.num_labels)

        def forward(self, x):
            return self.out_proj(torch.tanh(self.dense(x)))

    class Regressor(Wav2Vec2PreTrainedModel):
        def __init__(self, config):
            super().__init__(config)
            self.wav2vec2 = Wav2Vec2Model(config)
            self.classifier = Head(config)
            self.post_init()

    model, info = Regressor.from_pretrained(MODEL, revision=REVISION, output_loading_info=True, **hub())
    if info["missing_keys"] or model.config.feat_extract_norm != "layer":
        raise ValueError("unexpected emotion checkpoint or padding-sensitive feature normalization")
    return model.to(device).eval()


class Emotion:
    def __init__(self, device: str = "cpu", batch_seconds: int = 120):
        self.model = load(device)
        self.pool = ThreadPoolExecutor(cpu_quota())
        self.resample = Resampler(RATE, device)
        self.limit = int(batch_seconds * RATE)

    def __call__(self, audio: list[bytes]) -> list[tuple[float | None, float | None, float | None]]:
        import torch

        sources = list(self.pool.map(open_source, audio))
        for item in sources:
            if isinstance(item, Exception):
                raise item
        lengths = [self.resample.frames(src) for src in sources]
        result = [(None, None, None)] * len(audio)
        with torch.inference_mode():
            for rows in packs(lengths, 32, self.limit):
                group = [i for i in rows if lengths[i] >= RATE // 10]
                if not group:
                    continue
                x, n, errors = self.resample([(sources[i], 0, lengths[i]) for i in group], self.pool)
                if errors:
                    raise ValueError(next(iter(errors.values())))
                mask = torch.arange(x.size(1), device=x.device) < n[:, None]
                x = (x - (x.sum(1) / n)[:, None]) * mask
                z = x / ((x.square().sum(1) / n).sqrt()[:, None] + 1e-7)
                states = self.model.wav2vec2(z, attention_mask=mask.long()).last_hidden_state
                frames = self.model._get_feat_extract_output_lengths(n)
                valid = torch.arange(states.size(1), device=x.device) < frames[:, None]
                means = (states * valid[:, :, None]).sum(1) / frames[:, None]
                for i, scores in zip(group, self.model.classifier(means).tolist(), strict=True):
                    result[i] = tuple(scores)
        return result
