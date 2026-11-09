"""Independent audio-event and multidimensional artifact scorers."""

import hashlib
import tempfile
import urllib.request
from pathlib import Path

import numpy as np

VOCAL_LABELS = {
    "Laughter",
    "Baby laughter",
    "Giggle",
    "Snicker",
    "Belly laugh",
    "Chuckle, chortle",
    "Crying, sobbing",
    "Whimper",
    "Wail, moan",
    "Sigh",
    "Humming",
    "Groan",
    "Grunt",
    "Singing",
}
NISQA_SHA = "7ec4cf937514dd3f8860b21e66fabd8ca87a168572675ef8d979c4c4ad2e805c"


class Vocalizations:
    def __init__(self, config):
        import torch
        from transformers import ASTFeatureExtractor, ASTForAudioClassification

        self.config = config
        self.device = config.get("device", "cpu")
        self.processor = ASTFeatureExtractor.from_pretrained(
            config["events_model"], revision=config["events_revision"]
        )
        self.model = (
            ASTForAudioClassification.from_pretrained(
                config["events_model"],
                revision=config["events_revision"],
                dtype=torch.float16 if self.device == "cuda" else torch.float32,
            )
            .to(self.device)
            .eval()
        )
        self.tags = [
            (int(i), label) for i, label in self.model.config.id2label.items() if label in VOCAL_LABELS
        ]
        if not self.tags:
            raise ValueError("Audio-event model does not contain the required vocalization classes")

    def __call__(self, item):
        return self.batch([item])[0]

    def batch(self, items):
        import torch

        from examples.speech.benchmark.metrics import checked_audio, measurement_result

        output, waves, owners, starts = [None] * len(items), [], [], []
        for i, item in enumerate(items):
            try:
                audio, rate = checked_audio(item, self.config)
                positions = list(range(0, max(1, len(audio) - 4 * rate + 1), 2 * rate))
                last = max(0, len(audio) - 4 * rate)
                if positions[-1] != last:
                    positions.append(last)
                for start in positions:
                    waves.append(audio[start : start + 4 * rate])
                    owners.append(i)
                    starts.append(start / rate)
            except Exception as error:
                output[i] = dict(error=f"{type(error).__name__}: {error}")
        events = [[] for _ in items]
        tag_indices = [i for i, _ in self.tags]
        for start in range(0, len(waves), 16):
            batch = waves[start : start + 16]
            inputs = self.processor(batch, sampling_rate=16000, return_tensors="pt").to(
                self.device, dtype=self.model.dtype
            )
            with torch.inference_mode():
                scores = self.model(**inputs).logits[:, tag_indices].sigmoid().float().cpu().numpy()
            for j, scores_row in enumerate(scores):
                index = start + j
                for tag in np.argsort(scores_row)[-3:]:
                    events[owners[index]].append(
                        dict(
                            label=self.tags[tag][1],
                            start_s=starts[index],
                            end_s=starts[index] + len(waves[index]) / 16000,
                            score=float(scores_row[tag]),
                        )
                    )
        for i in range(len(items)):
            if output[i] is None:
                top = max(events[i], key=lambda e: e["score"])
                output[i] = measurement_result(
                    dict(vocalization_score=top["score"]),
                    dict(
                        audio_events=events[i],
                        vocalization_label=top["label"],
                        method="AST AudioSet; independent sigmoid scores; overlapping four-second windows",
                    ),
                )
        return output


def _nisqa_checkpoint():
    target = Path.home() / ".cache" / "fieldgraph-tts-benchmark" / (NISQA_SHA + ".tar")
    if not target.is_file():
        target.parent.mkdir(parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=target.parent, delete=False) as stream:
            temporary = Path(stream.name)
        try:
            urllib.request.urlretrieve(
                "https://github.com/gabrielmittag/NISQA/raw/refs/heads/master/weights/nisqa.tar", temporary
            )
            if hashlib.sha256(temporary.read_bytes()).hexdigest() != NISQA_SHA:
                raise ValueError("NISQA checkpoint hash differs")
            temporary.replace(target)
        finally:
            temporary.unlink(missing_ok=True)
    if hashlib.sha256(target.read_bytes()).hexdigest() != NISQA_SHA:
        raise ValueError("NISQA checkpoint hash differs")
    return target


def click_prominence(audio, rate):
    from scipy.ndimage import median_filter

    delta = np.diff(audio)
    if len(delta) < 16:
        return 0.0
    local = median_filter(np.abs(delta), size=max(3, int(rate * 0.01) | 1), mode="nearest")
    # An impulse has consecutive opposite derivatives, unlike a sustained high-frequency sound.
    strength = np.minimum(np.abs(delta[:-1]), np.abs(delta[1:]))
    reversal = delta[:-1] * delta[1:] < 0
    candidates = reversal & (strength > 0.08)
    ratios = strength[candidates] / np.maximum(local[:-1][candidates], 0.005)
    return float(np.max(ratios)) if len(ratios) else 0.0


class Artifacts:
    def __init__(self, config):
        import torch
        from torchmetrics.functional.audio.nisqa import _NISQADIM

        self.config = config
        self.device = config.get("device", "cpu")
        checkpoint = torch.load(_nisqa_checkpoint(), map_location="cpu", weights_only=True)
        self.args = checkpoint["args"]
        self.model = _NISQADIM(self.args)
        self.model.load_state_dict(checkpoint["model_state_dict"], strict=True)
        self.model = self.model.to(self.device).eval()

    def __call__(self, item):
        return self.batch([item])[0]

    def batch(self, items):
        import torch
        from torchmetrics.functional.audio.nisqa import _get_librosa_melspec, _segment_specs

        from examples.speech.benchmark.metrics import load_audio, measurement_result

        output, tensors, lengths, indices, clicks = [None] * len(items), [], [], [], {}
        for i, item in enumerate(items):
            try:
                audio, rate = load_audio(item["audio"], 48000)
                if len(audio) / rate > self.config.get("max_audio_s", 90):
                    raise ValueError("Audio exceeds max_audio_s")
                clicks[i] = click_prominence(audio, rate)
                spec = _get_librosa_melspec(audio[None], rate, self.args)
                tensor, length = _segment_specs(torch.from_numpy(spec), self.args)
                tensors.append(tensor)
                lengths.append(int(length))
                indices.append(i)
            except Exception as error:
                output[i] = dict(error=f"{type(error).__name__}: {error}")
        for start in range(0, len(tensors), 8):
            x = torch.cat(tensors[start : start + 8]).to(self.device)
            n = torch.tensor(lengths[start : start + 8])
            with torch.inference_mode():
                scores = self.model(x, n).float().cpu().tolist()
            for offset, values in enumerate(scores):
                i = indices[start + offset]
                metrics = dict(
                    zip(
                        [
                            "nisqa_mos",
                            "nisqa_noisiness",
                            "nisqa_discontinuity",
                            "nisqa_coloration",
                            "nisqa_loudness",
                        ],
                        values,
                        strict=True,
                    )
                )
                metrics["click_prominence"] = clicks[i]
                output[i] = measurement_result(
                    metrics,
                    dict(
                        method="NISQA DIM; 48 kHz; discontinuity/noisiness/coloration; local impulse prominence",
                        artifact_checkpoint_sha256=NISQA_SHA,
                    ),
                )
        return output
