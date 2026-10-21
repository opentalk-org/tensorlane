"""Transcription backends (loaded once per process), feature preparation, disagreement."""
import re
from itertools import combinations
from .files import materialize, output_path
from .types import Audio, Model, Transcript, Word, from_row


class Transcriber:
    """Batched ASR: __call__(audio) takes a list of Audio, returns one Transcript each.

    Backends: nemo (.nemo file or Hub id), faster-whisper (size name or CTranslate2 dir),
    transformers-asr. A revision pins Hub downloads for every backend.
    """
    def __init__(self, model: Model, language: str):
        self.model, self.language = model, language
        self.device = model.config.get("device", "cpu")
        if model.backend == "nemo":
            from pathlib import Path
            from nemo.collections.asr.models import ASRModel
            location = materialize(model)
            if Path(location).is_dir():
                location = str(next(Path(location).glob("*.nemo")))
            self.net = (ASRModel.restore_from(location) if Path(location).is_file()
                        else ASRModel.from_pretrained(location)).to(self.device).eval()
        elif model.backend == "faster-whisper":
            from faster_whisper import WhisperModel
            name = str(model.location)
            repo = name if "/" in name else f"Systran/faster-whisper-{name}"
            location = materialize(model, repo) if model.revision else name
            self.net = WhisperModel(location, device=self.device,
                                    compute_type=model.config.get("compute_type", "int8"))
        elif model.backend == "transformers-asr":
            from transformers import pipeline
            self.net = pipeline("automatic-speech-recognition", model=str(model.location),
                                revision=model.revision, device=self.device)
        else:
            raise ValueError(f"Unknown ASR backend: {model.backend}")

    def __call__(self, audio: list[Audio]) -> list[Transcript]:
        paths = [str(from_row(Audio, a).data) for a in audio]
        if self.model.backend == "nemo":
            results = self.net.transcribe(paths, batch_size=len(paths), timestamps=True)
            return [Transcript(r.text, [Word(w["word"], float(w["start"]), float(w["end"]))
                                        for w in r.timestamp["word"]], None) for r in results]
        if self.model.backend == "faster-whisper":
            output = []
            for path in paths:
                segments, _ = self.net.transcribe(path, language=self.language, word_timestamps=True)
                segments = list(segments)
                words = [Word(w.word, w.start, w.end) for s in segments for w in s.words or []]
                output.append(Transcript("".join(s.text for s in segments).strip(), words, None))
            return output
        results = self.net(paths, return_timestamps="word", batch_size=len(paths),
                           generate_kwargs={"language": self.language})
        return [Transcript(r["text"], [Word(c["text"], float(c["timestamp"][0]), float(c["timestamp"][1]))
                                       for c in r.get("chunks", []) if None not in c["timestamp"]], None)
                for r in results]


def features(audio: list[Audio], model: Model) -> list:
    """Whisper log-mel input features for training.asr, one .npy file per audio."""
    import numpy as np
    from transformers import WhisperFeatureExtractor
    from .training import _waveform
    extractor = WhisperFeatureExtractor.from_pretrained(str(model.location), revision=model.revision)
    paths = []
    for item in audio:
        waveform = _waveform(item, extractor.sampling_rate)
        if len(waveform) > extractor.n_samples:
            raise ValueError("Audio exceeds the Whisper feature window; cut upstream")
        values = extractor(waveform, sampling_rate=extractor.sampling_rate,
                           return_tensors="np").input_features[0]
        path = output_path(".npy")
        np.save(path, values.astype("float32"))
        paths.append(path)
    return paths


def edit_distance(left: list, right: list) -> int:
    previous = list(range(len(right)+1))
    for i, a in enumerate(left, 1):
        current = [i]
        for j, b in enumerate(right, 1):
            current.append(min(current[-1]+1, previous[j]+1, previous[j-1]+(a != b)))
        previous = current
    return previous[-1]


def disagreement(hypotheses: list[str], language: str) -> float:
    """Mean pairwise word error rate between hypotheses (0 = all agree)."""
    if len(hypotheses) < 2:
        raise ValueError("At least two hypotheses are required")
    tokens = [re.findall(r"\w+", text.casefold()) for text in hypotheses]
    scores = [edit_distance(a, b)/max(len(a), len(b), 1) for a, b in combinations(tokens, 2)]
    return sum(scores)/len(scores)
