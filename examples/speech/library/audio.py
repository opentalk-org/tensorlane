"""Audio nodes: format conversion, diarization, cutting, denoising, prosody features.
Heavy libraries load only when a class is constructed, once per process."""
import hashlib
from typing import Iterator
from .files import convert, inspect_audio, materialize, output_path
from .types import Audio, Model, Part, Prosody, Turn, Word, from_row


def normalize(audio: Audio, sample_rate: int, channels: int) -> Audio:
    if sample_rate <= 0 or channels not in (1, 2):
        raise ValueError("Expected a positive rate and one or two channels")
    return convert(from_row(Audio, audio), "-ar", str(sample_rate), "-ac", str(channels))


class Diarizer:
    """Batched pyannote diarization: one list of Turns per Audio."""
    def __init__(self, model: Model):
        import torch
        from pyannote.audio import Pipeline
        if model.backend != "pyannote":
            raise ValueError("Diarizer requires a pyannote model")
        self.pipeline = Pipeline.from_pretrained(materialize(model))
        self.pipeline.to(torch.device(model.config.get("device", "cpu")))

    def __call__(self, audio: list[Audio]) -> list[list[Turn]]:
        output = []
        for item in audio:
            result = self.pipeline(str(from_row(Audio, item).data))
            annotation = getattr(result, "speaker_diarization", result)
            output.append([Turn(str(speaker), float(segment.start), float(segment.end))
                           for segment, _, speaker in annotation.itertracks(yield_label=True)])
        return output


def cut(parent_id: str, audio: Audio, words: list[Word], turns: list[Turn],
        min_seconds: float, max_seconds: float) -> Iterator[Part]:
    """Word-boundary cuts inside single-speaker regions; overlaps and short tails are dropped."""
    if not 0 < min_seconds <= max_seconds:
        raise ValueError("Require 0 < min_seconds <= max_seconds")
    audio = from_row(Audio, audio)
    words = [from_row(Word, w) for w in words]
    turns = [from_row(Turn, t) for t in turns]
    boundaries = sorted({max(0., min(audio.duration, t))
                         for turn in turns for t in (turn.start, turn.end)})
    regions = []
    for start, end in zip(boundaries, boundaries[1:]):
        speakers = {t.speaker for t in turns if t.start < end and t.end > start}
        if len(speakers) != 1:
            continue
        speaker = next(iter(speakers))
        if regions and regions[-1][2] == speaker and regions[-1][1] == start:
            regions[-1] = (regions[-1][0], end, speaker)
        else:
            regions.append((start, end, speaker))

    def part(group, speaker):
        start, end = group[0].start, group[-1].end
        if end-start < min_seconds:
            return None
        key = hashlib.sha256(f"{parent_id}:{start:.9f}:{end:.9f}:{speaker}".encode()).hexdigest()
        segment = convert(audio, "-ss", str(start), "-t", str(end-start))
        return Part(key, parent_id, f"{parent_id}:{speaker}", start, end, end-start, segment)

    ordered = sorted(words, key=lambda w: w.start)
    for start, end, speaker in regions:
        groups, group = [], []
        for word in ordered:
            if not start <= word.start < word.end <= end:
                continue
            if word.end-word.start > max_seconds:
                groups.append(group)
                group = []
                continue
            if group and word.end-group[0].start > max_seconds:
                groups.append(group)
                group = []
            group.append(word)
        groups.append(group)
        for group in groups:
            if group and (result := part(group, speaker)) is not None:
                yield result


class Denoiser:
    """Batched DeepFilterNet denoising; output keeps the input rate and channels."""
    def __init__(self, model: Model):
        from df import init_df
        if model.backend != "deepfilternet":
            raise ValueError("Denoiser requires a DeepFilterNet checkpoint directory")
        self.net, self.state, _ = init_df(model_base_dir=materialize(model))

    def __call__(self, audio: list[Audio]) -> list[Audio]:
        import soundfile as sf
        import torch
        from df import enhance
        output = []
        for item in map(lambda a: from_row(Audio, a), audio):
            source = normalize(item, self.state.sr(), 1)
            samples, _ = sf.read(source.data, dtype="float32", always_2d=True)
            with torch.inference_mode():
                cleaned = enhance(self.net, self.state, torch.from_numpy(samples.T))
            path = output_path(".wav")
            sf.write(path, cleaned.cpu().numpy().T, self.state.sr(), subtype="FLOAT")
            output.append(normalize(inspect_audio(path), item.sample_rate, item.channels))
        return output


def prosody(audio: Audio) -> Prosody:
    """F0 (autocorrelation pitch, 60-400 Hz), energy and spectral shape over 40 ms frames."""
    import numpy as np
    import soundfile as sf
    rate, window, hop = 16_000, 640, 160
    samples = sf.read(normalize(audio, rate, 1).data, dtype="float32")[0]
    if len(samples) < window:
        samples = np.pad(samples, (0, window - len(samples)))
    count = 1 + (len(samples) - window) // hop
    frames = np.lib.stride_tricks.sliding_window_view(samples, window)[::hop][:count]
    frames = frames - frames.mean(axis=1, keepdims=True)
    energy = 10 * np.log10(np.mean(frames**2, axis=1) + 1e-10)

    # Pitch: the strongest normalized autocorrelation peak in the 60-400 Hz lag range.
    spectrum = np.fft.rfft(frames, 2 * window)
    correlation = np.fft.irfft(np.abs(spectrum)**2)[:, :window]
    correlation = correlation / np.maximum(correlation[:, :1], 1e-10)
    low, high = rate // 400, rate // 60
    lag = low + np.argmax(correlation[:, low:high], axis=1)
    strength = correlation[np.arange(count), lag]
    voiced = (strength > .45) & (energy > energy.max() - 40)
    f0 = np.log2(rate / lag[voiced]) if voiced.any() else np.zeros(1)

    magnitude = np.abs(np.fft.rfft(frames * np.hanning(window), axis=1)) + 1e-10
    freqs = np.fft.rfftfreq(window, 1 / rate) / 1000
    power = magnitude**2
    centroid = (power * freqs).sum(axis=1) / power.sum(axis=1)
    cumulative = np.cumsum(power, axis=1)
    rolloff = freqs[np.argmax(cumulative >= .85 * cumulative[:, -1:], axis=1)]
    flatness = np.exp(np.log(magnitude).mean(axis=1)) / magnitude.mean(axis=1)
    crossings = np.mean(np.abs(np.diff(np.sign(frames), axis=1)) > 0, axis=1)
    return Prosody(
        f0_mean=float(f0.mean()), f0_std=float(f0.std()),
        f0_low=float(np.percentile(f0, 10)), f0_high=float(np.percentile(f0, 90)),
        voiced_fraction=float(voiced.mean()),
        energy_mean=float(energy.mean()), energy_std=float(energy.std()),
        centroid_mean=float(centroid.mean()), centroid_std=float(centroid.std()),
        rolloff_mean=float(rolloff.mean()), flatness_mean=float(flatness.mean()),
        zero_crossing_rate=float(crossings.mean()))
