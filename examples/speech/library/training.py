"""Dataset selection and splits, TTS/ASR trainers, evaluation and export."""
import hashlib
import json
from dataclasses import asdict, is_dataclass
from pathlib import Path
from typing import Iterable, Iterator
from .files import output_path
from .learning import fit, seed_all, value
from .types import Audio, Checkpoint, Evaluation, Metric, Model, Used, from_row

USED_EVERY = 1000   # rows between Used yields: how far a resumed quota re-reads


def assign_split(group: str, seed: int, train_fraction: float, validation_fraction: float) -> str:
    """Deterministic train/validation/test by group: the same group always lands together."""
    if not 0 <= train_fraction <= 1 or not 0 <= validation_fraction <= 1-train_fraction:
        raise ValueError("Invalid split fractions")
    number = int.from_bytes(hashlib.sha256(f"{seed}:{group}".encode()).digest()[:8], "big")/2**64
    return "train" if number < train_fraction else "validation" if number < train_fraction+validation_fraction else "test"


def speaker_budget(rows: Iterable[dict], column: str, max_seconds: float,
                   used: Used | None = None) -> Iterator[dict | Used]:
    """Quota: admits rows first-come in stream order while their `column` value has used at
    most max_seconds of `duration`. Yields admitted rows (whole, as dicts) and, every
    USED_EVERY rows and at the end, the per-key totals; `used` resumes from those totals.
    Run it with all rows of a key in one process (by=column)."""
    if max_seconds <= 0:
        raise ValueError("Budget must be positive")
    totals = dict(used.seconds) if used is not None else {}
    for count, row in enumerate(rows, 1):
        row = asdict(row) if is_dataclass(row) else dict(row)
        key, seconds = str(row[column]), float(row["duration"])
        if seconds <= 0:
            raise ValueError("Duration must be positive")
        if totals.get(key, 0.) + seconds <= max_seconds:
            totals[key] = totals.get(key, 0.) + seconds
            yield row
        if count % USED_EVERY == 0:
            yield Used(dict(totals))
    yield Used(dict(totals))


def _waveform(audio, sample_rate):
    import soundfile as sf
    from .audio import normalize
    source = normalize(from_row(Audio, audio), sample_rate, 1)
    return sf.read(source.data, dtype="float32")[0]


def tts(examples, validation, initial_checkpoint: Checkpoint,
        learning_rate: float, steps: int, seed: int):
    """Reference TTS trainer: yields Metric/Checkpoint, returns the final Checkpoint."""
    import torch
    from .reference_tts import ReferenceTTS
    if initial_checkpoint.model.backend != "reference-tts":
        raise ValueError("This trainer implements backend='reference-tts'; production TTS needs its own package")
    seed_all(seed)
    net = ReferenceTTS.load(initial_checkpoint.model.location, initial_checkpoint.model.config)
    settings = net.settings

    def loss(model, row):
        samples = torch.as_tensor(_waveform(value(row, "audio"), settings["sample_rate"]),
                                  device=next(model.parameters()).device)
        if samples.numel() <= settings["n_fft"]:
            raise ValueError("Audio too short for configured spectrum")
        target = torch.stft(samples, settings["n_fft"], hop_length=settings["hop"],
                            window=torch.hann_window(settings["n_fft"], device=samples.device),
                            return_complex=True).abs().log1p()
        prediction, log_frames = model(value(row, "phonemes"), value(row, "speaker"),
            value(row, "style_prompt"), value(row, "voice_prompt"), frames=target.shape[1])
        duration_target = torch.tensor(float(target.shape[1]), device=samples.device).log()
        return (prediction-target).abs().mean() + .1*(log_frames-duration_target).square()

    return (yield from fit(net, examples, validation, initial_checkpoint, learning_rate, steps,
                           seed, loss, net.save, "reference-tts",
                           {"task": "reference-tts-v1", "architecture": settings}))


def asr(examples, validation, initial_checkpoint: Checkpoint,
        learning_rate: float, steps: int, seed: int):
    """Whisper fine-tuning. Rows: audio, text, and optionally features (asr.features output)."""
    import numpy as np
    import torch
    from transformers import WhisperProcessor, WhisperForConditionalGeneration
    if initial_checkpoint.model.backend != "whisper-training":
        raise ValueError("ASR training currently implements Whisper checkpoints")
    seed_all(seed)
    spec = initial_checkpoint.model
    processor = WhisperProcessor.from_pretrained(spec.location, revision=spec.revision)
    net = WhisperForConditionalGeneration.from_pretrained(spec.location, revision=spec.revision)
    extractor = processor.feature_extractor

    def loss(model, row):
        device = next(model.parameters()).device
        prepared = value(row, "features") if isinstance(row, dict) and "features" in row else None
        if prepared is not None:
            features = torch.from_numpy(np.load(prepared)).unsqueeze(0)
        else:
            waveform = _waveform(value(row, "audio"), extractor.sampling_rate)
            if len(waveform) > extractor.n_samples:
                raise ValueError("Whisper training example exceeds the feature window; cut upstream")
            features = extractor(waveform, sampling_rate=extractor.sampling_rate,
                                 return_tensors="pt").input_features
        labels = processor.tokenizer(value(row, "text"), return_tensors="pt").input_ids.to(device)
        if labels[0, 0] == net.config.decoder_start_token_id:
            labels = labels[:, 1:]
        return model(input_features=features.to(device), labels=labels).loss

    def save(path):
        net.save_pretrained(path)
        processor.save_pretrained(path)

    return (yield from fit(net, examples, validation, initial_checkpoint, learning_rate, steps,
                           seed, loss, save, "whisper-training", "whisper-supervised-v1"))


def evaluate_tts(model: Checkpoint, examples) -> Evaluation:
    """Generate actual audio. Report duration error, not an invented perceptual MOS."""
    import torch
    import soundfile as sf
    from .reference_tts import ReferenceTTS, griffin_lim
    model = from_row(Checkpoint, model)
    net = ReferenceTTS.load(model.model.location, model.model.config).eval()
    folder = output_path(".unused").parent
    errors, generated = [], []
    settings = net.settings
    with torch.inference_mode():
        for index, row in enumerate(examples):
            spectrum, _ = net(value(row, "phonemes"), value(row, "speaker"),
                              value(row, "style_prompt"), value(row, "voice_prompt"))
            samples = griffin_lim(spectrum.expm1().clamp_min(0), settings["n_fft"], settings["hop"])
            path = folder/f"{index}.wav"
            sf.write(path, samples.numpy(), settings["sample_rate"])
            errors.append(abs(len(samples)/settings["sample_rate"]-from_row(Audio, value(row, "audio")).duration))
            generated.append({"id": value(row, "id"), "audio": str(path)})
    if not errors:
        raise ValueError("Evaluation dataset is empty")
    report = folder/"report.json"
    report.write_text(json.dumps({"generated": generated, "duration_mae": sum(errors)/len(errors)}, indent=2))
    return Evaluation([Metric(model.step, "duration_mae_seconds", sum(errors)/len(errors))], report)


def evaluate_asr(model: Checkpoint, examples) -> Evaluation:
    """WER and CER on examples (rows: id, audio, text). metrics = [wer, cer], in that order."""
    from dataclasses import replace
    from .asr import Transcriber, edit_distance
    model = from_row(Checkpoint, model)
    spec = replace(model.model, backend="transformers-asr")
    transcriber = Transcriber(spec, spec.config.get("language", "en"))
    words = chars = word_errors = char_errors = 0
    results = []
    for row in examples:
        predicted = transcriber([from_row(Audio, value(row, "audio"))])[0].text
        reference = value(row, "text")
        words += len(reference.split())
        chars += len(reference)
        word_errors += edit_distance(reference.split(), predicted.split())
        char_errors += edit_distance(list(reference), list(predicted))
        results.append({"id": value(row, "id"), "reference": reference, "predicted": predicted})
    if not words or not chars:
        raise ValueError("Evaluation dataset is empty or its references contain no text")
    report = output_path(".json")
    report.write_text(json.dumps(results, indent=2))
    return Evaluation([Metric(model.step, "wer", word_errors/words),
                       Metric(model.step, "cer", char_errors/chars)], report)


def export_asr(checkpoint: Checkpoint, format: str) -> Model:
    """A trained Whisper checkpoint as a servable model: format "transformers" (as is) or
    "ctranslate2" (for faster-whisper; config quantization, default float16)."""
    checkpoint = from_row(Checkpoint, checkpoint)
    source = Path(checkpoint.model.location)
    config = {k: v for k, v in checkpoint.model.config.items() if k != "quantization"}
    if format == "transformers":
        return Model("transformers-asr", source, config=config)
    if format == "ctranslate2":
        from ctranslate2.converters import TransformersConverter
        output = output_path("").parent / "ctranslate2"
        extra = [name for name in ("tokenizer.json", "preprocessor_config.json")
                 if (source/name).is_file()]
        TransformersConverter(str(source), copy_files=extra).convert(
            str(output), quantization=checkpoint.model.config.get("quantization", "float16"))
        return Model("faster-whisper", output, config=config)
    raise ValueError(f"Unknown export format: {format}")
