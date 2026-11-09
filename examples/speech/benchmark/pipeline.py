"""Fieldgraph nodes for caller-owned synthesis and audio scoring."""

import tempfile
import time
from functools import cache
from pathlib import Path
from threading import RLock

from .audio import waveform_metrics, write_audio
from .scoring import METRICS
from .types import (
    AudioEvent,
    GeneratedAudio,
    GenerationLimitError,
    Pause,
    ScoreRow,
    SynthesisRequest,
    Voice,
    Window,
    Word,
)


@cache
def _rng_lock():
    return RLock()


def synthesis_node(model, fn_synth):
    def synthesize(
        text: str,
        language: str,
        seed: int,
        case_id: str,
        style: str,
        speaker: str,
        speaker_name: str,
        speaker_kind: str,
        languages: list[str],
        reference_audio: Path | None,
        reference_text: str | None,
        reference_sha256: str | None,
        parameters: dict | None,
        paired_audio: dict | None,
    ) -> GeneratedAudio:
        request = SynthesisRequest(
            text=text,
            language=language,
            seed=seed,
            case_id=case_id,
            style=style,
            voice=Voice(
                id=speaker,
                name=speaker_name,
                languages=tuple(languages),
                reference_audio=reference_audio,
                reference_text=reference_text,
                kind=speaker_kind,
                parameters=parameters or {},
                paired_audio={
                    k: {key: value for key, value in pair.items() if key != "sha256"}
                    for k, pair in (paired_audio or {}).items()
                },
            ),
        )
        output = Path(tempfile.mkdtemp(prefix="tts-benchmark-")) / "audio.wav"
        result = dict(status="ok", metrics=dict.fromkeys(METRICS), error=None)
        started = time.monotonic()
        sample_rate, num_samples = None, None
        try:
            with _rng_lock():
                sample_rate, num_samples = write_audio(fn_synth(model, request), output)
            result["metrics"].update(waveform_metrics(output))
        except (GenerationLimitError, TimeoutError, ValueError) as error:
            output.write_bytes(b"")
            result.update(status="error", error=f"{type(error).__name__}: {error}")
        result["elapsed_s"] = time.monotonic() - started
        return GeneratedAudio(
            audio=output,
            status=result["status"],
            error=result["error"],
            elapsed_s=result["elapsed_s"],
            sample_rate=sample_rate,
            num_samples=num_samples,
            **{k: v for k, v in result["metrics"].items() if v is not None},
        )

    return synthesize


def reference_audio(audio: Path, sha256: str) -> GeneratedAudio:
    import numpy as np

    from .metrics import load_audio

    samples, rate = load_audio(audio)
    hop = max(1, rate // 100)
    energies = np.array(
        [
            10 * np.log10(max(1e-12, float(np.mean(samples[i : i + hop] ** 2))))
            for i in range(0, len(samples), hop)
        ]
    )
    return GeneratedAudio(
        audio=Path(audio),
        status="ok",
        error=None,
        elapsed_s=0,
        sample_rate=rate,
        num_samples=len(samples),
        duration_s=len(samples) / rate,
        clipping_ratio=float(np.mean(np.abs(samples) >= 1 - 1 / 32768)),
        energy_mean_dbfs=float(energies.mean()),
        energy_std_dbfs=float(energies.std()),
    )


def measurement_row(result) -> ScoreRow:
    if result.get("error"):
        raise RuntimeError(result["error"])
    if result.get("status") == "error":
        raise RuntimeError(result.get("details", {}).get("error") or "Scorer returned an error")
    details = result["details"]
    known = {k: v for k, v in details.items() if k in ScoreRow.__dataclass_fields__}
    known.update(details.get("errors", {}))
    for name in ["accepted_references", "embedding", "f0_hz"]:
        if name in known and (not known[name] or all(v is None for v in known[name])):
            known[name] = None
    known["audio_events"] = [AudioEvent(**v) for v in (details.get("audio_events") or [])] or None
    known["words"] = [Word(**w) for w in (details.get("words") or [])] or None
    known["windows"] = [Window(**w) for w in (details.get("windows") or [])] or None
    known["punctuation_events"] = [Pause(**p) for p in (details.get("punctuation_events") or [])] or None
    return ScoreRow(status=result["status"], **result["metrics"], **known)


def batch_synthesis_node(model, fn_synth):
    def synthesize_batch(
        text: list[str],
        language: list[str],
        seed: list[int],
        case_id: list[str],
        style: list[str],
        speaker: list[str],
        speaker_name: list[str],
        speaker_kind: list[str],
        languages: list[list[str]],
        reference_audio: list[Path | None],
        reference_text: list[str | None],
        reference_sha256: list[str | None],
        parameters: list[dict | None],
        paired_audio: list[dict | None],
    ) -> list[GeneratedAudio]:
        requests = [
            SynthesisRequest(
                text=text[i],
                language=language[i],
                seed=seed[i],
                case_id=case_id[i],
                style=style[i],
                voice=Voice(
                    id=speaker[i],
                    name=speaker_name[i],
                    kind=speaker_kind[i],
                    languages=tuple(languages[i]),
                    reference_audio=reference_audio[i],
                    reference_text=reference_text[i],
                    parameters=parameters[i] or {},
                    paired_audio={
                        k: {name: value for name, value in pair.items() if name != "sha256"}
                        for k, pair in (paired_audio[i] or {}).items()
                    },
                ),
            )
            for i in range(len(text))
        ]
        started = time.monotonic()
        outputs = fn_synth.batch(model, requests)
        results = []
        for output in outputs:
            path = Path(tempfile.mkdtemp(prefix="tts-benchmark-")) / "audio.wav"
            try:
                if isinstance(output, Exception):
                    raise output
                rate, count = write_audio(output, path)
                results.append(
                    GeneratedAudio(
                        audio=path,
                        status="ok",
                        error=None,
                        elapsed_s=(time.monotonic() - started) / len(requests),
                        sample_rate=rate,
                        num_samples=count,
                        **waveform_metrics(path),
                    )
                )
            except Exception as error:
                if "out of memory" in str(error).lower():
                    raise
                path.write_bytes(b"")
                results.append(
                    GeneratedAudio(
                        audio=path,
                        status="error",
                        error=f"{type(error).__name__}: {error}",
                        elapsed_s=(time.monotonic() - started) / len(requests),
                        sample_rate=None,
                        num_samples=None,
                    )
                )
        if len(results) != len(requests):
            raise ValueError("Synthesis batch returned the wrong number of outputs")
        return results

    return synthesize_batch


class BatchScore:
    def __init__(self, measurement, config: dict):
        self.measurement, self.config, self.engine = measurement, config, None

    def __call__(
        self,
        text: list[str],
        language: list[str],
        seed: list[int],
        case_id: list[str],
        reference_audio: list[Path | None],
        reference_sha256: list[str | None],
        spoken_references: list[list[str]],
        paired_audio: list[dict | None],
        generated: list[GeneratedAudio],
    ) -> list[ScoreRow]:
        results = [ScoreRow(status="skipped", reason="Generation failed") for _ in text]
        items, indices = [], []
        for i, audio in enumerate(generated):
            audio = GeneratedAudio(**audio) if isinstance(audio, dict) else audio
            if audio.status != "ok":
                continue
            if self.measurement.__name__ == "PESQ" and not paired_audio[i]:
                results[i] = ScoreRow(status="not_applicable", reason="No paired codec/aligned reference")
                continue
            indices.append(i)
            items.append(
                dict(
                    audio=str(audio.audio),
                    request=dict(
                        text=text[i],
                        spoken_text=text[i],
                        language=language[i],
                        seed=seed[i],
                        case_id=case_id[i],
                        spoken_references=spoken_references[i],
                        speaker=dict(
                            reference_audio=str(reference_audio[i]) if reference_audio[i] else None,
                            paired_audio=paired_audio[i] or {},
                        ),
                    ),
                )
            )
        if not items:
            return results
        if self.engine is None:
            self.engine = self.measurement(self.config)
        outputs = (
            self.engine.batch(items)
            if hasattr(self.engine, "batch")
            else [self.engine(item) for item in items]
        )
        if len(outputs) != len(items):
            raise ValueError("Scorer batch returned the wrong number of rows")
        for i, result in zip(indices, outputs, strict=True):
            results[i] = measurement_row(result)
        return results
