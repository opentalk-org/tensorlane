"""Render the guided listening flow from benchmark JSON."""

import argparse
import hashlib
import json
import shutil
import tempfile
from pathlib import Path

from .criteria import HARD_GATES, LABELS, rank_voices
from .pronunciation import pronunciation_findings
from .types import BenchmarkResult


def render_benchmark(result: BenchmarkResult, output_dir: str | Path | None = None) -> Path:
    output = Path(output_dir or tempfile.mkdtemp(prefix="tts-review-"))
    output.mkdir(parents=True, exist_ok=True)
    assets = output / "audio"
    assets.mkdir(exist_ok=True)
    copied = {}
    reference_metrics = dict(result.get("reference_metrics", {}))
    source_references = {}

    def audio_url(path):
        if not path or not Path(path).is_file() or not Path(path).stat().st_size:
            return None
        source = Path(path)
        if str(source) not in copied:
            with source.open("rb") as stream:
                digest = hashlib.file_digest(stream, "sha256").hexdigest()
            target = assets / (digest + source.suffix)
            if not target.exists():
                try:
                    target.hardlink_to(source)
                except OSError:
                    shutil.copyfile(source, target)
            copied[str(source)] = "audio/" + target.name
        return copied[str(source)]

    speakers = []
    for voice in result.get("run", {}).get("speakers", []):
        refs = voice.get("references") or [
            dict(id="reference", audio=voice.get("reference_audio"), text=voice.get("reference_text"))
        ]
        if voice.get("adapter") and not voice.get("reference_audio"):
            refs = []  # a built-in voice without a recording
        rendered = []
        for ref in refs:
            path = ref.get("audio")
            if path:
                sidecar = Path(path).parent / "reference-metrics.json"
                if sidecar.is_file():
                    for digest, metrics in json.loads(sidecar.read_text()).get("references", {}).items():
                        reference_metrics.setdefault(digest, metrics)
            url = audio_url(path)
            digest = Path(url).stem if url else None
            record = {
                **ref,
                "audio": url,
                "sha256": digest,
                "metrics": reference_metrics.get(digest, {}).get("metrics", {}),
                **{
                    key: reference_metrics.get(digest, {}).get(key)
                    for key in ("asr_transcript", "asr_words", "asr_marks")
                },
            }
            rendered.append(record)
            source_references[voice["id"], ref["id"]] = (url, reference_metrics.get(digest))
        speakers.append({**voice, "references": rendered})
    samples = []
    takes = {sample["id"]: sample for sample in result["samples"]}
    for sample in result["samples"]:
        pronunciation = sample.get("measurements", {}).get("pronunciation", {}).get("details")
        pronunciation_calibration = (
            result.get("run", {}).get("pronunciation_calibration", {}).get(sample.get("language"))
        )
        findings, scored, unresolved = pronunciation_findings(pronunciation, pronunciation_calibration)
        reference = source_references.get(
            (sample.get("speaker"), sample.get("reference_id", "reference")), (None, None)
        )
        if "own_reference" in sample:
            # A built-in voice without a recording: its reference is its own take.
            reference = (audio_url(takes.get(sample["own_reference"], {}).get("audio")), None)
        samples.append(
            {
                **{k: v for k, v in sample.items() if k != "measurements"},
                **(
                    {"criteria": {k: v for k, v in sample["criteria"].items() if k in LABELS}}
                    if "criteria" in sample
                    else {}
                ),
                "audio": audio_url(sample.get("audio")),
                "asr_transcript": sample.get("measurements", {})
                .get("asr", {})
                .get("details", {})
                .get("hypothesis"),
                "asr_words": sample.get("measurements", {})
                .get("asr", {})
                .get("details", {})
                .get("words", []),
                "asr_marks": sample.get("measurements", {})
                .get("asr", {})
                .get("details", {})
                .get("word_marks"),
                "pronunciation": {
                    "findings": findings,
                    "scored": scored,
                    "unresolved": unresolved,
                    "lower": pronunciation_calibration.get("lower") if pronunciation_calibration else None,
                }
                if pronunciation
                else None,
                "reference": reference[0],
                "reference_metrics": reference[1],
            }
        )
    payload = {
        **result,
        "model_comparison": result.get("run", {}).get("model_comparison", []),
        "voice_comparison": result.get("run", {}).get("voice_comparison", []),
        "samples": samples,
        "labels": LABELS,
        "hard_gates": sorted(HARD_GATES),
        "reference_metrics": reference_metrics,
        "voice_ranking": (
            None
            if any(k not in LABELS for s in result["samples"] for k in s.get("criteria", {}))
            else result.get("voice_ranking")
        )
        or (
            rank_voices(samples) if all("speaker" in r and "language" in r for r in result["samples"]) else []
        ),
        "run": {"models": list(result.get("models", {})), **result.get("run", {}), "speakers": speakers},
    }
    encoded = (
        json.dumps(payload, ensure_ascii=False, allow_nan=False)
        .replace("<", "\\u003c")
        .replace(">", "\\u003e")
    )
    folder = Path(__file__).parent / "report"
    page = (
        (folder / "index.html")
        .read_text()
        .replace(
            "__STYLE__", (folder / "styles.css").read_text() + "\n" + (folder / "player.css").read_text()
        )
        .replace("__SCRIPT__", (folder / "app.js").read_text() + "\n" + (folder / "player.js").read_text())
        .replace("__DATA__", encoded)
    )
    (output / "index.html").write_text(page)
    (output / "results.json").write_text(
        json.dumps({**result, "reference_metrics": reference_metrics}, ensure_ascii=False, allow_nan=False)
    )
    return output / "index.html"


def split_models(result: BenchmarkResult) -> list[BenchmarkResult]:
    """One result per model of a run that held several checkpoints of a model."""
    if len(result["models"]) == 1:
        return [result]
    parts = []
    for model, summary in result["models"].items():
        samples = [s for s in result["samples"] if s["model"] == model]
        parts.append(
            {
                **result,
                "models": {model: summary},
                "samples": samples,
                "generation_stability": [r for r in result["generation_stability"] if r["model"] == model],
                "voice_ranking": [r for r in result["voice_ranking"] if r.get("model") == model],
                "run": {**result["run"], "models": [model], "samples": len(samples)},
            }
        )
    return parts


def render_models(results: list[BenchmarkResult], output_dir: str | Path) -> Path:
    """One page per model under `output_dir/<model>/`, all with the comparison of the run
    that saw the most models, and an index that opens the first."""
    output = Path(output_dir)
    results = [part for result in results for part in split_models(result)]
    latest = max(results, key=lambda r: len(r["run"].get("model_pages", [])))["run"]
    for result in results:
        result["run"].update(
            model_comparison=latest.get("model_comparison", []),
            voice_comparison=latest.get("voice_comparison", []),
            model_pages=latest.get("model_pages", []),
        )
        render_benchmark(result, output / next(iter(result["models"])))
    first = next(iter(results[0]["models"]))
    (output / "index.html").write_text(f'<!doctype html><meta http-equiv="refresh" content="0;url={first}/">')
    return output / "index.html"


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("result", type=Path, nargs="+", help="results.json of one model, or of several")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    results = [json.loads(path.read_text()) for path in args.result]
    if len(results) == 1:
        print(render_benchmark(results[0], args.output or args.result[0].parent))
    else:
        print(render_models(results, args.output or args.result[0].parent.parent))
