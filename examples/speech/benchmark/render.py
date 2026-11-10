"""Render the guided listening flow from benchmark JSON."""

import argparse
import hashlib
import json
import shutil
import tempfile
from pathlib import Path

from .alignment import transcript_marks
from .criteria import HARD_GATES, LABELS, rank_voices
from .pronunciation import pronunciation_findings
from .types import BenchmarkResult


def _comparison_rows(result, label, languages=None):
    rows = []
    for language in sorted({v["language"] for v in result["voice_ranking"]}):
        if languages is not None and language not in languages:
            continue
        voices = {v["voice"] for v in result["voice_ranking"] if v["language"] == language}
        samples = [s for s in result["samples"] if s["speaker"] in voices]
        metrics = {}
        for key in ("wer", "cer", "utmosv2", "voice_similarity", "phonemes_per_second"):
            values = [
                s["metrics"][key]
                for s in samples
                if s["status"] == "ok"
                and s["metrics"].get(key) is not None
                and (key not in ("wer", "cer") or s["criteria"]["not_stopping"]["failed"] is not True)
            ]
            metrics[key] = sum(values) / len(values) if values else None
        checks = [
            c for s in samples for c in s["criteria"].values() if c.get("applicability") != "not_applicable"
        ]
        rows.append(
            {
                "model": label,
                "language": language,
                **metrics,
                "generated": sum(s["status"] == "ok" for s in samples),
                "takes": len(samples),
                "passed": sum(c["failed"] is False for c in checks),
                "evaluated": sum(c["failed"] is not None for c in checks),
            }
        )
    return rows


def _transcript_marks(sample):
    details = sample.get("measurements", {}).get("asr", {}).get("details", {})
    if not details.get("hypothesis") or not details.get("reference"):
        return None
    marks = transcript_marks(
        details["hypothesis"],
        (details.get("accepted_references") or [details["reference"]])[0],
        details["reference"],
        sample["language"],
    )
    return marks if any(m["expected"] is not None or m["missing"] for m in marks) else None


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
            }
            rendered.append(record)
            source_references[voice["id"], ref["id"]] = (url, reference_metrics.get(digest))
        speakers.append({**voice, "references": rendered})
    samples = []
    for sample in result["samples"]:
        pronunciation = sample.get("measurements", {}).get("pronunciation", {}).get("details")
        pronunciation_calibration = (
            result.get("run", {}).get("pronunciation_calibration", {}).get(sample.get("language"))
        )
        findings, scored, unresolved = pronunciation_findings(pronunciation, pronunciation_calibration)
        reference = source_references.get(
            (sample.get("speaker"), sample.get("reference_id", "reference")), (None, None)
        )
        if not reference[0]:
            path = sample.get("measurements", {}).get("voice", {}).get("details", {}).get("reference_audio")
            url = audio_url(path)
            reference = (url, reference_metrics.get(Path(url).stem) if url else None)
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
                "asr_marks": _transcript_marks(sample),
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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("result", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    print(render_benchmark(json.loads(args.result.read_text()), args.output or args.result.parent))
