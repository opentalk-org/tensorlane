"""Baseline decisions, metric summaries and repeat stability."""

import itertools
import statistics
from collections import defaultdict

GATES = {
    "wrong_speaker": "Głos nie pochodzi od wskazanej osoby",
    "tempo_changes": "Nieuzasadnione przyspieszenia lub zwolnienia",
    "punctuation_ignored": "Nie zachowuje znaków przestankowych",
    "intonation_ignored": "Nie zachowuje podstawowej intonacji",
    "hallucinated_vocalizations": "Halucynuje wokalizy",
    "acoustic_artifact": "Ma ewidentny artefakt akustyczny",
    "inconsistent_generations": "Nie jest spójny między generacjami",
}

METRICS = (
    "duration_s",
    "expressiveness",
    "utmosv2",
    "phonemes_per_second",
    "voice_similarity",
    "pesq",
    "f0_mean_hz",
    "f0_std_hz",
    "dot_duration_mean_s",
    "dot_duration_std_s",
    "comma_duration_mean_s",
    "comma_duration_std_s",
    "energy_mean_dbfs",
    "energy_std_dbfs",
    "voiced_fraction",
    "unvoiced_fraction",
    "voiced_energy_mean_dbfs",
    "voiced_energy_std_dbfs",
    "unvoiced_energy_mean_dbfs",
    "unvoiced_energy_std_dbfs",
    "wer",
    "cer",
    "speaker_drift",
    "clipping_ratio",
)

GROUPS = ("acoustic", "asr", "voice", "utmos", "pesq", "events", "artifacts")


def verdict(rows, reviews):
    expected = {row["id"] for row in rows}
    if len(expected) != len(rows) or set(reviews) - expected:
        raise ValueError("Duplicate samples or reviews for unknown samples")
    pending, failures = [], []
    for row in rows:
        review = reviews.get(row["id"], {})
        if set(review) - set(GATES) - {"expressiveness"}:
            raise ValueError("Unknown review gate")
        rating = review.get("expressiveness")
        if rating is not None and (type(rating) is not int or not 1 <= rating <= 5):
            raise ValueError("Expressiveness must be an integer from 1 to 5")
        for name in GATES:
            value = review.get(name)
            if value is not None and type(value) is not bool:
                raise ValueError("Gate answers must be true, false or null")
            if value is True:
                failures.append(dict(id=row["id"], gate=name))
            elif value is None:
                pending.append(dict(id=row["id"], gate=name))
        if row["status"] != "ok":
            pending.append(dict(id=row["id"], gate="generation_error"))
    return dict(
        status="disqualified" if failures else "pending" if pending or not rows else "pass",
        failures=failures,
        pending=pending,
    )


def build_result(rows, reviews):
    if set(reviews) - {row["id"] for row in rows}:
        raise ValueError("Reviews contain unknown sample IDs")
    summaries = {}
    for model in sorted({r["model"] for r in rows}):
        samples = [r for r in rows if r["model"] == model]
        summary = verdict(samples, {r["id"]: reviews[r["id"]] for r in samples if r["id"] in reviews})
        summary["measurement_errors"] = sum(
            stage["status"] == "error" for row in samples for stage in row.get("measurements", {}).values()
        )
        summary["quality_status"] = (
            "complete"
            if all(
                set(row.get("measurements", {})) - {"pronunciation"} == set(GROUPS)
                and all(s["status"] in ("ok", "not_applicable") for s in row["measurements"].values())
                and row["metrics"].get("expressiveness") is not None
                for row in samples
            )
            else "pending"
        )
        summary["metric_coverage"] = {
            name: sum(r["metrics"].get(name) is not None for r in samples) for name in samples[0]["metrics"]
        }
        summary["aggregates"] = []
        for language, speaker in sorted({(r["language"], r["speaker"]) for r in samples}):
            selected = [r for r in samples if r["language"] == language and r["speaker"] == speaker]
            metrics = {}
            for name in selected[0]["metrics"]:
                values = [
                    r["metrics"][name]
                    for r in selected
                    if r["metrics"].get(name) is not None
                    and not (
                        name in {"wer", "cer"}
                        and r.get("criteria", {}).get("not_stopping", {}).get("failed") is True
                    )
                ]
                metrics[name] = (
                    dict(
                        mean=statistics.mean(values),
                        std=statistics.pstdev(values),
                        n=len(values),
                    )
                    if values
                    else None
                )
            summary["aggregates"].append(dict(language=language, speaker=speaker, metrics=metrics))
        summaries[model] = summary
    grouped = defaultdict(list)
    for row in rows:
        grouped[row["model"], row["speaker"], row["case_id"]].append(row)
    stability = []
    for (model, speaker, case_id), samples in grouped.items():
        durations = [
            r["metrics"]["duration_s"] for r in samples if r["metrics"].get("duration_s") is not None
        ]
        embeddings = [
            r["measurements"]["voice"]["details"]["embedding"]
            for r in samples
            if r.get("measurements", {}).get("voice", {}).get("details", {}).get("embedding")
        ]
        similarities = [
            sum(a * b for a, b in zip(left, right, strict=True))
            for left, right in itertools.combinations(embeddings, 2)
        ]
        stability.append(
            dict(
                model=model,
                speaker=speaker,
                case_id=case_id,
                generations=len(samples),
                duration_cv=statistics.pstdev(durations) / statistics.mean(durations)
                if len(durations) >= 2 and statistics.mean(durations)
                else None,
                voice_similarity_mean=statistics.mean(similarities) if similarities else None,
                voice_similarity_min=min(similarities) if similarities else None,
            )
        )
    return dict(models=summaries, samples=rows, generation_stability=stability)
