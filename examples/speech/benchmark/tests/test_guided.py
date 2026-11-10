import json
import tempfile
import unittest
from dataclasses import asdict, dataclass
from pathlib import Path
from unittest.mock import patch

import numpy as np
import soundfile as sf

from examples.speech.benchmark import Audio, load_voices, render_benchmark, run_benchmark
from examples.speech.benchmark.cases import cases
from examples.speech.benchmark.criteria import HARD_GATES, LABELS, Features, calibrate, decide, rank_voices
from examples.speech.benchmark.metrics import MEASUREMENTS
from examples.speech.benchmark.render import _comparison_rows


def stricter_calibration(voice, refs):
    result = calibrate(voice, refs)
    for limit in result.limits:
        if limit.name == "bad_quality":
            limit.lower = 4.5
    return result


@dataclass(frozen=True)
class FixtureModel:
    calls: str


def fixture_synth(model, request):
    with open(model.calls, "a") as stream:
        stream.write(
            json.dumps(
                dict(
                    language=request.language,
                    voice=request.voice.id,
                    reference=str(request.voice.reference_audio),
                    seed=request.seed,
                )
            )
            + "\n"
        )
    t = np.arange(3200) / 16000
    return Audio(0.1 * np.sin(2 * np.pi * (200 + request.seed) * t), 16000)


def fixture_failure(model, request):
    raise ValueError("Model failed to generate")


class FixtureAcoustic:
    def __init__(self, config):
        pass

    def __call__(self, item):
        return dict(
            status="ok",
            metrics=dict(phonemes_per_second=12.0, f0_mean_hz=200.0, f0_std_hz=20.0, voiced_fraction=0.8),
            details=dict(phoneme_count=48, f0_hop_s=0.01, f0_hz=[180.0, 200.0, 220.0, 200.0] * 100),
        )


class FixtureASR:
    def __init__(self, config):
        pass

    def __call__(self, item):
        text = item["request"]["text"]
        return dict(
            status="ok",
            metrics=dict(
                wer=0.0,
                cer=0.0,
                phonemes_per_second=12.0,
                dot_duration_mean_s=0.3,
                comma_duration_mean_s=0.15,
            ),
            details=dict(
                hypothesis=text,
                normalized_hypothesis=text,
                phoneme_count=48,
                words=[dict(word=w, start=i * 0.1, end=i * 0.1 + 0.06) for i, w in enumerate(text.split())],
            ),
        )


@dataclass(frozen=True)
class FixtureBatchSynth:
    batch_log: str

    def __call__(self, model, request):
        return fixture_synth(model, request)

    def batch(self, model, requests):
        with open(self.batch_log, "a") as stream:
            stream.write(str(len(requests)) + "\n")
        return [
            ValueError("one failed sample")
            if request.seed == 43 and request.language == "pl"
            else fixture_synth(model, request)
            for request in requests
        ]


class FixtureVoice:
    def __init__(self, config):
        pass

    def __call__(self, item):
        return dict(status="ok", metrics=dict(voice_similarity=0.9), details=dict(embedding=[1.0, 0.0]))


class FixtureUTMOS:
    def __init__(self, config):
        pass

    def __call__(self, item):
        return dict(status="ok", metrics=dict(utmosv2=4.0), details={})


class FixtureEvents:
    def __init__(self, config):
        pass

    def __call__(self, item):
        return dict(
            status="ok",
            metrics={},
            details=dict(audio_events=[dict(label="Laughter", start_s=0.0, end_s=0.2, score=0.01)]),
        )


class FixtureArtifacts:
    def __init__(self, config):
        pass

    def __call__(self, item):
        return dict(
            status="ok",
            metrics={},
            details=dict(
                nisqa_noisiness=4.0, nisqa_discontinuity=4.0, nisqa_coloration=4.0, click_prominence=0.0
            ),
        )


def fixture_voices(directory):
    voices = []
    for language in ["en", "pl"]:
        refs = []
        for i in range(2):
            path = directory / f"{language}-{i}.wav"
            sf.write(path, 0.1 * np.sin(2 * np.pi * (160 + i * 50) * np.arange(3200) / 16000), 16000)
            refs.append(
                dict(
                    id=str(i),
                    audio=path.name,
                    text="Proszę zaczekać. Sprawdzę pana zgłoszenie."
                    if language == "pl"
                    else "Please hold. I will check your request.",
                )
            )
        voices.append(dict(id=language, language=language, references=refs))
    path = directory / "voices.json"
    path.write_text(json.dumps(dict(voices=voices)))
    return load_voices(path)


class GuidedTests(unittest.TestCase):
    def test_native_synthesis_batches_keep_rows_failures_and_cache_separate(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            synth = FixtureBatchSynth(str(root / "batches.txt"))
            model = FixtureModel(str(root / "calls.jsonl"))
            voices = fixture_voices(root)
            with patch.dict(
                MEASUREMENTS,
                dict(
                    acoustic=FixtureAcoustic,
                    asr=FixtureASR,
                    voice=FixtureVoice,
                    utmos=FixtureUTMOS,
                    events=FixtureEvents,
                    artifacts=FixtureArtifacts,
                ),
            ):
                result = run_benchmark(
                    model, synth, voices=voices, categories=["three_words"], output_dir=root / "run"
                )
                self.assertEqual(len(result["samples"]), 4)
                self.assertEqual(sum(s["status"] == "error" for s in result["samples"]), 1)
                batches = (root / "batches.txt").read_text().splitlines()
                self.assertTrue(any(int(size) > 1 for size in batches), batches)
                run_benchmark(
                    model, synth, voices=voices, categories=["three_words"], output_dir=root / "run"
                )
                self.assertEqual((root / "batches.txt").read_text().splitlines(), batches)

    def test_failed_scored_run_can_be_retried_in_same_store(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            voices = fixture_voices(root)
            model = FixtureModel(str(root / "calls.jsonl"))
            with patch.dict(
                MEASUREMENTS,
                dict(
                    acoustic=FixtureAcoustic,
                    asr=FixtureASR,
                    voice=FixtureVoice,
                    utmos=FixtureUTMOS,
                    events=FixtureEvents,
                    artifacts=FixtureArtifacts,
                ),
            ):
                failed = run_benchmark(
                    model,
                    fixture_failure,
                    voices=voices,
                    categories=["two_sentences"],
                    output_dir=root / "run",
                )
                self.assertTrue(all(r["status"] == "error" for r in failed["samples"]))
                self.assertEqual(failed["models"]["FixtureModel"]["automatic_status"], "pending")
                recovered = run_benchmark(
                    model, fixture_synth, voices=voices, categories=["two_sentences"], output_dir=root / "run"
                )
                self.assertTrue(all(r["status"] == "ok" for r in recovered["samples"]))
                self.assertTrue(all(r["measurements"]["asr"]["status"] == "ok" for r in recovered["samples"]))

    def test_corpus_matches_requested_cases(self):
        for language in ["en", "pl"]:
            rows = cases("full", language)
            by = {r["category"]: r for r in rows}
            self.assertEqual(len(rows), len(by))
            self.assertEqual(len(rows), len({r["text"] for r in rows}))
            for category, count in [("one_word", 1), ("two_words", 2), ("three_words", 3)]:
                self.assertEqual(len(by[category]["text"].split()), count)
            self.assertEqual(
                {r["length_target"] for r in rows if "length_target" in r},
                {50, 100, 150, 200, 250, 300, 400, 500},
            )
            for mark, prefix in [("?", "question_"), ("!", "exclamation_")]:
                marked = [r for r in rows if r["category"].startswith(prefix)]
                self.assertEqual(len(marked), 0)
                for row in marked:
                    self.assertIn(mark, row["text"])
                    import re

                    self.assertEqual(len(re.findall(r"[.!?]+(?:\s|$)", row["text"])), 2)
            for category in [
                "one_sentence",
                "two_sentences",
                "three_sentences",
                "numbers",
                "dates",
                "currency",
                "ellipsis",
                "comma",
                "quotes",
                "punctuation",
            ]:
                self.assertIn(category, by)

    def test_full_fieldgraph_flow_and_cache(self):
        import fieldgraph as fg

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            voices = fixture_voices(root)
            model = FixtureModel(str(root / "calls.jsonl"))
            measurements = dict(
                acoustic=FixtureAcoustic,
                asr=FixtureASR,
                voice=FixtureVoice,
                utmos=FixtureUTMOS,
                events=FixtureEvents,
                artifacts=FixtureArtifacts,
            )
            with patch.dict(MEASUREMENTS, measurements):
                result = run_benchmark(
                    model, fixture_synth, voices=voices, categories=["two_sentences"], output_dir=root / "run"
                )
                self.assertEqual(len(result["samples"]), 4)
                for voice in voices:
                    rows = [r for r in result["samples"] if r["speaker"] == voice.id]
                    self.assertEqual({r["language"] for r in rows}, {voice.languages[0]})
                    self.assertEqual(
                        {(r["reference_id"], r["seed"]) for r in rows},
                        {("0", 42), ("0", 43)},
                    )
                    for row in rows:
                        self.assertEqual(set(row["criteria"]), set(LABELS))
                p = fg.project("tts-benchmark", store=result["run"]["store"])
                sample_columns = p.sql("SELECT * FROM samples").to_arrow().column_names
                self.assertNotIn("task", sample_columns)
                self.assertTrue(
                    {"text", "language", "seed", "speaker", "reference_audio", "reference_text"}
                    <= set(sample_columns)
                )
                self.assertNotIn("task", p.sql("SELECT * FROM references").to_arrow().column_names)
                for table, count in [
                    ("references", 4),
                    ("voice_calibration", 2),
                    ("samples", 4),
                    ("repeats", 2),
                    ("decisions", 4),
                    ("voice_results", 2),
                ]:
                    self.assertEqual(p.sql(f"SELECT count(*) AS n FROM {table}").to_pylist()[0]["n"], count)
                self.assertIsInstance(
                    p.sql("SELECT criteria FROM decisions").to_pylist()[0]["criteria"], list
                )
                self.assertEqual(len(result["voice_ranking"]), 2)
                json.dumps(result, allow_nan=False)
                page = render_benchmark(result, root / "page")
                self.assertTrue(page.is_file())
                run_benchmark(
                    model, fixture_synth, voices=voices, categories=["two_sentences"], output_dir=root / "run"
                )
                self.assertEqual(len((root / "calls.jsonl").read_text().splitlines()), 4)
                cached = p.sql(
                    "SELECT op,rows_cached FROM fg.calls WHERE op='synthesize' ORDER BY _pos"
                ).to_pylist()
                self.assertEqual(cached[-1]["rows_cached"], 4)
                with patch("examples.speech.benchmark.criteria.calibrate", stricter_calibration):
                    changed = run_benchmark(
                        model,
                        fixture_synth,
                        voices=voices,
                        categories=["two_sentences"],
                        output_dir=root / "run",
                    )
                self.assertEqual(len((root / "calls.jsonl").read_text().splitlines()), 4)
                self.assertTrue(all(r["criteria"]["bad_quality"]["failed"] for r in changed["samples"]))
                calls = p.sql(
                    "SELECT op,rows_cached FROM fg.calls WHERE op LIKE 'score_asr_%' ORDER BY _pos"
                ).to_pylist()
                self.assertEqual(calls[-1]["rows_cached"], 4)
                sf.write(
                    voices[0].references[0].audio,
                    0.1 * np.sin(2 * np.pi * 310 * np.arange(3200) / 16000),
                    16000,
                )
                run_benchmark(
                    model, fixture_synth, voices=voices, categories=["two_sentences"], output_dir=root / "run"
                )
                self.assertEqual(len((root / "calls.jsonl").read_text().splitlines()), 6)

    def test_model_comparison_counts_failed_takes(self):
        check = {"failed": False, "applicability": "applicable"}
        result = {
            "voice_ranking": [{"voice": "v", "language": "en"}],
            "samples": [
                {
                    "speaker": "v",
                    "status": "ok",
                    "metrics": {"wer": 0.5},
                    "criteria": {"not_stopping": check},
                },
                {"speaker": "v", "status": "error", "metrics": {}, "criteria": {}},
            ],
        }
        (row,) = _comparison_rows(result, "Model")
        self.assertEqual((row["generated"], row["takes"], row["wer"]), (1, 2, 0.5))

    def test_missing_scores_and_failures_never_pass(self):
        refs = [
            dict(
                metrics=dict(wer=0.0, cer=0.0, phonemes_per_second=12.0, utmosv2=4.0, clipping_ratio=0.0),
                features=dict(pitch_range=2.0, spectral_ratio=-8.0, tempo_ratio=1.2, insertion_rate=0.0),
                embedding=[1.0, 0.0],
            )
        ] * 2
        calibration = calibrate("a", refs)
        checks = decide(
            "Hello.",
            dict(status="error", error="TimeoutError: worker exceeded deadline"),
            {},
            Features(),
            calibration,
        )
        self.assertEqual({c.name for c in checks}, set(LABELS))
        self.assertTrue(next(c for c in checks if c.name == "not_stopping").failed)
        self.assertTrue(all(c.failed is None for c in checks if c.name != "not_stopping"))
        capped = decide(
            "Hello.",
            dict(status="error", error="GenerationLimitError: reached the frame budget"),
            {},
            Features(),
            calibration,
        )
        self.assertTrue(next(c for c in capped if c.name == "not_stopping").failed)
        rows = [dict(speaker="a", language="en", metrics={})]
        self.assertEqual(rank_voices(rows)[0]["status"], "pending")
        self.assertEqual(len(HARD_GATES), 7)

    def test_loop_requires_evidence_and_hard_gates_disqualify(self):
        ref = dict(
            metrics=dict(wer=0.0, cer=0.0, phonemes_per_second=12.0, utmosv2=4.0, clipping_ratio=0.0),
            features=dict(pitch_range=2.0, spectral_ratio=-8.0, tempo_ratio=1.2, insertion_rate=0.0),
            embedding=[1.0, 0.0],
        )
        c = calibrate("a", [ref, ref])
        metrics = dict(wer=2.0, phoneme_count=48)
        generated = dict(status="ok", duration_s=4.0)
        features = Features(word_count=30, reference_words=10, repeated_fraction=0.7)
        flags = decide("Hello.", generated, metrics, features, c)
        self.assertTrue(next(f for f in flags if f.name == "not_stopping").failed)
        features.repeated_fraction = 0.0
        flags = decide("Hello.", generated, metrics, features, c)
        self.assertFalse(next(f for f in flags if f.name == "not_stopping").failed)
        row = dict(speaker="a", language="en", metrics={}, criteria={f.name: asdict(f) for f in flags})
        row["criteria"]["wrong_speaker"]["failed"] = True
        self.assertEqual(rank_voices([row])[0]["status"], "disqualified")
        risky = {
            **row,
            "criteria": {name: {**value, "failed": False} for name, value in row["criteria"].items()},
        }
        risky["criteria"]["wrong_speaker"]["failed"] = True
        clean = {
            **risky,
            "speaker": "b",
            "criteria": {name: {**value, "failed": False} for name, value in risky["criteria"].items()},
        }
        clean["criteria"]["bad_quality"]["failed"] = True
        clean["criteria"]["bad_speed"]["failed"] = True
        self.assertEqual(rank_voices([risky, clean])[0]["voice"], "b")
