import json
import tempfile
import unittest
from contextlib import ExitStack
from dataclasses import asdict, dataclass
from pathlib import Path
from unittest.mock import patch

import numpy as np
import soundfile as sf

from examples.speech.benchmark import Adapter, Audio, load_voices, render_benchmark, run_benchmark
from examples.speech.benchmark.alignment import tokens
from examples.speech.benchmark.cases import cases
from examples.speech.benchmark.criteria import HARD_GATES, LABELS, Features, calibrate, decide, rank_voices
from examples.speech.benchmark.models import MODELS
from examples.speech.benchmark.run import INPUTS
from examples.speech.benchmark.tests.test_api import benchmark
from examples.speech.benchmark.types import (
    AudioEvent,
    EventScores,
    Interval,
    NisqaScores,
    PhonemePosteriors,
    Phonemes,
    ScoreRow,
    SignalTrack,
    SpeakerEmbeddings,
    Token,
    Transcript,
    WordPhones,
)


def stricter_calibration(voice, refs, pooled=False):
    result = calibrate(voice, refs, pooled)
    for limit in result.limits:
        if limit.name == "bad_quality":
            limit.lower = 4.5
    return result


def heard_nothing(words, reference, language):
    return []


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


class FixturePhonemes:
    def __init__(self, config):
        pass

    def __call__(self, text, language, spoken_references):
        return [
            Phonemes(
                sentence=" | ".join("a b c" for _ in tokens(value)),
                words=[WordPhones(word, ["a b c"]) for word in sorted(set(tokens(value)))],
            )
            for value in text
        ]


class FixtureSignal:
    def __init__(self, config):
        pass

    def __call__(self, generated):
        return [
            SignalTrack("ok", 0.01, [180.0, 200.0, 220.0, 200.0] * 100, [-20.0] * 400, [Interval(0.0, 4.0)])
            if audio.status == "ok"
            else SignalTrack("skipped")
            for audio in generated
        ]


class FixtureTranscribe:
    """Hears the expected text: the test passes it the text column too."""

    def __init__(self, config):
        pass

    def __call__(self, generated, text):
        return [
            Transcript(
                "ok",
                value,
                [
                    Token(" " * bool(i) + word, i * 0.1, i * 0.1 + 0.06)
                    for i, word in enumerate(value.split())
                ],
            )
            if audio.status == "ok"
            else Transcript("skipped")
            for audio, value in zip(generated, text, strict=True)
        ]


class FixtureEmbed:
    def __init__(self, config):
        pass

    def __call__(self, generated, reference_audio):
        return [
            SpeakerEmbeddings("ok", [1.0, 0.0], [], [0.9, 0.19**0.5] if reference else None, "fixture")
            if audio.status == "ok"
            else SpeakerEmbeddings("skipped")
            for audio, reference in zip(generated, reference_audio, strict=True)
        ]


class FixtureLengthEmbed:
    """An embedding that turns with the take's length: half a radian per 1600 samples over 3200."""

    def __init__(self, config):
        pass

    def __call__(self, generated, reference_audio):
        return [
            SpeakerEmbeddings(
                "ok",
                [np.cos((audio.num_samples - 3200) / 3200), np.sin((audio.num_samples - 3200) / 3200)],
                [],
                [0.9, 0.19**0.5] if reference else None,
                "fixture",
            )
            for audio, reference in zip(generated, reference_audio, strict=True)
        ]


def fixture_seed_length_synth(model, request):
    """A take 1600 samples longer per repeat."""
    fixture_synth(model, request)
    return Audio(0.1 * np.sin(np.arange(3200 + 1600 * (request.seed - 42)) / 12), 16000)


class FixtureMos:
    def __init__(self, config):
        pass

    def __call__(self, generated, seed):
        return [
            ScoreRow(status="ok", utmosv2=4.0)
            if audio.status == "ok"
            else ScoreRow(status="skipped", reason="Generation failed")
            for audio in generated
        ]


class FixtureEvents:
    def __init__(self, config):
        pass

    def __call__(self, generated):
        return [
            EventScores("ok", [AudioEvent("Laughter", 0.0, 0.2, 0.01)])
            if audio.status == "ok"
            else EventScores("skipped")
            for audio in generated
        ]


class FixtureNisqa:
    def __init__(self, config):
        pass

    def __call__(self, generated):
        return [
            NisqaScores("ok", 4.0, 4.0, 4.0, 4.0, 4.0) if audio.status == "ok" else NisqaScores("skipped")
            for audio in generated
        ]


class FixturePosteriors:
    def __init__(self, config):
        pass

    def __call__(self, generated):
        output = []
        for audio in generated:
            if audio.status != "ok":
                output.append(PhonemePosteriors("skipped"))
                continue
            path = Path(tempfile.mkdtemp()) / "posteriors.npy"
            np.save(path, np.full((10, 4), np.log(0.25), dtype=np.float16))
            output.append(PhonemePosteriors("ok", path, 0, ["<pad>", "a", "b", "c"], "fixture", "0"))
        return output


def fixture_models():
    """Every model replaced by a fixture; the metrics computed from them are the real ones."""
    stack = ExitStack()
    stack.enter_context(
        patch.dict(
            MODELS,
            dict(
                phonemes=FixturePhonemes,
                signal=FixtureSignal,
                transcript=FixtureTranscribe,
                speaker_embeddings=FixtureEmbed,
                utmos=FixtureMos,
                event_scores=FixtureEvents,
                nisqa=FixtureNisqa,
                phoneme_posteriors=FixturePosteriors,
            ),
        )
    )
    stack.enter_context(patch.dict(INPUTS, dict(transcript=lambda t: (t.value, t.text))))
    return stack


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
    def model_rows_cached(self, p):
        """Cached rows of each model's last call over the clips (4 recordings, 4 takes): a
        changed rule reruns no model."""
        calls = p.sql("SELECT op,rows_cached FROM fg.calls ORDER BY _pos").to_pylist()
        return {
            name: call["rows_cached"]
            for call in calls
            for name in [call["op"].rsplit("_", 1)[0]]
            if name in MODELS
        }

    def test_native_synthesis_batches_keep_rows_failures_and_cache_separate(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            synth = FixtureBatchSynth(str(root / "batches.txt"))
            model = FixtureModel(str(root / "calls.jsonl"))
            voices = fixture_voices(root)
            with fixture_models():
                result = benchmark(
                    model, synth, voices=voices, categories=["three_words"], output_dir=root / "run"
                )
                self.assertEqual(len(result["samples"]), 4)
                self.assertEqual(sum(s["status"] == "error" for s in result["samples"]), 1)
                polish = [s for s in result["samples"] if s["language"] == "pl"]
                expected = 0
                for sample in polish:
                    applicable = [
                        c for c in sample["criteria"].values() if c["applicability"] != "not_applicable"
                    ]
                    decided = [c for c in applicable if c["failed"] is not None]
                    expected += len(decided if sample["status"] == "ok" else applicable)
                    if sample["status"] == "error":
                        self.assertGreater(len(applicable), len(decided))
                (compared,) = [r for r in result["run"]["model_comparison"] if r["language"] == "pl"]
                self.assertEqual((compared["generated"], compared["evaluated"]), (1, expected))
                heard = [s["metrics"]["wer"] for s in polish if s["status"] == "ok"]
                self.assertAlmostEqual(compared["wer"], (sum(heard) + 1.0) / 2)
                self.assertEqual(compared["cer"], compared["wer"])
                batches = (root / "batches.txt").read_text().splitlines()
                self.assertTrue(any(int(size) > 1 for size in batches), batches)
                benchmark(model, synth, voices=voices, categories=["three_words"], output_dir=root / "run")
                self.assertEqual((root / "batches.txt").read_text().splitlines(), batches)

    def test_failed_scored_run_can_be_retried_in_same_store(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            voices = fixture_voices(root)
            model = FixtureModel(str(root / "calls.jsonl"))
            with fixture_models():
                failed = benchmark(
                    model,
                    fixture_failure,
                    voices=voices,
                    categories=["two_sentences"],
                    output_dir=root / "run",
                )
                self.assertTrue(all(r["status"] == "error" for r in failed["samples"]))
                self.assertEqual(failed["models"]["FixtureModel"]["automatic_status"], "pending")
                recovered = benchmark(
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
                {50, 250, 500},
            )
            for mark, prefix in [("?", "question_"), ("!", "exclamation_")]:
                marked = [r for r in rows if r["category"].startswith(prefix)]
                self.assertEqual(len(marked), 0)
                for row in marked:
                    self.assertIn(mark, row["text"])
                    import re

                    self.assertEqual(len(re.findall(r"[.!?]+(?:\s|$)", row["text"])), 2)
            for category in [
                "two_sentences",
                "three_sentences",
                "numbers",
                "dates",
                "ellipsis",
                "comma",
                "punctuation",
            ]:
                self.assertIn(category, by)
            self.assertEqual(len(rows), 17)

    def test_full_fieldgraph_flow_and_cache(self):
        import fieldgraph as fg

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            voices = fixture_voices(root)
            model = FixtureModel(str(root / "calls.jsonl"))
            with fixture_models():
                result = benchmark(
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
                sample_columns = p.sql("SELECT * FROM clips").to_arrow().column_names
                self.assertNotIn("task", sample_columns)
                self.assertTrue(
                    {"text", "language", "seed", "speaker", "reference_audio", "reference_text"}
                    <= set(sample_columns)
                )
                writers = p.sql("SELECT _source,model,count(*) AS n FROM clips GROUP BY 1,2").to_pylist()
                self.assertEqual(
                    {(r["_source"], r["model"]): r["n"] for r in writers},
                    {("references", "references"): 4, ("FixtureModel_requests", "FixtureModel"): 4},
                )
                for table, count in [
                    ("voice_calibration", 2),
                    ("repeats", 2),
                    ("contours", 2),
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
                benchmark(
                    model, fixture_synth, voices=voices, categories=["two_sentences"], output_dir=root / "run"
                )
                self.assertEqual(len((root / "calls.jsonl").read_text().splitlines()), 4)
                cached = p.sql(
                    "SELECT op,rows_cached FROM fg.calls WHERE op='synthesize_FixtureModel' ORDER BY _pos"
                ).to_pylist()
                self.assertEqual(cached[-1]["rows_cached"], 4)
                with patch("examples.speech.benchmark.criteria.calibrate", stricter_calibration):
                    changed = benchmark(
                        model,
                        fixture_synth,
                        voices=voices,
                        categories=["two_sentences"],
                        output_dir=root / "run",
                    )
                self.assertEqual(len((root / "calls.jsonl").read_text().splitlines()), 4)
                self.assertTrue(all(r["criteria"]["bad_quality"]["failed"] for r in changed["samples"]))
                self.assertEqual(self.model_rows_cached(p), dict.fromkeys(MODELS, 8))
                with patch("examples.speech.benchmark.metrics.normalize_words", heard_nothing):
                    deaf = benchmark(
                        model,
                        fixture_synth,
                        voices=voices,
                        categories=["two_sentences"],
                        output_dir=root / "run",
                    )
                self.assertTrue(all(r["metrics"]["wer"] == 1.0 for r in deaf["samples"]))
                self.assertEqual(self.model_rows_cached(p), dict.fromkeys(MODELS, 8))
                sf.write(
                    voices[0].references[0].audio,
                    0.1 * np.sin(2 * np.pi * 310 * np.arange(3200) / 16000),
                    16000,
                )
                benchmark(
                    model, fixture_synth, voices=voices, categories=["two_sentences"], output_dir=root / "run"
                )
                self.assertEqual(len((root / "calls.jsonl").read_text().splitlines()), 6)

    def test_models_write_one_table_from_one_requests_view(self):
        import fieldgraph as fg

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            voices = fixture_voices(root)
            calls = {name: root / f"calls-{name}.jsonl" for name in ("one", "two")}

            def run(name):
                return benchmark(
                    FixtureModel(str(calls[name])),
                    fixture_synth,
                    name=name,
                    voices=voices,
                    categories=["two_sentences"],
                    output_dir=root / "run",
                )

            with fixture_models():
                run("one")
                second = run("two")
                again = run("one")
            p = fg.project("tts-benchmark", store=second["run"]["store"])
            models = p.sql("SELECT model,count(*) AS n FROM clips GROUP BY model").to_pylist()
            self.assertEqual({r["model"]: r["n"] for r in models}, {"references": 4, "one": 4, "two": 4})
            stored = p.sql("SELECT name FROM fg.tables WHERE rows IS NOT NULL ORDER BY name").to_pylist()
            self.assertEqual(
                [r["name"] for r in stored],
                [
                    "adapters",
                    "cases",
                    "clips",
                    "contours",
                    "decisions",
                    "language_calibration",
                    "model_comparison",
                    "models",
                    "mv_checkpoints",
                    "own_references",
                    "pronunciation_calibration",
                    "repeats",
                    "voice_calibration",
                    "voice_comparison",
                    "voice_results",
                    "voices",
                ],
            )
            for path in calls.values():
                self.assertEqual(len(path.read_text().splitlines()), 4)
            for result, name in [(second, "two"), (again, "one")]:
                self.assertEqual({s["model"] for s in result["samples"]}, {name})
                self.assertEqual(len(result["samples"]), 4)
                self.assertEqual(len(result["voice_ranking"]), 2)
                self.assertEqual([m["id"] for m in result["run"]["model_pages"]], ["one", "two"])
                compared = {(r["model"], r["language"]): r for r in result["run"]["model_comparison"]}
                # Per check: the takes it failed, of those it judged; and the same rows per voice.
                for row in result["run"]["model_comparison"]:
                    self.assertLessEqual(row["wrong_speaker_failed"], row["wrong_speaker_judged"])
                    self.assertLessEqual(row["wrong_speaker_judged"], row["takes"])
                voices = result["run"]["voice_comparison"]
                self.assertEqual(
                    sum(r["takes"] for r in voices),
                    sum(r["takes"] for r in result["run"]["model_comparison"]),
                )
                self.assertTrue(all(r["speaker"] and r["speaker_name"] for r in voices))
                self.assertEqual(set(compared), {(m, lang) for m in ("one", "two") for lang in ("en", "pl")})
                self.assertEqual((compared[name, "en"]["takes"], compared[name, "en"]["generated"]), (2, 2))
                self.assertEqual(compared[name, "en"]["wer"], 0.0)

    def test_checkpoints_of_a_model_share_one_synthesis_op(self):
        import fieldgraph as fg
        from examples.speech.benchmark.render import split_models

        def synth(model, request):
            with open(model["calls"], "a") as stream:
                stream.write(Path(model["checkpoint"]).read_text() + "\n")
            return fixture_synth(FixtureModel(model["log"]), request)

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            voices = fixture_voices(root)
            spec = dict(calls=str(root / "calls.txt"), log=str(root / "log.jsonl"))
            p = fg.project("tts-benchmark", store=str(root / "run/store"))
            records = []
            for step, name in enumerate(["base", "trained"]):
                (root / name).write_text(name)
                records.append(
                    dict(id=name, run_id="run", name="family", step=step, created_ms=0, blob=root / name)
                )
            p.table("mv_checkpoints", records)

            def run(names, **options):
                return run_benchmark(
                    names,
                    adapters={"family": Adapter(synth, spec)},
                    voices=voices,
                    categories=["two_sentences"],
                    output_dir=root / "run",
                    **options,
                )

            with self.assertRaisesRegex(ValueError, "No rows of mv_checkpoints"):
                run("absent")
            with fixture_models():
                run("base", lang="en")
                result = run("trained")
                both = run(["base", "trained"], lang="en")
            calls = (root / "calls.txt").read_text().split()
            self.assertEqual((calls.count("base"), calls.count("trained")), (2, 4))
            self.assertEqual({s["model"] for s in result["samples"]}, {"trained"})
            self.assertEqual(result["run"]["model_specs"]["trained"]["adapter"], "family")
            ops = p.sql(
                "SELECT count(*) AS n FROM fg.ops WHERE current AND name = 'synthesize_family'"
            ).to_pylist()
            self.assertEqual(ops[0]["n"], 1)
            compared = {(r["model"], r["language"]) for r in result["run"]["model_comparison"]}
            self.assertEqual(compared, {("base", "en"), ("trained", "en"), ("trained", "pl")})
            rows = p.sql("SELECT _source,model,count(*) AS n FROM clips GROUP BY 1,2").to_pylist()
            self.assertEqual(
                {(r["_source"], r["model"]): r["n"] for r in rows},
                {
                    ("references", "references"): 4,
                    ("family_requests", "base"): 2,
                    ("family_requests", "trained"): 2,
                },
            )
            base, trained = split_models(both)
            self.assertEqual((len(base["samples"]), len(trained["samples"])), (2, 2))
            self.assertEqual({r["model"] for r in trained["voice_ranking"]}, {"trained"})
            self.assertEqual(len(trained["voice_ranking"]), 1)

    def test_built_in_voices_are_takes_beside_cloned_ones(self):
        import fieldgraph as fg
        from examples.speech.benchmark.criteria import BROKEN_MOS, BROKEN_SIMILARITY, BROKEN_WER
        from examples.speech.benchmark.run import SCORED
        from examples.speech.models.adapters import Adapter as VoicedAdapter

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            voices = fixture_voices(root)
            p = fg.project("tts-benchmark", store=str(root / "run/store"))
            p.table("mv_checkpoints").append(
                [
                    dict(id=name, run_id="run", name=name, step=0, created_ms=0, blob=None)
                    for name in ("cloner", "fixed", "either")
                ]
            )
            models = {name: FixtureModel(str(root / f"calls-{name}.jsonl")) for name in ("cloner", "fixed")}
            adapters = {
                "cloner": Adapter(fixture_synth, models["cloner"]),
                "fixed": VoicedAdapter(
                    fixture_synth,
                    models["fixed"],
                    languages=("en",),
                    clones=False,
                    voices={"en": ("anna", "ben")},
                ),
                # It speaks Polish too, but clones only the English reference voice.
                "either": VoicedAdapter(
                    fixture_synth, models["cloner"], clones=frozenset({"en"}), voices={"en": ("cara",)}
                ),
            }
            with fixture_models():
                result = run_benchmark(
                    ["cloner", "fixed", "either"],
                    adapters=adapters,
                    voices=voices,
                    categories=["two_sentences"],
                    output_dir=root / "run",
                )
            texts = [c for c in cases("full", "both") if c["category"] == "two_sentences"]
            takes = {name: [s for s in result["samples"] if s["model"] == name] for name in adapters}
            # A cloned take keeps its id: checkpoint, text, reference voice (named by its language) and repeat.
            self.assertEqual(
                {s["id"] for s in takes["cloner"]},
                {f"cloner+{c['case_id']}+{c['language']}+{repeat}" for c in texts for repeat in (0, 1)},
            )
            self.assertEqual({s["mode"] for s in takes["cloner"]}, {"clone"})
            english = next(c["case_id"] for c in texts if c["language"] == "en")
            self.assertEqual(
                {s["id"] for s in takes["fixed"]},
                {f"fixed+{english}+fixed:{voice}+{repeat}" for voice in ("anna", "ben") for repeat in (0, 1)},
            )
            self.assertEqual({s["mode"] for s in takes["fixed"]}, {"built-in"})
            self.assertEqual(
                {(s["speaker"], s["mode"]) for s in takes["either"]},
                {("en", "clone"), ("either:cara", "built-in")},
            )
            spoken = [json.loads(line) for line in (root / "calls-fixed.jsonl").read_text().splitlines()]
            self.assertEqual(
                {(r["voice"], r["reference"]) for r in spoken},
                {("fixed:anna", "None"), ("fixed:ben", "None")},
            )
            named = p.sql("SELECT speaker_name,parameters FROM clips WHERE model = 'fixed'").to_pylist()
            self.assertTrue(all(r["parameters"] == {"voice": r["speaker_name"]} for r in named), named)
            for take in takes["fixed"]:
                checks = take["criteria"]
                self.assertEqual(
                    (checks["wrong_speaker"]["applicability"], checks["wrong_speaker"]["failed"]),
                    ("not_applicable", None),
                )
                self.assertIn("built-in voice", checks["wrong_speaker"]["basis"])
                # The voice's reference is its first take: the second one is compared with it.
                self.assertEqual(take["own_reference"], take["id"][:-1] + "0")
                self.assertEqual(take["metrics"]["voice_similarity"], [None, 1.0][take["repeat"]])
                self.assertEqual(checks["inconsistent_generations"]["applicability"], "applicable")
                self.assertIsNotNone(checks["inconsistent_generations"]["failed"])
                self.assertIn("language baseline", checks["bad_quality"]["basis"])
            for take in takes["cloner"]:
                self.assertIsNotNone(take["criteria"]["wrong_speaker"]["failed"])
                self.assertNotIn("language baseline", take["criteria"]["bad_quality"]["basis"])
            compared = {(r["model"], r["language"], r["mode"]): r for r in result["run"]["model_comparison"]}
            self.assertEqual(
                set(compared),
                {
                    ("cloner", "en", "clone"),
                    ("cloner", "pl", "clone"),
                    ("fixed", "en", "built-in"),
                    ("either", "en", "clone"),
                    ("either", "en", "built-in"),
                },
            )

            def take_score(take):
                measured, checks = take["metrics"], take["criteria"]
                if (
                    take["status"] != "ok"
                    or checks["not_stopping"]["failed"]
                    or (measured.get("voice_similarity") or 1.0) < BROKEN_SIMILARITY
                    or (measured.get("wer") or 0.0) > BROKEN_WER
                    or (measured.get("utmosv2") or 5.0) < BROKEN_MOS
                ):
                    return 0.0
                judged = [
                    checks[name]["failed"]
                    for name in SCORED
                    if checks[name]["applicability"] != "not_applicable"
                    and checks[name]["failed"] is not None
                ]
                return 1 - sum(judged) / len(judged)

            for (model, language, mode), row in compared.items():
                scores = [
                    take_score(s)
                    for s in result["samples"]
                    if (s["model"], s["language"], s["mode"]) == (model, language, mode)
                ]
                self.assertAlmostEqual(row["score"], sum(scores) / len(scores))
                self.assertEqual(row["broken"], scores.count(0.0))
                self.assertEqual(row["wrong_speaker_judged"], row["takes"] * (row["mode"] == "clone"))
                self.assertEqual(row["takes"], 4 if row["model"] == "fixed" else 2)
            by_voice = {(r["model"], r["speaker"], r["mode"]) for r in result["run"]["voice_comparison"]}
            self.assertIn(("fixed", "fixed:anna", "built-in"), by_voice)
            self.assertIn(("either", "either:cara", "built-in"), by_voice)
            built_in = {v["id"]: v for v in result["run"]["speakers"] if v.get("adapter")}
            self.assertEqual(set(built_in), {"fixed:anna", "fixed:ben", "either:cara"})
            page = render_benchmark(result, root / "page")
            shown = json.loads(
                page.read_text()
                .split('<script id="benchmark-data" type="application/json">')[1]
                .split("</script>")[0]
            )
            self.assertEqual(
                [v["references"] for v in shown["run"]["speakers"] if v["id"] == "fixed:anna"], [[]]
            )

    def test_built_in_voices_with_recordings_and_descriptions_keep_stored_takes(self):
        import hashlib

        import fieldgraph as fg
        from examples.speech.models.adapters import Adapter as VoicedAdapter
        from examples.speech.models.adapters import BuiltIn

        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            voices = fixture_voices(root)
            clips = root / "upstream"
            clips.mkdir()
            for i, name in enumerate(("clip.wav", "hum.wav")):
                sf.write(clips / name, 0.1 * np.sin(np.arange(3200) / (9 + i)), 16000)
            p = fg.project("tts-benchmark", store=str(root / "run/store"))
            p.table("mv_checkpoints").append(
                [
                    dict(id=name, run_id="run", name=name, step=0, created_ms=0, blob=None)
                    for name in ("cloner", "fixed")
                ]
            )
            models = {name: FixtureModel(str(root / f"calls-{name}.jsonl")) for name in ("cloner", "fixed")}
            # The store's voices have the parameter `voice`: a description is given as one.
            described = BuiltIn("narrator", parameters={"voice": "A calm, low voice."})

            def run(*added):
                adapters = {
                    "cloner": Adapter(fixture_seed_length_synth, models["cloner"]),
                    "fixed": VoicedAdapter(
                        fixture_seed_length_synth,
                        models["fixed"],
                        languages=("en",),
                        clones=False,
                        voices={"en": ("anna", "ben", *added)},
                    ),
                }
                with fixture_models(), patch.dict(MODELS, speaker_embeddings=FixtureLengthEmbed):
                    return run_benchmark(
                        ["cloner", "fixed"],
                        adapters=adapters,
                        voices=voices,
                        categories=["two_sentences", "three_words"],
                        output_dir=root / "run",
                        built_in_recordings=clips,
                    )

            def stored():
                tables = ("voices", "cases", "models", "adapters", "requests", "clips", "decisions")
                return {
                    name: {r["_id"]: r for r in p.sql(f"SELECT * FROM {name}").to_pylist()} for name in tables
                }

            def spoken():
                return [
                    json.loads(line)
                    for name in models
                    for line in (root / f"calls-{name}.jsonl").read_text().splitlines()
                ]

            run()
            before, calls = stored(), spoken()
            self.assertEqual(
                {k: v for k, v in before["voices"]["fixed:anna"].items() if not k.startswith("_")},
                dict(
                    id="fixed:anna",
                    speaker="fixed:anna",
                    speaker_name="anna",
                    speaker_kind="ordinary",
                    languages=["en"],
                    reference_id=None,
                    place=0,
                    calibration=False,
                    audio=None,
                    text=None,
                    sha256=None,
                    parameters={"voice": "anna"},
                    paired_audio=None,
                    adapter="fixed",
                ),
            )
            with self.assertRaisesRegex(ValueError, "fixed:clip: no recording .*missing.wav"):
                run(BuiltIn("clip", recording="missing.wav"))
            result = run(
                described,
                BuiltIn("clip", recording="clip.wav", text="Hello there."),
                BuiltIn("hum", recording="hum.wav"),
            )
            # A parameter the stored voices lack would change the inputs of their takes.
            with self.assertRaisesRegex(ValueError, r"\['description', 'voice'\] are not the stored ones"):
                run(BuiltIn("deep", parameters={"description": "A deep voice."}))
            after = stored()
            # Every row stored before is the same row: no take, score or decision was made again.
            for name, rows in before.items():
                for key, row in rows.items():
                    self.assertEqual(after[name][key], row, (name, key))
            self.assertEqual(len(after["requests"]), len(before["requests"]) + 3 * 2 * 2)
            added = spoken()[len(calls) :]
            self.assertEqual(
                {r["voice"] for r in added}, {"fixed:narrator", "fixed:clip", "fixed:hum"}, added
            )
            self.assertEqual(len(added), 12)
            self.assertEqual(
                {r["voice"] for r in added if r["reference"] == "None"}, {"fixed:narrator"}, added
            )

            rows = after["voices"]
            self.assertEqual(rows["fixed:narrator"]["parameters"], {"voice": "A calm, low voice."})
            self.assertIsNone(rows["fixed:narrator"]["audio"])
            for name, text in (("clip", "Hello there."), ("hum", None)):
                row = rows[f"fixed:{name}"]
                self.assertEqual(
                    (row["adapter"], row["speaker_name"], row["parameters"], row["text"], row["calibration"]),
                    ("fixed", name, {"voice": name}, text, False),
                )
                self.assertEqual(
                    row["sha256"], hashlib.sha256((clips / f"{name}.wav").read_bytes()).hexdigest()
                )
                self.assertEqual(Path(p.get(row["audio"])).read_bytes(), (clips / f"{name}.wav").read_bytes())
            takes = {s["id"]: s for s in result["samples"] if s["model"] == "fixed"}
            self.assertEqual({s["mode"] for s in takes.values()}, {"built-in"})
            self.assertEqual(
                {s["criteria"]["wrong_speaker"]["applicability"] for s in takes.values()}, {"not_applicable"}
            )

            def take(voice, category, repeat):
                return takes[f"fixed+en:{category}:neutral+fixed:{voice}+{repeat}"]

            turned = float(np.cos(0.5))
            for voice in ("anna", "narrator"):
                reference = take(voice, "two_sentences", 0)
                self.assertEqual(reference["own_reference"], reference["id"])
                self.assertIsNone(reference["metrics"]["voice_similarity"])
                for category, repeat, similarity in (
                    ("two_sentences", 1, turned),
                    ("three_words", 0, 1.0),
                    ("three_words", 1, turned),
                ):
                    compared = take(voice, category, repeat)
                    self.assertEqual(compared["own_reference"], reference["id"])
                    self.assertAlmostEqual(compared["metrics"]["voice_similarity"], similarity)
            # A voice with a recording is compared with it, as a cloned voice is.
            recorded = [0.9, 0.9 * turned + 0.19**0.5 * float(np.sin(0.5))]
            for voice in ("clip", "hum"):
                for category in ("two_sentences", "three_words"):
                    for repeat in (0, 1):
                        compared = take(voice, category, repeat)
                        self.assertNotIn("own_reference", compared)
                        self.assertAlmostEqual(compared["metrics"]["voice_similarity"], recorded[repeat])
            own = p.sql("SELECT 1 FROM own_references WHERE reference_take IS NOT NULL").to_pylist()
            self.assertEqual(len(own), 3 * 3)
            by_voice = {
                r["speaker"]: r["voice_similarity"]
                for r in result["run"]["voice_comparison"]
                if r["model"] == "fixed"
            }
            for voice in ("anna", "ben", "narrator"):
                self.assertAlmostEqual(by_voice[f"fixed:{voice}"], (1 + 2 * turned) / 3)
            for voice in ("clip", "hum"):
                self.assertAlmostEqual(by_voice[f"fixed:{voice}"], sum(recorded) / 2)
            (fixed,) = [r for r in result["run"]["model_comparison"] if r["model"] == "fixed"]
            self.assertAlmostEqual(
                fixed["voice_similarity"], (3 * (1 + 2 * turned) + 2 * 2 * sum(recorded)) / (3 * 3 + 2 * 4)
            )
            for row in result["run"]["model_comparison"]:
                if row["model"] == "cloner":
                    self.assertAlmostEqual(row["voice_similarity"], sum(recorded) / 2)

            page = render_benchmark(result, root / "page")
            shown = json.loads(
                page.read_text()
                .split('<script id="benchmark-data" type="application/json">')[1]
                .split("</script>")[0]
            )
            speakers = {v["id"]: v for v in shown["run"]["speakers"]}
            self.assertEqual(speakers["fixed:anna"]["references"], [])
            (recording,) = speakers["fixed:clip"]["references"]
            self.assertEqual(recording["text"], "Hello there.")
            self.assertEqual(
                (root / "page" / recording["audio"]).read_bytes(), (clips / "clip.wav").read_bytes()
            )
            pages = {s["id"]: s for s in shown["samples"]}
            reference = pages[take("anna", "two_sentences", 0)["id"]]
            self.assertTrue(reference["audio"])
            for repeat in (0, 1):
                self.assertEqual(
                    pages[take("anna", "three_words", repeat)["id"]]["reference"], reference["audio"]
                )
                self.assertEqual(
                    pages[take("clip", "three_words", repeat)["id"]]["reference"], recording["audio"]
                )

    def test_a_built_in_voice_declares_its_parameters_and_recording(self):
        import hashlib

        from examples.speech.benchmark.run import _built_in_voices
        from examples.speech.models.adapters import Adapter as VoicedAdapter
        from examples.speech.models.adapters import BuiltIn

        def rows(*voices, recordings=None, **languages):
            adapter = VoicedAdapter(fixture_synth, voices=languages or {"en": voices})
            return _built_in_voices("fixed", adapter, recordings)

        named = dict(
            id="fixed:anna",
            name="anna",
            languages=["en", "pl"],
            kind="ordinary",
            adapter="fixed",
            parameters={"voice": "anna"},
            references=[],
        )
        self.assertEqual(rows(en=("anna",), pl=("anna",)), [named])
        self.assertEqual(rows(en=(BuiltIn("anna"),), pl=("anna",)), [named])
        (described,) = rows(BuiltIn("deep", parameters={"description": "A deep voice."}))
        self.assertEqual(described["parameters"], {"description": "A deep voice."})
        self.assertNotIn("reference_audio", described)
        with self.assertRaisesRegex(ValueError, "declared differently"):
            rows(en=("anna",), pl=(BuiltIn("anna", parameters={"voice": "ania"}),))
        with self.assertRaisesRegex(ValueError, "transcript needs its recording"):
            BuiltIn("anna", text="Hello.")
        with self.assertRaisesRegex(ValueError, "pass built_in_recordings"):
            rows(BuiltIn("clip", recording="clip.wav"))
        with tempfile.TemporaryDirectory() as temp:
            (Path(temp) / "clip.wav").write_bytes(b"clip")
            (clip,) = rows(BuiltIn("clip", recording="clip.wav", text="Hello."), recordings=temp)
            self.assertEqual(
                (clip["id"], clip["parameters"], clip["reference_text"]),
                ("fixed:clip", {"voice": "clip"}, "Hello."),
            )
            self.assertEqual(Path(clip["reference_audio"]), Path(temp).resolve() / "clip.wav")
            self.assertEqual(clip["reference_sha256"], hashlib.sha256(b"clip").hexdigest())

    def test_own_reference_similarity_is_the_cosine_of_two_takes(self):
        from examples.speech.benchmark.criteria import own_reference_similarity

        values = own_reference_similarity(
            [[1.0, 0.0], [0.0, 2.0], None, [1.0, 0.0]], [[3.0, 4.0], [0.0, 1.0], [1.0, 0.0], None]
        )
        self.assertAlmostEqual(values[0], 0.6)
        self.assertAlmostEqual(values[1], 1.0)
        self.assertEqual(values[2:], [None, None])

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
        self.assertEqual(len(HARD_GATES), 6)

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
