"""Contract checks against the graph, real metric functions and DataFusion SQL."""

import inspect
import json
import re
import tomllib
import unittest
from hashlib import sha256
from importlib import import_module
from importlib.metadata import packages_distributions
from pathlib import Path

import numpy as np
import pyarrow as pa
from datafusion import SessionContext

from ..benchmark.audio import describe
from ..benchmark.listening import elo
from ..models.audio.wav import encode_wav_bytes, signal_stats
from ..models.speech.analysis import metrics as m
from ..models.speech.analysis.arrays import save

ROOT = Path(__file__).resolve().parents[1]
REPO = ROOT.parents[1]
PROVIDERS = [json.loads(line) for line in (ROOT / "data/providers.jsonl").read_text().splitlines()]


def query(module, name, **tables):
    """Run one named SQL expression against Arrow fixtures."""
    sql = (ROOT / "graph" / f"{module}.tlane").read_text().split(f"let {name} = sql`", 1)[1].split("`", 1)[0]
    ctx = SessionContext()
    for key, data in tables.items():
        alias = key.replace(".", "__")
        ctx.register_table(alias, ctx.from_arrow(data))
        sql = sql.replace("${" + key + "}", alias)
    return ctx.sql(sql).to_arrow_table()


def table(rows):
    # Arrow cannot infer the type of a metric if every row is missing that measurement.
    result = pa.Table.from_pylist(rows)
    for i, field in enumerate(result.schema):
        if pa.types.is_null(field.type):
            dtype = pa.int64() if field.name == "peak_vram" else pa.float64()
            result = result.set_column(i, field.name, pa.nulls(len(rows), type=dtype))
    return result


class SpeechMetrics(unittest.TestCase):
    def test_alignment(self):
        self.assertEqual(m.transcription("two more words", "two words", "en")[:4], (0, 0, 1, 3))
        self.assertEqual(
            m.transcription("hello everyone", "hello everybody!", "en")[:4],
            (1, 0, 0, 2),
        )
        self.assertEqual(m.transcription("Thank you", "Thank you kindly", "en")[:4], (0, 1, 0, 2))
        self.assertEqual(m.transcription("Dziękuję!", "DZIĘKUJĘ", "pl")[:6], (0, 0, 0, 1, 0, 8))
        self.assertTrue(m.transcription("hello world", "hello", "en")[-2])
        self.assertTrue(m.transcription("a b c", "a b c a b c a b c", "en")[-1])

    def test_audio(self):
        audio = encode_wav_bytes(np.zeros(8000), 16000)
        take = describe("voice", "test", 17, audio)
        self.assertEqual((take.variant_id, take.prompt_id, take.seed), ("voice", "test", 17))
        self.assertEqual((take.duration_s, take.sample_rate, take.clipping, take.rms_db), signal_stats(audio))
        self.assertEqual(
            signal_stats(audio),
            (0.5, 16000, 0.0, -120.0),
        )
        self.assertEqual(m.pitch_stats([0, 100, 200]), (150, 12.0))
        self.assertEqual(m.timing([1, 0, 1, 0, 1], 0.25, 1.0, 2), (0.5, 0.5, 0.25, 120.0))
        self.assertEqual(
            m.phonetic_distance("ab", save(np.eye(3)[[1, 1, 0, 2]]), 0, ["", "a", "b"]),
            (0, 2),
        )

    def test_speakers(self):
        self.assertIsNone(m.cosine([], [1, 0]))
        self.assertIsNone(m.consistency([[1, 0]]))
        self.assertEqual(m.cosine([0, 1], [1, 0]), 0.0)
        self.assertEqual(m.consistency([[1, 0], [1, 0], [-1, 0]]), -1.0)
        self.assertEqual(m.drift([1, 0], save(np.eye(2))), 1.0)

    def test_listening_order(self):
        cols = [[2, 1], ["v2", "v1"], ["x", "x"], ["y", "y"], ["tie", "a"]]
        result = elo(*cols)
        self.assertEqual(result, elo(*(column[::-1] for column in cols)))
        self.assertEqual(sum(r.rating for r in result), 3000)
        self.assertEqual((result[0].wins, result[0].draws, result[1].games), (1, 1, 2))
        self.assertGreater(result[0].rating, result[1].rating)


class Benchmark(unittest.TestCase):
    def test_project_layout(self):
        self.assertFalse(any((ROOT / "graph").rglob("*.py")))
        self.assertFalse(any(ROOT.glob("*.tlane")))
        for package in ("benchmark", "models", "tests"):
            self.assertFalse(any((ROOT / package).rglob("*.tlane")))
        for name in ("tl.toml", "tl.lock", "ops/_types.py"):
            self.assertTrue((REPO / name).is_file(), name)
            self.assertFalse((ROOT / name).exists(), name)
        presets = tomllib.loads((REPO / "tl.toml").read_text())["run"]
        for name in ("audio", "coverage", "accuracy", "quality", "comparison", "listening"):
            for target in presets[name]["targets"]:
                module, _ = target.split(":")
                self.assertTrue(module.startswith("pipelines/tts-benchmark/graph/"), target)
                self.assertTrue((REPO / module).is_file(), target)

    def test_distribution_names_match_installed_packages(self):
        project = tomllib.loads((ROOT / "models/pyproject.toml").read_text())
        installed = packages_distributions()
        for distribution, module in project["tool"]["deptry"]["package_module_name_map"].items():
            self.assertIn(distribution, installed[module])

    def test_provider_graph(self):
        providers = {row["provider"]: row for row in PROVIDERS}
        self.assertEqual(len(PROVIDERS), 82)
        self.assertEqual(len(providers), len(PROVIDERS))
        enabled = {k for k, row in providers.items() if row["enabled"]}
        graph = (ROOT / "graph/synthesis.tlane").read_text()
        operations = dict(re.findall(r"^op (\w+) = (\w+)\(", graph, re.MULTILINE))
        self.assertEqual(set(re.findall(r"\.\.\.(\w+)_clips,", graph)), enabled)
        pins = tomllib.loads((REPO / "tl.lock").read_text())["packages"]
        self.assertIn("pipelines/tts-benchmark/uv.lock", pins)
        render = (ROOT / "graph/render.tlane").read_text()
        for name in enabled:
            with self.subTest(provider=name):
                shape, op = re.search(rf'let {name}_clips = render\.(\w+)\("{name}", (\w+)\)', graph).groups()
                source = ROOT / f"models/speech/tts/{op}.py"
                path = source.relative_to(REPO).as_posix()
                if source.read_text().startswith("# /// script"):
                    self.assertIn(f"{path}.lock", pins)
                cls = operations[op]
                self.assertIn(f'from "{path}" import {cls}', graph)
                body = render.split(f"fn {shape}(", 1)[1].split("return project", 1)[0]
                self.assertIn("@batch<=", body)
                self.assertNotIn("target_audio", body)
                module = import_module(f"..models.speech.tts.{op}", __package__)
                worker = getattr(module, cls)()
                inputs = list(inspect.signature(worker).parameters)
                self.assertEqual(
                    re.findall(r"rows\.(\w+)", body), ["draw" if arg == "seed" else arg for arg in inputs]
                )

    def test_request_validation_and_seeds(self):
        prompts = [json.loads(line) for line in (ROOT / "data/prompts.jsonl").read_text().splitlines()]
        self.assertEqual(len({p["prompt_id"] for p in prompts}), 34)
        base = {
            "revision": "r",
            "speaker": "amy",
            "provider": "sanotts_amy",
            "language": "en",
            "voice_id": None,
            "mode": "builtin",
            "reference_audio": None,
            "reference_text": None,
            "target_audio": None,
        }
        variants = [
            dict(base, variant_id=str(i)) | values
            for i, values in enumerate(
                [
                    {},
                    {"provider": "sanotts_heart_nano"},
                    {"language": "pl"},
                    {"mode": "clone"},
                    {"provider": "missing"},
                    {"provider": "elevenlabs"},
                    {"reference_audio": b"a"},
                    {
                        "provider": "moss_tts_nano",
                        "mode": "clone",
                        "reference_audio": b"a",
                        "target_audio": b"a",
                    },
                    {
                        "provider": "moss_tts_nano",
                        "mode": "clone",
                        "reference_audio": b"a",
                        "target_audio": b"b",
                    },
                    {"voice_id": "unavailable"},
                ]
            )
        ]
        for name in ("inflect_micro", "inflect_nano", "piper", "kokoro"):
            variants.append(dict(base, variant_id=name, provider=name, voice_id="missing"))
        for row in variants:
            for field in ("reference", "target"):
                content = row[f"{field}_audio"]
                row[f"{field}_hash"] = sha256(content).hexdigest() if content else None
        recordings = pa.Table.from_pylist(variants)
        recordings = recordings.set_column(
            recordings.schema.get_field_index("reference_text"),
            "reference_text",
            pa.nulls(len(variants), type=pa.string()),
        )
        catalog = {"catalog.providers": table(PROVIDERS)}
        valid = query("inputs", "assignments", recordings=recordings, **catalog)
        eligible = query("inputs", "eligible", assignments=valid)
        excluded = query("inputs", "excluded", assignments=valid)
        coverage = query("inputs", "coverage", assignments=valid, **catalog)
        requests = query(
            "inputs",
            "requests",
            eligible=eligible,
            prompts=table(prompts),
            seeds=pa.table({"value": [17, 43]}),
        )
        self.assertEqual(set(eligible.column("variant_id").to_pylist()), {"0", "1", "8"})
        self.assertEqual(excluded.num_rows, 11)
        self.assertEqual(requests.num_rows, 17 * 5)
        self.assertEqual(coverage.num_rows, 82)
        self.assertEqual(
            sum(coverage.column("supplied").to_pylist()),
            sum(row["provider"] != "missing" for row in variants),
        )
        self.assertEqual(sum(coverage.column("eligible_count").to_pylist()), 3)
        self.assertIn(
            {"variant_id": "4", "provider": "missing", "exclusion": "unknown_provider"}, excluded.to_pylist()
        )
        for row in excluded.to_pylist():
            if row["variant_id"] in {"inflect_micro", "inflect_nano", "piper", "kokoro"}:
                self.assertEqual(row["exclusion"], "unknown_voice")

    def test_rank_and_missing_take(self):
        requests, scores = [], []
        for provider in ("tested", "candidate", "incomplete"):
            for i, words in enumerate([1, 9]):
                take = {
                    "provider": provider,
                    "variant_id": provider,
                    "prompt_id": str(i),
                    "seed": 17,
                    "language": "en",
                    "revision": "1",
                    "category": "words",
                    "mode": "builtin",
                    "speaker": "x",
                    "text": "reference",
                    "state": "candidate" if provider == "candidate" else "verified",
                }
                requests.append(take)
                if i and provider == "incomplete":
                    continue
                scores.append(
                    dict(
                        take,
                        expected="reference",
                        hypothesis="example",
                        substitutions=1 - i,
                        insertions=0,
                        deletions=0,
                        words=words,
                        char_edits=0,
                        characters=2,
                        ipa_edits=0,
                        ipa_chars=2,
                        utmos=4.0,
                        nisqa=4.0,
                        noisiness=4.0,
                        discontinuity=4.0,
                        coloration=4.0,
                        loudness=4.0,
                        similarity=None,
                        ecapa_similarity=None,
                        voice_drift=None,
                        pitch_range=2.0,
                        words_min=100.0,
                        pause_s=0.0,
                        silence_fraction=0.0,
                        event_probability=0.0,
                        arousal=0.0,
                        dominance=0.0,
                        valence=0.0,
                        duration_s=1.0,
                        clipping=0.0,
                        rms_db=-20.0,
                        truncated=False,
                        looping=False,
                        speech_s=1.0,
                    )
                )
        takes = query(
            "leaderboard", "takes", **{"inputs.requests": table(requests), "metrics.scores": table(scores)}
        )
        failures = query("leaderboard", "failures", takes=takes)
        results = query("leaderboard", "results", takes=takes)
        leaderboard = query("leaderboard", "leaderboard", results=results)
        (row,) = leaderboard.to_pylist()
        self.assertEqual(row["provider"], "tested")
        self.assertAlmostEqual(row["wer"], 0.1)
        self.assertIsNone(row["similarity"])
        self.assertEqual(failures.to_pylist()[0]["review"], "missing")

        dispatch = {
            "provider": "tested",
            "revision": "1",
            "language": "en",
            "mode": "builtin",
            "hardware": "cpu",
            "precision": "fp32",
            "startup_s": 0.1,
            "peak_vram": None,
            "audio_s": 1.0,
        }
        timings = query(
            "performance",
            "performance",
            measurements=table(
                [
                    dict(dispatch, batch_size=1, wall_s=0.2),
                    dict(dispatch, batch_size=4, wall_s=0.5),
                ]
            ),
        )

        def compare(performance):
            return query(
                "report",
                "comparison",
                **{"quality.leaderboard": leaderboard, "timing.performance": performance},
            ).to_pylist()

        single, batch = compare(timings)
        self.assertAlmostEqual(single["latency_p50_s"], 0.2)
        self.assertIsNone(batch["latency_p50_s"])
        self.assertAlmostEqual(batch["dispatch_p95_s"], 0.5)
        (unmeasured,) = compare(timings.slice(0, 0))
        self.assertIsNone(unmeasured["rtf"])
        self.assertEqual(unmeasured["wer_rank"], single["wer_rank"])

    def test_rtf_from_sum_of_dispatches(self):
        rows = [
            {
                "provider": "a",
                "revision": "r",
                "language": "en",
                "mode": "builtin",
                "precision": "fp32",
                "hardware": "CPU",
                "batch_size": 3,
                "startup_s": 1.5,
                "peak_vram": None,
                "wall_s": w,
                "audio_s": a,
            }
            for w, a in [(1.0, 1.0), (1.0, 9.0)]
        ]
        (row,) = query("performance", "performance", measurements=table(rows)).to_pylist()
        self.assertAlmostEqual(row["rtf"], 0.2)
        self.assertAlmostEqual(row["speedup"], 5.0)
