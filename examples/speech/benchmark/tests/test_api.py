import json
import tempfile
import unittest
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from examples.speech.benchmark import Audio, Evaluation, SynthesisRequest, render_benchmark, run_benchmark


@dataclass(frozen=True)
class Tone:
    frequency: int = 220


def synthesize(model: Tone, request: SynthesisRequest) -> Audio:
    time = np.arange(1600, dtype=np.float32) / 16000
    return Audio(np.sin(time * model.frequency * 2 * np.pi) * 0.1, 16000)


def failing(model: Tone, request: SynthesisRequest) -> Audio:
    if request.seed == 43:
        raise ValueError("fixture failure")
    return synthesize(model, request)


class APITests(unittest.TestCase):
    def test_callback_outputs_and_scores_are_fieldgraph_rows(self):
        import fieldgraph as fg

        with tempfile.TemporaryDirectory() as directory:
            result = run_benchmark(
                Tone(),
                synthesize,
                lang="en",
                categories=["two_sentences"],
                output_dir=directory,
                evaluation=Evaluation(groups=("pesq",)),
            )
            self.assertEqual(len(result["samples"]), 2)
            self.assertEqual(result["run"]["framework"], "fieldgraph")
            self.assertEqual(result["run"]["table"], "samples")
            json.dumps(result, allow_nan=False)
            p = fg.project("tts-benchmark", store=result["run"]["store"])
            rows = p.sql("SELECT generated, pesq FROM samples").to_pylist()
            self.assertEqual(len(rows), 2)
            self.assertEqual(rows[0]["generated"]["status"], "ok")
            self.assertEqual(rows[0]["generated"]["sample_rate"], 16000)
            self.assertAlmostEqual(rows[0]["generated"]["duration_s"], 0.1)
            self.assertEqual(rows[0]["pesq"]["status"], "not_applicable")
            self.assertIsNone(rows[0]["pesq"]["pesq"])
            self.assertNotIn("result", rows[0]["generated"])
            page = render_benchmark(result, Path(directory) / "html")
            self.assertTrue(page.is_file())
            self.assertTrue((page.parent / "results.json").is_file())

    def test_callback_failure_is_an_explicit_row(self):
        with tempfile.TemporaryDirectory() as directory:
            result = run_benchmark(
                Tone(),
                failing,
                lang="en",
                categories=["two_words"],
                output_dir=directory,
                evaluation=Evaluation(groups=()),
            )
            self.assertEqual([s["status"] for s in result["samples"]], ["ok", "error"])
            self.assertIn("fixture failure", result["samples"][1]["error"])
            self.assertEqual(result["models"]["Tone"]["status"], "pending")

    def test_speaker_config_does_not_invalidate_other_nodes(self):
        import fieldgraph as fg

        with tempfile.TemporaryDirectory() as directory:
            for speaker_model in ("encoder-one", "encoder-two"):
                result = run_benchmark(
                    Tone(),
                    synthesize,
                    lang="en",
                    categories=["two_words"],
                    output_dir=directory,
                    evaluation=Evaluation(groups=("pesq",), speaker_model=speaker_model),
                )
            p = fg.project("tts-benchmark", store=result["run"]["store"])
            calls = p.sql("SELECT op, rows_cached FROM fg.calls ORDER BY _pos").to_pylist()
            self.assertEqual(calls[-2]["op"], "synthesize")
            self.assertEqual(calls[-2]["rows_cached"], 2)
            self.assertTrue(calls[-1]["op"].startswith("score_pesq_"))
            self.assertEqual(calls[-1]["rows_cached"], 2)


def changed_number_forms(raw, language, currency=None):
    return [raw]


class ScorerCacheTests(unittest.TestCase):
    def test_asr_helper_changes_only_invalidate_asr(self):
        from unittest.mock import patch

        import fieldgraph as fg
        from examples.speech.benchmark.metrics import ASR, VoiceSimilarity
        from examples.speech.benchmark.pipeline import BatchScore

        before = fg.op(BatchScore, name="asr-before", init=dict(measurement=ASR, config={}))._op_key
        voice = fg.op(
            BatchScore, name="voice-cache-test", init=dict(measurement=VoiceSimilarity, config={})
        )._op_key
        with patch("examples.speech.benchmark.alignment._number_forms", changed_number_forms):
            self.assertNotEqual(
                before, fg.op(BatchScore, name="asr-after", init=dict(measurement=ASR, config={}))._op_key
            )
            self.assertEqual(
                voice,
                fg.op(
                    BatchScore, name="voice-cache-test", init=dict(measurement=VoiceSimilarity, config={})
                )._op_key,
            )
