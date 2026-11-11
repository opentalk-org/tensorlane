import json
import tempfile
import unittest
from dataclasses import dataclass
from pathlib import Path

import numpy as np

from examples.speech.benchmark import (
    Adapter,
    Audio,
    Evaluation,
    SynthesisRequest,
    render_benchmark,
    run_benchmark,
)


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


def benchmark(model, synth, *, name=None, output_dir, **options):
    """Benchmarks a fixture model: registers a checkpoint row named after it, with an
    adapter of that name."""
    import fieldgraph as fg

    name = name or type(model).__name__
    p = fg.project("tts-benchmark", store=str(Path(output_dir).resolve() / "store"))
    stored = []
    if p.sql("SELECT 1 FROM fg.tables WHERE name = 'mv_checkpoints' AND rows > 0").to_pylist():
        stored = [r["_id"] for r in p.sql("SELECT _id FROM mv_checkpoints").to_pylist()]
    if name not in stored:
        p.table("mv_checkpoints").append(
            [dict(id=name, run_id="run", name=name, step=0, created_ms=0, blob=None)]
        )
    return run_benchmark(name, adapters={name: Adapter(synth, model)}, output_dir=output_dir, **options)


class APITests(unittest.TestCase):
    def test_callback_outputs_and_scores_are_fieldgraph_rows(self):
        import fieldgraph as fg

        with tempfile.TemporaryDirectory() as directory:
            result = benchmark(
                Tone(),
                synthesize,
                lang="en",
                categories=["two_sentences"],
                output_dir=directory,
                evaluation=Evaluation(groups=("pesq",)),
            )
            self.assertEqual(len(result["samples"]), 2)
            self.assertEqual(result["run"]["framework"], "fieldgraph")
            self.assertEqual(result["run"]["table"], "clips")
            json.dumps(result, allow_nan=False)
            p = fg.project("tts-benchmark", store=result["run"]["store"])
            rows = p.sql("SELECT value AS generated, pesq FROM clips").to_pylist()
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
            result = benchmark(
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
                result = benchmark(
                    Tone(),
                    synthesize,
                    lang="en",
                    categories=["two_words"],
                    output_dir=directory,
                    evaluation=Evaluation(groups=("pesq",), speaker_model=speaker_model),
                )
            p = fg.project("tts-benchmark", store=result["run"]["store"])
            calls = p.sql("SELECT op, rows_cached FROM fg.calls ORDER BY _pos").to_pylist()
            self.assertEqual(calls[-2]["op"], "synthesize_Tone")
            self.assertEqual(calls[-2]["rows_cached"], 2)
            self.assertEqual(calls[-1]["op"], "pesq")
            self.assertEqual(calls[-1]["rows_cached"], 2)


def changed_number_forms(raw, language, currency=None):
    return [raw]


class ScorerCacheTests(unittest.TestCase):
    def test_a_changed_rule_invalidates_its_metrics_and_no_model(self):
        from unittest.mock import patch

        import fieldgraph as fg
        from examples.speech.benchmark.metrics import transcript_metrics, voice_similarity
        from examples.speech.benchmark.models import Transcribe

        def keys():
            return [
                fg.op(transcript_metrics, name="asr-rule-test")._op_key,
                fg.op(voice_similarity, name="voice-rule-test")._op_key,
                fg.op(Transcribe, name="transcribe-rule-test", init=dict(config={}))._op_key,
            ]

        metrics, voice, model = keys()
        with patch("examples.speech.benchmark.alignment._number_forms", changed_number_forms):
            changed = keys()
        self.assertNotEqual(changed[0], metrics)
        self.assertEqual(changed[1:], [voice, model])
