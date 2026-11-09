import tempfile
import unittest
from pathlib import Path

import fieldgraph as fg
from examples.speech.benchmark.pipeline import BatchScore
from examples.speech.benchmark.types import GeneratedAudio


class InterruptedSynthesis:
    calls = {}

    def __call__(self, model, request):
        from .test_api import synthesize

        count = self.calls.get(request.seed, 0) + 1
        self.calls[request.seed] = count
        if count == 1:
            raise RuntimeError("cudaMallocAsync failed: out of memory")
        return synthesize(model, request)


class InterruptedScore:
    calls = 0
    mode = "raised"

    def __init__(self, *args):
        pass

    def batch(self, items):
        InterruptedScore.calls += 1
        if InterruptedScore.mode == "permanent":
            raise BrokenPipeError("worker disconnected")
        if InterruptedScore.calls == 1:
            if InterruptedScore.mode == "reported":
                return [dict(error="worker disconnected") for _ in items]
            raise BrokenPipeError("worker disconnected")
        return [dict(status="ok", metrics=dict(wer=0.0), details={}) for _ in items]


class RetryTests(unittest.TestCase):
    def test_generation_runtime_failure_retries_instead_of_becoming_audio_data(self):
        from examples.speech.benchmark import Evaluation, run_benchmark

        from .test_api import Tone

        InterruptedSynthesis.calls = {}
        with tempfile.TemporaryDirectory() as directory:
            result = run_benchmark(
                Tone(),
                InterruptedSynthesis(),
                lang="en",
                categories=["two_words"],
                output_dir=directory,
                evaluation=Evaluation(groups=()),
            )
            self.assertEqual([sample["status"] for sample in result["samples"]], ["ok", "ok"])
            self.assertEqual(InterruptedSynthesis.calls, {42: 2, 43: 2})

    def exercise(self, mode):
        InterruptedScore.calls, InterruptedScore.mode = 0, mode
        with tempfile.TemporaryDirectory() as directory:
            audio = Path(directory) / "clip.wav"
            audio.write_bytes(b"fixture")
            p = fg.project("retry", store=directory)
            rows = p.table(
                "clips",
                [
                    dict(
                        id="a",
                        text="Hello",
                        language="en",
                        seed=42,
                        case_id="hello",
                        reference_audio=None,
                        reference_sha256=None,
                        spoken_references=["Hello"],
                        paired_audio=None,
                        generated=GeneratedAudio(
                            audio=audio,
                            status="ok",
                            error=None,
                            elapsed_s=0.0,
                            sample_rate=16000,
                            num_samples=16000,
                            duration_s=1.0,
                        ),
                    )
                ],
            )
            rows["score"] = fg.op(
                BatchScore,
                name="retry-score",
                init=dict(measurement=InterruptedScore, config={}),
                batch=fg.Batch(max_items=16),
            )(
                rows.text,
                rows.language,
                rows.seed,
                rows.case_id,
                rows.reference_audio,
                rows.reference_sha256,
                rows.spoken_references,
                rows.paired_audio,
                rows.generated,
            )
            p.run(rows, rows.score).wait()
            first_calls = InterruptedScore.calls
            score = p.sql("SELECT score FROM clips").to_pylist()[0]["score"]
            if mode == "permanent":
                self.assertIsNone(score)
                self.assertGreaterEqual(first_calls, 3)
            else:
                self.assertEqual(score["status"], "ok")
                self.assertEqual(first_calls, 2)
            p.run(rows, rows.score).wait()
            if mode == "permanent":
                self.assertGreater(InterruptedScore.calls, first_calls)
            else:
                self.assertEqual(InterruptedScore.calls, first_calls)

    def test_connection_failure_retries_and_then_caches_success(self):
        self.exercise("raised")

    def test_reported_failure_retries_instead_of_becoming_score_data(self):
        self.exercise("reported")

    def test_exhausted_retries_are_not_cached(self):
        self.exercise("permanent")
