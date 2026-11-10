import tempfile
import unittest
from pathlib import Path

import fieldgraph as fg
from examples.speech.benchmark.types import GeneratedAudio, Transcript


class InterruptedSynthesis:
    calls = {}

    def __call__(self, model, request):
        from .test_api import synthesize

        count = self.calls.get(request.seed, 0) + 1
        self.calls[request.seed] = count
        if count == 1:
            raise RuntimeError("cudaMallocAsync failed: out of memory")
        return synthesize(model, request)


class InterruptedModel:
    calls = 0
    permanent = False

    def __init__(self, config):
        pass

    def __call__(self, generated: list[GeneratedAudio]) -> list[Transcript]:
        InterruptedModel.calls += 1
        if InterruptedModel.permanent or InterruptedModel.calls == 1:
            raise BrokenPipeError("worker disconnected")
        return [Transcript("ok", "Hello", []) for _ in generated]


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

    def exercise(self, permanent):
        InterruptedModel.calls, InterruptedModel.permanent = 0, permanent
        with tempfile.TemporaryDirectory() as directory:
            audio = Path(directory) / "clip.wav"
            audio.write_bytes(b"fixture")
            p = fg.project("retry", store=directory)
            rows = p.table(
                "clips",
                [
                    dict(
                        id="a",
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
            rows["transcript"] = fg.op(
                InterruptedModel, name="retry-model", init=dict(config={}), batch=fg.Batch(max_items=16)
            )(rows.generated)
            p.run(rows).wait()
            first_calls = InterruptedModel.calls
            transcript = p.sql("SELECT transcript FROM clips").to_pylist()[0]["transcript"]
            if permanent:
                self.assertIsNone(transcript)
                self.assertGreaterEqual(first_calls, 3)
            else:
                self.assertEqual(transcript["status"], "ok")
                self.assertEqual(first_calls, 2)
            p.run(rows).wait()
            if permanent:
                self.assertGreater(InterruptedModel.calls, first_calls)
            else:
                self.assertEqual(InterruptedModel.calls, first_calls)

    def test_model_failure_retries_and_then_caches_success(self):
        self.exercise(False)

    def test_exhausted_retries_are_not_cached(self):
        self.exercise(True)
