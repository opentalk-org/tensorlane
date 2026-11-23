import contextlib
import sys
import types
import unittest
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import woof
from examples.speech.models.woof import batch_woof, synthesize_woof

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temp": 0.3}}


class Model:
    """Takes of 2 samples, nothing, then a failure."""

    sr = 24000

    def __init__(self):
        self.calls = []

    def __call__(self, text, seed=None):
        self.calls.append((text, seed, self.temp, self.eos, self.retries))
        if len(self.calls) == 3:
            raise KeyError("text")
        return np.zeros([2, 0][len(self.calls) - 1], dtype=np.float64)


class WoofTests(unittest.TestCase):
    def setUp(self):
        self.limits = []
        pools = types.ModuleType("threadpoolctl")
        pools.threadpool_limits = lambda limit: self.limits.append(limit) or contextlib.nullcontext()
        patcher = patch.dict(sys.modules, {"threadpoolctl": pools})
        patcher.start()
        self.addCleanup(patcher.stop)

    def requests(self, count, **parameters):
        voice = Voice(parameters=parameters)
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_voice_and_failure(self):
        voices = {"juno": Model(), "mira": Model()}
        with patch.object(woof, "load_woof", return_value=voices) as load:
            first, empty, failed = batch_woof(SPEC, self.requests(3))
            (other,) = batch_woof(SPEC, self.requests(1, voice="mira"))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, KeyError)
        self.assertEqual(len(other.samples), 2)
        self.assertEqual(
            voices["juno"].calls,
            [("Text 0.", 43, 0.3, 0.9, 3), ("Text 1.", 44, 0.3, 0.9, 3), ("Text 2.", 45, 0.3, 0.9, 3)],
        )
        self.assertEqual(voices["mira"].calls, [("Text 0.", 43, 0.3, 0.9, 3)])
        self.assertEqual(self.limits, [woof.THREADS, woof.THREADS])

    def test_a_checkpoint_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(woof, "checkpoint_file", return_value="/blob.npz") as fetch,
            patch.object(woof, "load_woof", return_value={"juno": Model()}) as load,
        ):
            batch_woof(spec, self.requests(1))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/blob.npz"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(woof, "batch_woof", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_woof(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_woof.batch, batch_woof)


if __name__ == "__main__":
    unittest.main()
