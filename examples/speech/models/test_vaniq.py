import unittest
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import vaniq
from examples.speech.models.vaniq import batch_vaniq, synthesize_vaniq

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"length_scale": 0.9}}


class Model:
    """Takes of 2 samples, nothing, then a failure."""

    def __init__(self):
        self.calls = []

    def synthesize(self, text, length_scale=1.0):
        self.calls.append((text, length_scale, torch.rand(1).item()))
        if len(self.calls) == 3:
            raise IndexError("no phonemes")
        return 24000, np.zeros([2, 0][len(self.calls) - 1], dtype=np.float64)


class VaniqTests(unittest.TestCase):
    def requests(self, count):
        return [SynthesisRequest(f"Text {i}.", "en", Voice(), 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_and_failure(self):
        model = Model()
        with patch.object(vaniq, "load_vaniq", return_value=model) as load:
            first, empty, failed = batch_vaniq(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, IndexError)
        expected = []
        for i, seed in enumerate((43, 44, 45)):
            torch.manual_seed(seed)
            expected.append((f"Text {i}.", 0.9, torch.rand(1).item()))
        self.assertEqual(model.calls, expected)

    def test_a_checkpoint_reaches_the_loader(self):
        spec = {"model_id": "exact", "revision": "pinned", "checkpoint": {"project": "tts", "id": "step-1"}}
        model = Model()
        with (
            patch.object(vaniq, "checkpoint_file", return_value="/blob.pth") as fetch,
            patch.object(vaniq, "load_vaniq", return_value=model) as load,
        ):
            batch_vaniq(spec, self.requests(1))
        self.assertEqual(fetch.call_args.args, (spec,))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/blob.pth"))
        self.assertEqual(model.calls[0][1], 1.0)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(vaniq, "batch_vaniq", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_vaniq(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_vaniq.batch, batch_vaniq)


if __name__ == "__main__":
    unittest.main()
