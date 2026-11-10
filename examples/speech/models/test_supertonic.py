import unittest
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import supertonic
from examples.speech.models.supertonic import batch_supertonic, synthesize_supertonic

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"total_steps": 5}}


class Model:
    """Takes of 2 samples, nothing, then a failure."""

    sample_rate = 44100

    def __init__(self):
        self.calls = []

    def get_voice_style(self, voice_name):
        return f"style of {voice_name}"

    def synthesize(self, text, **settings):
        self.calls.append(dict(text=text, draw=np.random.rand(), **settings))
        if len(self.calls) == 3:
            raise ValueError("Found 1 unsupported character(s)")
        return np.full((1, [2, 0][len(self.calls) - 1]), 0.1, np.float32), np.array([0.1])


class SupertonicTests(unittest.TestCase):
    def requests(self, count, voice):
        return [SynthesisRequest(f"Tekst {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_voice_and_failure(self):
        model = Model()
        requests = [*self.requests(3, Voice(parameters={"voice": "F2"})), *self.requests(1, Voice())]
        with patch.object(supertonic, "load_supertonic", return_value=model) as load:
            first, empty, failed, default = batch_supertonic(SPEC, requests)
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, first.samples.shape), (44100, np.float32, (2,))
        )
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45, 43):
            np.random.seed(seed)
            expected.append(np.random.rand())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual((call["text"], call["voice_style"], call["lang"]), ("Tekst 0.", "style of F2", "pl"))
        self.assertEqual((call["total_steps"], call["speed"]), (5, 1.05))
        self.assertEqual(model.calls[3]["voice_style"], "style of M1")

    def test_a_checkpoint_reaches_the_loader(self):
        with (
            patch.object(supertonic, "load_supertonic", return_value=Model()) as load,
            patch.object(supertonic, "checkpoint_file", return_value="/weights"),
        ):
            batch_supertonic({**SPEC, "checkpoint": {"id": "row"}}, self.requests(1, Voice()))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(supertonic, "batch_supertonic", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_supertonic(SPEC, self.requests(1, Voice())[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_supertonic.batch, batch_supertonic)


if __name__ == "__main__":
    unittest.main()
