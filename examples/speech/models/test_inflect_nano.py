import unittest
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import inflect_nano
from examples.speech.models.inflect_nano import batch_inflect_nano, load_inflect_nano, synthesize_inflect_nano

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"variation": 0.5}}


class Model:
    def __init__(self):
        self.calls = []

    def synthesize(self, text, **settings):
        self.calls.append(dict(text=text, **settings))
        return 24000, np.full(2, 0.1, dtype=np.float32)


class InflectNanoTests(unittest.TestCase):
    def requests(self, count):
        return [SynthesisRequest(f"Text {i}.", "en", Voice(), 43 + i, "test") for i in range(count)]

    def test_the_takes_are_the_micro_code(self):
        model = Model()
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(inflect_nano, "load_inflect_nano", return_value=model) as load,
            patch.object(inflect_nano, "checkpoint_file", return_value="/weights.pth"),
        ):
            first, second = batch_inflect_nano(spec, self.requests(2))
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights.pth"))
        self.assertEqual(
            (first.sample_rate, first.samples.dtype, len(second.samples)), (24000, np.float32, 2)
        )
        self.assertEqual(model.calls[1], dict(text="Text 1.", seed=44, speed=1.0, variation=0.5))

    def test_the_loader_is_the_micro_loader(self):
        with patch.object(inflect_nano, "inflect_model", return_value="model") as build:
            self.assertEqual(load_inflect_nano("exact", "pinned", None), "model")
        self.assertEqual(build.call_args.args, ("exact", "pinned", None))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(
                inflect_nano, "batch_inflect_nano", return_value=[GenerationLimitError("cap")]
            ) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_inflect_nano(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_inflect_nano.batch, batch_inflect_nano)


if __name__ == "__main__":
    unittest.main()
