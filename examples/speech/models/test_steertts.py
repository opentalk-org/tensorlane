import unittest
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import steertts
from examples.speech.models.steertts import batch_steertts, synthesize_steertts

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"flow": False}}


class Model:
    """Takes of 2 samples, nothing, then a failure."""

    sample_rate = 24000

    def __init__(self):
        self.calls = []

    def __call__(self, text, **request):
        self.calls.append(dict(text=text, **request))
        if len(self.calls) == 3:
            raise ValueError("unknown voice")
        return np.full([2, 0][len(self.calls) - 1], 0.1, np.float64)


class SteerTTSTests(unittest.TestCase):
    def requests(self, count, voice):
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        voice = Voice(reference_audio="/ref.wav", parameters={"voice": "voice_1361"})
        with patch.object(steertts, "load_steertts", return_value=model) as load:
            first, empty, failed = batch_steertts(SPEC, self.requests(3, voice))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual([call["seed"] for call in model.calls], [43, 44, 45])
        self.assertEqual(
            model.calls[0],
            dict(text="Text 0.", voice=None, ref_wav="/ref.wav", seed=43, flow=False, guidance=1.0, pace=1.0),
        )

    def test_without_a_reference_the_built_in_voice_speaks(self):
        model = Model()
        with (
            patch.object(steertts, "load_steertts", return_value=model) as load,
            patch.object(steertts, "checkpoint_file", return_value="/weights"),
        ):
            batch_steertts(
                {"model_id": "exact", "revision": "pinned", "checkpoint": {"id": "row"}},
                [
                    *self.requests(1, Voice(parameters={"voice": "voice_1361"})),
                    *self.requests(1, Voice()),
                ],
            )
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))
        self.assertEqual(
            [(call["voice"], call["ref_wav"]) for call in model.calls], [("voice_1361", None), (None, None)]
        )
        self.assertIs(model.calls[0]["flow"], True)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(steertts, "batch_steertts", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_steertts(SPEC, self.requests(1, Voice())[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_steertts.batch, batch_steertts)


if __name__ == "__main__":
    unittest.main()
