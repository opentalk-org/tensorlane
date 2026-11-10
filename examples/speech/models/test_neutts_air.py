import unittest
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import neutts_air
from examples.speech.models.neutts_air import batch_neutts_air, synthesize_neutts_air

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.7}}


class Model:
    """Takes of 2 samples and of nothing, then a failure."""

    sample_rate = 24000

    def __init__(self):
        self.encoded, self.calls = [], []

    def encode_reference(self, path):
        self.encoded.append(path)
        return f"codes of {path}"

    def infer(self, text, codes, reference_text, **settings):
        self.calls.append(
            dict(text=text, codes=codes, reference_text=reference_text, seed=self._seed, **settings)
        )
        if len(self.calls) == 3:
            raise ValueError("No valid speech tokens found in the output.")
        return np.full([2, 0][len(self.calls) - 1], 0.1)


class NeuttsAirTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "en", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with patch.object(neutts_air, "load_neutts_air", return_value=model) as load:
            first, empty, failed = batch_neutts_air(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        self.assertEqual([call["seed"] for call in model.calls], [43, 44, 45])
        self.assertEqual(model.encoded, ["/ref.wav"])
        call = model.calls[0]
        self.assertEqual(
            (call["text"], call["codes"], call["reference_text"]),
            ("Text 0.", "codes of /ref.wav", "Original."),
        )
        self.assertEqual((call["temperature"], call["top_k"]), (0.7, 50))

    def test_a_checkpoint_reaches_the_loader(self):
        spec = {**SPEC, "checkpoint": {"project": "tts", "id": "step-1"}}
        with (
            patch.object(neutts_air, "load_neutts_air", return_value=Model()) as load,
            patch.object(neutts_air, "checkpoint_file", return_value="/blob") as fetch,
        ):
            batch_neutts_air(spec, [])
        self.assertEqual((fetch.call_args.args, load.call_args.args), ((spec,), ("exact", "pinned", "/blob")))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(neutts_air, "batch_neutts_air", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_neutts_air(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_neutts_air.batch, batch_neutts_air)


if __name__ == "__main__":
    unittest.main()
