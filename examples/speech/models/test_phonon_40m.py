import unittest
from unittest.mock import patch

import numpy as np

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import phonon_40m
from examples.speech.models.phonon_40m import batch_phonon_40m, load_phonon_40m, synthesize_phonon_40m

SPEC = {"model_id": "exact", "revision": "pinned"}


class Model:
    sample_rate = 24000

    def synth(self, text, **settings):
        self.call = dict(text=text, **settings)
        return np.full(3, 0.1, dtype=np.float32)


class Phonon40mTests(unittest.TestCase):
    request = SynthesisRequest("Text.", "en", Voice(), 43, "test")

    def test_the_takes_are_those_of_phonon_31m_with_its_own_weights(self):
        model = Model()
        with patch.object(phonon_40m, "load_phonon_40m", return_value=lambda language: model) as load:
            (audio,) = batch_phonon_40m(SPEC, [self.request])
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((audio.sample_rate, len(audio.samples)), (24000, 3))
        self.assertEqual(model.call, dict(text="Text.", voice=None, seed=43, temperature=0.3))

    def test_the_loader_is_that_of_phonon_31m(self):
        with patch.object(phonon_40m, "load_phonon_31m", return_value="models") as load:
            self.assertEqual(load_phonon_40m("exact", "pinned", "/step.safetensors"), "models")
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/step.safetensors"))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(phonon_40m, "batch_phonon_40m", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_phonon_40m(SPEC, self.request)
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_phonon_40m.batch, batch_phonon_40m)


if __name__ == "__main__":
    unittest.main()
