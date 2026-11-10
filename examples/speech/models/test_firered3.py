import unittest
from pathlib import Path
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import firered3
from examples.speech.models.firered3 import batch_firered3, synthesize_firered3

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"inference_cfg": 3.0}}


class Model:
    """Takes of 2 samples, of none, then a failure."""

    def __init__(self):
        self.calls = []

    def generate(self, **settings):
        self.calls.append(settings)
        if len(self.calls) == 3:
            raise AssertionError("invalid language: xx")
        return torch.full((1, [2, 0][len(self.calls) - 1]), 0.1), 24000


def load_audio(path):
    return f"audio of {path}", 16000


class FireRed3Tests(unittest.TestCase):
    def requests(self, count, language="pl"):
        voice = Voice(reference_audio=Path("/ref.wav"), reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", language, voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with patch.object(firered3, "load_firered3", return_value=(model, load_audio)) as load:
            first, empty, failed = batch_firered3(SPEC, self.requests(3))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (24000, np.float32, 2))
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, AssertionError)
        self.assertEqual([call["seed"] for call in model.calls], [43, 44, 45])
        call = model.calls[0]
        self.assertEqual(
            (call["text"], call["language"], call["prompt_text"]), ("Text 0.", "Polish", "Original.")
        )
        self.assertEqual((call["prompt_audio"], call["prompt_audio_sr"]), ("audio of /ref.wav", 16000))
        self.assertEqual((call["inference_cfg"], call["n_timesteps"], call["stop_threshold"]), (3.0, 10, 0.5))

    def test_the_language_is_the_models_name_for_it(self):
        model = Model()
        with patch.object(firered3, "load_firered3", return_value=(model, load_audio)):
            batch_firered3(SPEC, self.requests(1, "en") + self.requests(1, "xx"))
        self.assertEqual([call["language"] for call in model.calls], ["English", "xx"])

    def test_a_checkpoint_reaches_the_loader(self):
        with (
            patch.object(firered3, "load_firered3", return_value=(Model(), load_audio)) as load,
            patch.object(firered3, "checkpoint_file", return_value="/weights") as fetch,
        ):
            batch_firered3(SPEC, [])
        self.assertEqual(load.call_args.args, ("exact", "pinned", "/weights"))
        fetch.assert_called_once_with(SPEC)

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(firered3, "batch_firered3", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_firered3(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_firered3.batch, batch_firered3)


if __name__ == "__main__":
    unittest.main()
