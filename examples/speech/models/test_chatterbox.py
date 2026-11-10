import unittest
from unittest.mock import patch

import numpy as np
import torch

from examples.speech.benchmark.types import GenerationLimitError, SynthesisRequest, Voice
from examples.speech.models import chatterbox
from examples.speech.models.chatterbox import batch_chatterbox, synthesize_chatterbox

SPEC = {"model_id": "exact", "revision": "pinned", "inference": {"temperature": 0.6}}


class Model:
    """Takes of 2 samples, the 1000-token cap, nothing, then a failure."""

    sr = 1000

    def __init__(self):
        self.calls = []

    def generate(self, text, **settings):
        self.calls.append(dict(text=text, draw=torch.rand(1).item(), **settings))
        if len(self.calls) == 4:
            raise ValueError("Unsupported language_id")
        return torch.full((1, [2, 39960, 0][len(self.calls) - 1]), 0.1)


class ChatterboxTests(unittest.TestCase):
    def requests(self, count):
        voice = Voice(reference_audio="/ref.wav", reference_text="Original.")
        return [SynthesisRequest(f"Text {i}.", "pl", voice, 43 + i, "test") for i in range(count)]

    def test_each_take_has_its_seed_reference_and_failure(self):
        model = Model()
        with patch.object(chatterbox, "load_chatterbox", return_value=model) as load:
            first, capped, empty, failed = batch_chatterbox(SPEC, self.requests(4))
        self.assertEqual(load.call_args.args, ("exact", "pinned", None))
        self.assertEqual((first.sample_rate, first.samples.dtype, len(first.samples)), (1000, np.float32, 2))
        self.assertIsInstance(capped, GenerationLimitError)
        self.assertIs(type(empty), RuntimeError)
        self.assertIsInstance(failed, ValueError)
        expected = []
        for seed in (43, 44, 45, 46):
            torch.manual_seed(seed)
            expected.append(torch.rand(1).item())
        self.assertEqual([call["draw"] for call in model.calls], expected)
        call = model.calls[0]
        self.assertEqual(
            (call["text"], call["language_id"], call["audio_prompt_path"]), ("Text 0.", "pl", "/ref.wav")
        )
        self.assertEqual((call["temperature"], call["cfg_weight"]), (0.6, 0.5))

    def test_one_take_is_a_batch_of_one(self):
        with (
            patch.object(chatterbox, "batch_chatterbox", return_value=[GenerationLimitError("cap")]) as batch,
            self.assertRaises(GenerationLimitError),
        ):
            synthesize_chatterbox(SPEC, self.requests(1)[0])
        self.assertEqual(len(batch.call_args.args[1]), 1)
        self.assertIs(synthesize_chatterbox.batch, batch_chatterbox)


if __name__ == "__main__":
    unittest.main()
